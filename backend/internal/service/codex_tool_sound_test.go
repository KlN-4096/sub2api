package service

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/stretchr/testify/require"
)

const (
	soundTaskLabel = `{"type":"text","text":"Task ID: audiogen_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	soundFile      = `{"type":"resource_link","mimeType":"audio/wav","uri":"sediment://file_PRIVATE","size":123,"_meta":{"openai/downloadUrl":"PRIVATE"}}`
	soundResult    = `{"isError":false,"content":[` + soundFile + `,` + soundTaskLabel + `]}`
)

func TestCodexToolSoundProof(t *testing.T) {
	digest := sha256.Sum256([]byte("original"))
	clip := &openaivideo.SoundClip{WAV: []byte("payload"), Digest: digest, End: 60, Seconds: 65.5}
	s := &codexSoundCall{fetch: func(link openaivideo.SoundLink) (*openaivideo.SoundClip, error) {
		require.Equal(t, "sediment://file_PRIVATE", link.URI)
		require.Equal(t, "PRIVATE", link.Meta.DownloadURL)
		return clip, nil
	}}
	for _, name := range []string{"sound_generate_audio", "sound_extend_audio"} {
		res, created := codexToolPolicies[name].project(toolObject{}, []byte(soundResult), nil, s)
		require.NotNil(t, created)
		require.Equal(t, "audio_task", created.Kind)
		require.Equal(t, "audiogen_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", created.SoundTaskID)
		require.Equal(t, digest[:], created.SoundSHA256)
		require.Regexp(t, `^snd_[0-9a-f]{32}$`, created.ID)
		raw, err := json.Marshal([]any{res, created})
		require.NoError(t, err)
		require.NotContains(t, string(raw), "PRIVATE")
		require.NotContains(t, string(raw), "audiogen_")
		require.NotContains(t, string(raw), "SoundSHA256")
		data, ok := res.StructuredContent.(toolObject)
		require.True(t, ok)
		require.Equal(t, created.ID, data["task_id"])
		require.Equal(t, 1, data["next_part"])
		args := toolObject{"task_id": created.ID, "part": float64(1)}
		read := &codexSoundCall{fetch: func(openaivideo.SoundLink) (*openaivideo.SoundClip, error) {
			return &openaivideo.SoundClip{WAV: clip.WAV, Digest: digest, Start: 60, End: 65.5, Seconds: 65.5}, nil
		}}
		require.True(t, read.prepareRead(args, created))
		require.Equal(t, toolObject{"task_id": created.SoundTaskID}, args)
		last, another := codexToolPolicies["sound_get_audio_result"].project(args, []byte(soundResult), nil, read)
		require.Nil(t, another)
		require.NotNil(t, last)
		meta, ok := last.StructuredContent.(toolObject)
		require.True(t, ok)
		require.NotContains(t, meta, "next_part")
		require.Equal(t, created.ID, meta["task_id"])
		require.Equal(t, 1, meta["part"])
		require.Equal(t, 60.0, meta["audio_start_seconds"])
		require.Equal(t, 65.5, meta["audio_end_seconds"])
	}
}

func TestCodexToolSoundRejectsAmbiguousReceipts(t *testing.T) {
	s := &codexSoundCall{fetch: func(openaivideo.SoundLink) (*openaivideo.SoundClip, error) {
		t.Fatal("attempted download of an ambiguous file")
		return nil, nil
	}}
	for _, raw := range []string{
		`{"isError":false,"content":[` + soundTaskLabel + `]}`,
		`{"isError":false,"content":[` + soundFile + `,` + soundFile + `]}`,
		`{"isError":false,"content":[` + soundFile + `,` + soundTaskLabel + `,` + soundTaskLabel + `]}`,
		`{"isError":false,"content":[` + soundFile + `,{"type":"audio","mimeType":"audio/wav","data":"YWJj"}]}`,
		`{"isError":false,"content":[` + soundFile + `,{"type":"text","text":"Task ID: untrusted"}]}`,
		`{"isError":false,"content":[{"type":"resource_link","mimeType":"application/octet-stream"},` + soundTaskLabel + `]}`,
		`{"content":[` + soundFile + `]}`,
		strings.Replace(soundResult, "false", "true", 1),
		strings.Replace(soundResult, `"size":123`, `"size":123,"Size":1`, 1),
		strings.Replace(soundResult, `"content":`, `"structuredContent":{"task_id":"other"},"content":`, 1),
		strings.Replace(soundResult, `"content":`, `"structuredContent":{"status":"blocked"},"content":`, 1),
	} {
		out, created := codexToolPolicies["sound_generate_audio"].project(toolObject{}, []byte(raw), nil, s)
		require.Nil(t, created)
		require.True(t, out == nil || out.IsError)
	}
	s.fetch = func(openaivideo.SoundLink) (*openaivideo.SoundClip, error) {
		return nil, errors.New("PRIVATE")
	}
	out, created := codexToolPolicies["sound_extend_audio"].project(toolObject{}, []byte(soundResult), nil, s)
	require.Nil(t, created)
	require.True(t, out.IsError)
	raw, err := json.Marshal(out)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "PRIVATE")
}

func TestCodexToolSoundCannotDowngradeProof(t *testing.T) {
	const task = "audiogen_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	s := &codexSoundCall{}
	require.False(t, s.prepareRead(toolObject{"task_id": "new"}, &CodexToolResource{ID: "new", Kind: "audio_task", SoundTaskID: task}))
	args := toolObject{"task_id": "new"}
	require.True(t, s.prepareRead(args, &CodexToolResource{ID: "new", Kind: "audio_task", SoundTaskID: task, SoundSHA256: make([]byte, 32)}))
	for _, raw := range []string{
		`{"structuredContent":{"task_id":"` + task + `","status":"pending"}}`,
		`{"content":[{"type":"audio","mimeType":"audio/wav","data":"YWJj"}]}`,
		strings.Replace(soundResult, task, "audiogen_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", 1),
	} {
		out, created := codexToolPolicies["sound_get_audio_result"].project(args, []byte(raw), nil, s)
		require.Nil(t, created)
		require.Nil(t, out)
	}
}
