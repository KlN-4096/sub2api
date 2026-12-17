package openaivideo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/stretchr/testify/require"
)

const clientRequest = `{"model":"gpt-6.3-astra","stream":true,"store":false,"tools":[{"type":"video_read","execution":"client"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"},{"type":"input_text","text":"Describe it."}]}]}`

func TestMediaNativeClientReference(t *testing.T) {
	if id, matched, err := Reference([]byte(clientRequest)); !matched || id != "" || err != nil {
		t.Fatalf("client video should not require a staged MP4: %q, %t, %v", id, matched, err)
	}
}

func TestMediaStagedAudio(t *testing.T) {
	store := NewStore()
	defer store.Stop()
	wav := append([]byte("RIFF\x00\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data\x00\x02\x00\x00"), make([]byte, 512)...)
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	id := uploadOK(t, store, alice, wav)
	body := []byte(`{"input":[{"role":"user","content":[{"type":"input_audio","file_id":"` + id + `"}]}]}`)
	if _, matched, err := Reference(body); !matched || err != nil {
		t.Fatalf("staged audio not recognized: %t, %v", matched, err)
	}
	owner, ok := alice.owner()
	ctx, release, err := store.Bind(t.Context(), owner, ok, body)
	require.NoError(t, err)
	defer release()
	require.True(t, SingleTurn(ctx))
	require.Nil(t, File(ctx))
	toolBody := []byte(`{"tools":[{"type":"video_read","execution":"client"},{"type":"function","name":"audio"}],"tool_choice":{"type":"function","name":"audio"},"input":[{"type":"function_call","name":"audio","call_id":"call_1","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":[{"type":"input_audio","file_id":"` + id + `"}]}]}`)
	trimmed, err := WithoutPassiveTool(toolBody)
	require.NoError(t, err)
	require.NotContains(t, string(trimmed), "video_read")
	require.Equal(t, "audio", ojson.GetBytes(trimmed, "tool_choice.name").String())
	toolCtx, toolRelease, err := store.Bind(t.Context(), owner, ok, toolBody)
	require.NoError(t, err)
	_, err = RunSingle(toolCtx, toolBody, func(payload []byte, _ *Turn) ([]byte, error) {
		require.True(t, strings.HasPrefix(ojson.GetBytes(payload, "input.1.output.0.audio_url").String(), "data:audio/wav;base64,UklG"))
		require.NotContains(t, string(payload), "video_read")
		require.Equal(t, "audio", ojson.GetBytes(payload, "tool_choice.name").String())
		require.NotContains(t, string(payload), "file_id")
		return []byte(answerBody), nil
	})
	toolRelease()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, doDelete(store, alice, id).Code)
	out, err := RunSingle(ctx, body, func(payload []byte, turn *Turn) ([]byte, error) {
		require.Nil(t, turn)
		require.True(t, strings.HasPrefix(ojson.GetBytes(payload, "input.0.content.0.audio_url").String(), "data:audio/wav;base64,UklG"))
		require.NotContains(t, string(payload), "file_id")
		return []byte(answerBody), nil
	})
	require.NoError(t, err)
	require.Equal(t, answerBody, string(out))
	release()
	require.Zero(t, usedBytes(store))
	_, _, err = store.Bind(t.Context(), owner, ok, body)
	require.ErrorIs(t, err, ErrFileNotFound)
}

func TestMediaHostedAudioReplay(t *testing.T) {
	const sound = "data:audio/wav;base64,Yg=="
	v := &scriptedTurnViewer{fn: func(int) ([]string, error) {
		return []string{"data:image/jpeg;base64,YQ==", sound}, nil
	}}
	ctx := WithNativeVideo(WithFile(t.Context(), "file-control", []byte("control")))
	ctx = WithFrameModerator(ctx, func(_ context.Context, images []string) error {
		if len(images) != 1 || !strings.HasPrefix(images[0], "data:image/") {
			t.Fatalf("only images should enter frame moderation: %q", images)
		}
		return nil
	})
	turns := 0
	out, err := runVideoFixture(ctx, []byte(requestBody), v, func(body []byte) ([]byte, error) {
		turns++
		if turns == 1 {
			return []byte(callBody), nil
		}
		if ojson.GetBytes(body, "input.3.content.1.audio_url").String() != sound {
			t.Fatal("missing soundtrack in replay")
		}
		return []byte(answerBody), nil
	})
	if err != nil || ojson.GetBytes(out, "output.0.modalities.1").String() != "audio" || bytes.Contains(out, []byte("base64")) {
		t.Fatalf("invalid output: %s %v", out, err)
	}
	require.Equal(t, "video_read_call_output", ojson.GetBytes(out, "output.1.type").String())
	require.Equal(t, "call_1", ojson.GetBytes(out, "output.1.call_id").String())
	require.True(t, ojson.GetBytes(out, "output.1.output.audio.start_seconds").Exists())
	require.True(t, ojson.GetBytes(out, "output.1.output.frames.0.timestamp_seconds").Exists())
}

func TestMediaHostedAudioTamperAndTextHistory(t *testing.T) {
	body := strings.Replace(requestBody, `"input":[`, `"stream":true,"input":[{"role":"developer","content":"be brief"},{"role":"assistant","content":[{"type":"output_text","text":"ok"}]},`, 1)
	v := &scriptedTurnViewer{fn: func(int) ([]string, error) {
		return []string{"data:image/jpeg;base64,YQ==", "data:audio/wav;base64,Yg=="}, nil
	}}
	ctx := WithNativeVideo(WithFile(t.Context(), "file-control", []byte("control")))
	_, err := Run(ctx, []byte(body), v, func(payload []byte, turn *Turn) ([]byte, error) {
		if turn.Uploaded() {
			payload = bytes.Replace(payload, []byte("Yg=="), []byte("Yw=="), 1)
		}
		if err := turn.Prepare(ctx, payload); err != nil {
			return nil, err
		}
		return []byte(callBody), nil
	})
	require.ErrorContains(t, err, "changed")
	require.Equal(t, 1, v.calls)
}

func TestMediaFormatsAndOwnerBoundReferences(t *testing.T) {
	fx := mp4Fixtures(t)
	media, err := detectMedia(fx["audio"])
	require.NoError(t, err)
	require.Equal(t, "audio/mp4", media.audioMIME)
	require.Error(t, ValidateMP4(fx["audio"]))
	for mime, data := range map[string][]byte{
		"audio/mpeg": []byte("ID3\x04\x00\x00\x00\x00\x00\x00\xff\xfb\x90\x64\x00"),
		"audio/ogg":  append(append([]byte("OggS\x00"), make([]byte, 22)...), []byte("OpusHead")...),
		"audio/webm": []byte("\x1a\x45\xdf\xa3webm\x16\x54\xae\x6bA_OPUS"),
	} {
		got, err := detectMedia(data)
		require.NoError(t, err)
		require.Equal(t, mime, got.audioMIME)
	}
	for _, data := range [][]byte{[]byte("ID3"), []byte("RIFF1234WAVE"), []byte("OggS"), []byte("\x1a\x45\xdf\xa3webm"), fx["audio"][:42]} {
		_, err := detectMedia(data)
		require.Error(t, err)
	}
	s := NewStore()
	defer s.Stop()
	aid, vid := uploadOK(t, s, alice, fx["audio"]), uploadOK(t, s, alice, fx["faststart"])
	aliceID, ok := alice.owner()
	bobID, _ := bob.owner()
	hosted := strings.Replace(requestBody, "file-control", vid, 1)
	ctx, release, err := s.Bind(t.Context(), aliceID, ok, []byte(hosted))
	require.NoError(t, err)
	require.Equal(t, "clip.mp4", FileName(ctx))
	require.False(t, RequiresDirectOAuth(ctx))
	release()
	stream := ojson.NewDoc([]byte(hosted))
	require.NoError(t, stream.Set("stream", true))
	ctx, release, err = s.Bind(t.Context(), aliceID, ok, stream.Bytes())
	require.NoError(t, err)
	require.True(t, RequiresDirectOAuth(ctx))
	release()
	audio := `{"input":[{"role":"user","content":[{"type":"input_audio","file_id":"` + aid + `"}]}]}`
	_, _, err = s.Bind(t.Context(), bobID, ok, []byte(audio))
	require.ErrorIs(t, err, ErrFileNotFound)
	_, _, err = s.Bind(t.Context(), aliceID, ok, []byte(strings.Replace(requestBody, "file-control", aid, 1)))
	require.ErrorContains(t, err, "requires a video")
	_, _, err = s.Bind(t.Context(), aliceID, ok, []byte(strings.Replace(audio, aid, vid, 1)))
	require.ErrorContains(t, err, "requires an audio")
	for _, b := range []string{strings.Replace(audio, aid, "file-native", 1), `{"input":[{"role":"user","content":[{"type":"input_audio","audio_url":"data:audio/wav;base64,Yg=="}]}]}`, `{"tools":[{"type":"function","name":"video_read"}]}`} {
		_, matched, _ := Reference([]byte(b))
		require.False(t, matched)
	}
	require.Equal(t, http.StatusOK, doDelete(s, alice, aid).Code)
	require.Equal(t, http.StatusOK, doDelete(s, alice, vid).Code)
	require.Zero(t, usedBytes(s))
}

func TestMediaRemoteSoundtrackAndBudget(t *testing.T) {
	const audio = `{"type":"audio","mimeType":"audio/wav","data":"YQ=="}`
	blocks := `{"content":[` + audio + `,` + imageBlocks(maxFrames) + `]}`
	transport := &fakeTransport{handle: mcpHandler(t, func() *http.Response {
		return response(200, "application/json", `{"jsonrpc":"2.0","id":1,"result":`+blocks+`}`)
	})}
	ctx := context.WithValue(t.Context(), fileKey{}, stagedFile{hasAudio: true, native: true})
	media, err := newRemote(transport).View(ctx, "sediment://file_abc", 0, 2, 2)
	require.NoError(t, err)
	require.Len(t, media, maxFrames+1)
	require.Equal(t, "data:audio/wav;base64,YQ==", media[maxFrames])
	require.Equal(t, `["frames","audio"]`, ojson.Get(transport.all()[2].Body, "params.arguments.modalities").Raw)
	store := NewStore()
	defer store.Stop()
	lease := store.NewWorkingLease()
	defer lease.ReleaseAll()
	for _, bad := range []string{strings.Replace(blocks, "audio/wav", "text/plain", 1), strings.Replace(blocks, "YQ==", "!bad", 1), strings.Replace(blocks, audio, audio+","+audio, 1)} {
		_, _, err := mediaFromResult([]byte(bad), 0, lease, true)
		require.Error(t, err)
		require.Zero(t, store.WorkingUsed())
	}
	frames, frameBytes, err := mediaFromResult([]byte(blocks), 0, nil, false)
	require.NoError(t, err)
	require.Len(t, frames, maxFrames)
	_, _, err = mediaFromResult([]byte(blocks), frameBytes, lease, true)
	require.ErrorContains(t, err, "budget")
	require.Zero(t, store.WorkingUsed())
}

func TestMediaClientReplayAndStream(t *testing.T) {
	store := NewStore()
	defer store.Stop()
	owner, ok := alice.owner()
	call := func(body string, check func([]byte) string) []byte {
		t.Helper()
		ctx, release, err := store.Bind(t.Context(), owner, ok, []byte(body))
		require.NoError(t, err)
		defer release()
		out, err := RunSingle(ctx, []byte(body), func(payload []byte, _ *Turn) ([]byte, error) {
			require.NotContains(t, string(payload), "input_video_reference")
			return []byte(check(payload)), nil
		})
		require.NoError(t, err)
		return out
	}
	meta := call(clientRequest, func(payload []byte) string {
		require.Equal(t, metadataTool, ojson.GetBytes(payload, "tool_choice.name").String())
		return `{"status":"completed","output":[{"type":"function_call","call_id":"call_a","name":"client_video_metadata","arguments":"{\"video_id\":\"clip\"}"}]}`
	})
	require.Equal(t, "video_metadata_call", ojson.GetBytes(meta, "output.0.type").String())
	withMeta := strings.TrimSuffix(clientRequest, "]}") + `,` + ojson.GetBytes(meta, "output.0").Raw + `,{"type":"video_metadata_call_output","execution":"client","call_id":"call_a","output":{"duration_seconds":2,"has_audio":true,"width":320,"height":180,"source_fps":12}}]}`
	read := call(withMeta, func(payload []byte) string {
		require.Equal(t, readTool, ojson.GetBytes(payload, "tool_choice.name").String())
		require.Equal(t, "call_a", ojson.GetBytes(payload, "input.2.call_id").String())
		return `{"status":"completed","output":[{"type":"function_call","call_id":"call_b","name":"client_video_read","arguments":"{\"video_id\":\"clip\",\"start\":0,\"end\":3,\"fps\":2}"}]}`
	})
	require.Equal(t, "video_read_call", ojson.GetBytes(read, "output.0.type").String())
	require.Equal(t, "audio", ojson.GetBytes(read, "output.0.modalities.1").String())
	require.Equal(t, 2.0, ojson.GetBytes(read, "output.0.end_seconds").Float())
	withRead := strings.TrimSuffix(withMeta, "]}") + `,` + ojson.GetBytes(read, "output.0").Raw + `,{"type":"video_read_call_output","execution":"client","status":"completed","call_id":"call_b","output":{"frames":[{"timestamp_seconds":0,"image_url":"data:image/png;base64,YQ=="}],"audio":{"start_seconds":0,"audio_url":"data:audio/wav;base64,Yg=="}}}]}`
	answer := call(withRead, func(payload []byte) string {
		require.Equal(t, "call_b", ojson.GetBytes(payload, "input.4.call_id").String())
		require.Equal(t, "data:audio/wav;base64,Yg==", ojson.GetBytes(payload, "input.5.content.1.audio_url").String())
		require.Equal(t, "data:image/png;base64,YQ==", ojson.GetBytes(payload, "input.5.content.0.image_url").String())
		return answerBody
	})
	w := httptest.NewRecorder()
	require.NoError(t, WriteStream(w, answer))
	require.Contains(t, w.Body.String(), "event: response.output_text.delta")
	require.Contains(t, w.Body.String(), "event: response.completed")
	require.NotContains(t, w.Body.String(), "client_video")
	require.NotContains(t, w.Body.String(), "base64")
	silent := call(strings.Replace(withMeta, `"has_audio":true`, `"has_audio":false`, 1), func([]byte) string {
		return `{"status":"completed","output":[{"type":"function_call","call_id":"call_c","name":"client_video_read","arguments":"{\"video_id\":\"clip\",\"start\":0,\"end\":2,\"fps\":2}"}]}`
	})
	require.Equal(t, `["frames"]`, ojson.GetBytes(silent, "output.0.modalities").Raw)
	for _, bad := range []string{
		strings.Replace(withRead, `"call_b"`, `"bad"`, 1),
		strings.Replace(withRead, "data:image/png", "https://example.invalid", 1),
		strings.Replace(withRead, `"timestamp_seconds":0`, `"timestamp_seconds":3`, 1),
		strings.Replace(withRead, "data:audio/wav", "data:text/html", 1),
		strings.Replace(withRead, `"audio":{`, `"missing_audio":{`, 1),
	} {
		ctx, release, err := store.Bind(t.Context(), owner, ok, []byte(bad))
		require.NoError(t, err)
		_, err = RunSingle(ctx, []byte(bad), func([]byte, *Turn) ([]byte, error) { t.Fatal("invalid call reached inference"); return nil, nil })
		release()
		require.True(t, errors.As(err, new(TurnError)))
	}
}
