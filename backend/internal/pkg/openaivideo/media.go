package openaivideo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/MoeForge/moego/ojson"
)

const (
	// Base64 must fit alongside replay and transform buffers in the shared lease.
	maxStagedAudioBytes = DefaultMaxTurnFrameBytes / 4 * 3
	maxAudioFiles       = 16
)

type mediaTracks struct{ video, audio bool }

type mediaType struct {
	audioMIME string // empty for video
	hasAudio  bool   // video has a soundtrack
}

// Identify containers by contents, not a multipart filename or caller MIME.
// Decoding remains upstream. Never treat a video with an audio track as M4A.
func detectMedia(data []byte) (mediaType, error) {
	invalid := errors.New("expected MP4 or WebM video, or WAV, MP3, M4A, Ogg or WebM audio")
	var tracks mediaTracks
	switch {
	case len(data) >= 8 && string(data[4:8]) == "ftyp":
		if err := inspectMP4(data, &tracks); err != nil {
			return mediaType{}, err
		}
		if tracks.video {
			return mediaType{hasAudio: tracks.audio}, nil
		}
		if tracks.audio {
			return mediaType{audioMIME: "audio/mp4"}, nil
		}
	case bytes.HasPrefix(data, []byte{0x1a, 0x45, 0xdf, 0xa3}):
		// WebM TrackEntry.CodecID is in the header before the first cluster.
		header := data[:min(len(data), 1<<20)]
		header, _, _ = bytes.Cut(header, []byte{0x1f, 0x43, 0xb6, 0x75})
		if !bytes.Contains(header, []byte("webm")) || !bytes.Contains(header, []byte{0x16, 0x54, 0xae, 0x6b}) {
			return mediaType{}, invalid
		}
		audio := bytes.Contains(header, []byte("A_OPUS")) || bytes.Contains(header, []byte("A_VORBIS"))
		if bytes.Contains(header, []byte("V_VP8")) || bytes.Contains(header, []byte("V_VP9")) || bytes.Contains(header, []byte("V_AV1")) {
			return mediaType{hasAudio: audio}, nil
		}
		if audio {
			return mediaType{audioMIME: "audio/webm"}, nil
		}
	case len(data) > 44 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WAVE":
		if validWAV(data) {
			return mediaType{audioMIME: "audio/wav"}, nil
		}
	case len(data) > 32 && string(data[:5]) == "OggS\x00":
		first := 27 + int(data[26])
		if first < len(data) && (bytes.HasPrefix(data[first:], []byte("OpusHead")) || bytes.HasPrefix(data[first:], []byte("\x01vorbis"))) {
			return mediaType{audioMIME: "audio/ogg"}, nil
		}
	case validMP3Header(data):
		return mediaType{audioMIME: "audio/mpeg"}, nil
	}
	return mediaType{}, invalid
}

func validWAV(data []byte) bool {
	hasFormat := false
	for b := data[12:]; len(b) >= 8; {
		size := int64(binary.LittleEndian.Uint32(b[4:8]))
		if string(b[:4]) == "data" {
			return hasFormat && len(b) > 8 && size > 0 && (size <= int64(len(b)-8) || size == 0xffffffff)
		}
		if size+size%2 > int64(len(b)-8) {
			return false
		}
		if string(b[:4]) == "fmt " && size >= 16 {
			hasFormat = binary.LittleEndian.Uint16(b[10:12]) > 0 && binary.LittleEndian.Uint32(b[12:16]) > 0
		}
		b = b[8+size+size%2:]
	}
	return false
}

func validMP3Header(data []byte) bool {
	if len(data) >= 10 && string(data[:3]) == "ID3" {
		n := 0
		for _, x := range data[6:10] {
			if x > 127 {
				return false
			}
			n = n<<7 | int(x)
		}
		if n+10 > len(data) {
			return false
		}
		data = data[n+10:]
	}
	return len(data) > 4 && data[0] == 0xff && data[1]&0xe6 == 0xe2 && data[1]&0x18 != 0x08 &&
		data[2]&0xf0 != 0xf0 && data[2]&0x0c != 0x0c
}

type mediaRequest struct {
	audio      map[string]*storedFile
	client     bool
	audioBytes int
}

type mediaKey struct{}

func requestFromContext(ctx context.Context) *mediaRequest {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(mediaKey{}).(*mediaRequest)
	return r
}

// SingleTurn distinguishes client-owned reads and staged audio from the
// multi-turn hosted loop. All three share the account, identity and quota gate.
func SingleTurn(ctx context.Context) bool {
	return requestFromContext(ctx) != nil
}

// The API-key relay only accepts non-streaming hosted video. Client tool
// calls, staged audio and the buffered SSE adapter run on the OAuth bridge.
func RequiresDirectOAuth(ctx context.Context) bool {
	return SingleTurn(ctx) || fileFromContext(ctx).stream
}

func AudioBytes(ctx context.Context) int {
	if r := requestFromContext(ctx); r != nil {
		return r.audioBytes
	}
	return 0
}

var ErrFileNotFound = errors.New("media file not found")

// Bind acquires owner-scoped leases, without expanding file data into the
// canonical request, ops logs, or the scheduler. Release holds across attempts.
func (s *Store) Bind(ctx context.Context, owner OwnerHash, hasOwner bool, body []byte) (context.Context, func(), error) {
	ref, matched, err := inspectReference(body)
	if err != nil {
		return ctx, nil, err
	}
	if !matched {
		return ctx, nil, errors.New("missing video or audio reference")
	}
	if ref.video != "" {
		entry, done, ok := s.acquireMedia(owner, hasOwner, ref.video)
		if !ok {
			return ctx, nil, ErrFileNotFound
		}
		if entry.media.audioMIME != "" {
			done()
			return ctx, nil, errors.New("input_video_reference requires a video file")
		}
		file := stagedFile{
			id: ref.video, filename: entry.filename, data: entry.data,
			hasAudio: entry.media.hasAudio, stream: ojson.GetBytes(body, "stream").Bool(),
		}
		return context.WithValue(ctx, fileKey{}, file), done, nil
	}
	r := &mediaRequest{client: ref.client, audio: make(map[string]*storedFile)}
	var releases []func()
	release := sync.OnceFunc(func() {
		for _, fn := range releases {
			fn()
		}
	})
	var rawSize int
	for _, id := range ref.audio {
		entry := r.audio[id]
		if entry == nil {
			file, done, ok := s.acquireMedia(owner, hasOwner, id)
			if !ok {
				release()
				return ctx, nil, ErrFileNotFound
			}
			releases = append(releases, done)
			if file.media.audioMIME == "" {
				release()
				return ctx, nil, errors.New("input_audio requires an audio file")
			}
			entry = file
			r.audio[id] = entry
		}
		r.audioBytes += base64.StdEncoding.EncodedLen(len(entry.data)) + len("data:;base64,") + len(entry.media.audioMIME)
		rawSize += len(entry.data)
		if rawSize > maxStagedAudioBytes {
			release()
			return ctx, nil, errors.New("combined audio files exceed the 12 MiB limit")
		}
	}
	if len(body)+r.audioBytes > maxClientBodyBytes {
		release()
		return ctx, nil, errors.New("combined client media and input exceed the 20 MiB bridge limit")
	}
	return context.WithValue(ctx, mediaKey{}, r), release, nil
}

type mediaReference struct {
	video  string
	audio  []string
	client bool
}

func inspectReference(body []byte) (mediaReference, bool, error) {
	var ref mediaReference
	if !MayContainVideoReference(body) {
		return ref, false, nil
	}
	root := ojson.ParseBytes(body)
	var hosted, invalid bool
	var hasClientReference bool
	for _, tool := range root.Get("tools").Array() {
		if tool.Get("type").String() == "video_read" {
			if tool.Get("execution").String() == "client" {
				if ref.client {
					invalid = true
				}
				ref.client = true
			} else {
				hosted = true
			}
		}
	}
	for _, m := range root.Get("input").Array() {
		parts := m.Get("content")
		toolOutput := m.Get("type").String() == "function_call_output"
		if toolOutput {
			parts = m.Get("output")
		}
		for _, p := range parts.Array() {
			switch p.Get("type").String() {
			case "input_video_reference":
				if p.Get("execution").String() != "client" {
					hosted = true
				} else {
					hasClientReference = true
					if !ref.client || p.Get("file_id").String() != "" || p.Get("video_id").Type != ojson.String || strings.TrimSpace(p.Get("video_id").String()) == "" {
						invalid = true
					}
				}
			case "input_audio":
				if id := p.Get("file_id").String(); validStoreFileID(id) {
					if p.Get("audio_url").String() != "" || (!toolOutput && m.Get("role").String() != "user") || len(ref.audio) >= maxAudioFiles {
						invalid = true
					} else {
						ref.audio = append(ref.audio, id)
					}
				}
			}
		}
	}
	if invalid || (hosted && (ref.client || len(ref.audio) != 0)) {
		return ref, true, errors.New("invalid or mixed video/audio references")
	}
	if hosted {
		id, matched, err := hostedReference(body)
		ref.video = id
		return ref, matched, err
	}
	if !hasClientReference && len(ref.audio) == 0 {
		// A passive declaration alone should not seize ordinary requests.
		return ref, false, nil
	}
	if !root.Get("input").IsArray() || !ojson.ValidBytes(body) || root.Get("previous_response_id").String() != "" || root.Get("conversation").Exists() || root.Get("background").Bool() || root.Get("functions").Exists() || root.Get("function_call").Exists() {
		return ref, true, errors.New("media bridge requires stateless input history, without previous_response_id or background")
	}
	return ref, true, nil
}

// WithoutPassiveTool removes only an idle client video declaration. Callers
// must opt into bridging or first receive an explicit unsupported-tool error.
func WithoutPassiveTool(body []byte) ([]byte, error) {
	root := ojson.ParseBytes(body)
	if root.Get("previous_response_id").String() != "" || root.Get("conversation").Exists() {
		// A delta alone cannot prove the previous turn has no active media.
		return body, nil
	}
	if choice := root.Get("tool_choice"); choice.Exists() && choice.Type != ojson.Null && choice.String() != "auto" && choice.String() != "none" && choice.Get("type").String() != "function" {
		return body, nil
	}
	for _, item := range root.Get("input").Array() {
		if kind := item.Get("type").String(); strings.HasPrefix(kind, "video_") || strings.HasPrefix(kind, "input_video") {
			return body, nil
		}
		for _, field := range []string{"content", "output"} {
			for _, part := range item.Get(field).Array() {
				if strings.HasPrefix(part.Get("type").String(), "input_video") {
					return body, nil
				}
			}
		}
	}
	var remaining []json.RawMessage
	tools := root.Get("tools").Array()
	for _, tool := range tools {
		if tool.Get("type").String() == "video_read" {
			if tool.Get("execution").String() != "client" {
				return body, nil
			}
			continue
		}
		remaining = append(remaining, json.RawMessage(tool.Raw))
	}
	if len(remaining) == len(tools) {
		return body, nil
	}
	doc := ojson.NewDoc(body)
	if len(remaining) == 0 {
		if err := doc.Delete("tools"); err != nil {
			return nil, err
		}
	} else if err := doc.Set("tools", remaining); err != nil {
		return nil, err
	}
	return doc.Bytes(), nil
}
