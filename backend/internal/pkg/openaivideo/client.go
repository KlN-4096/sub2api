package openaivideo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/MoeForge/moego/ojson"
)

// The Codex Responses endpoint accepts images, audio and functions, but not
// the public API's video_read tool. Keep the translation stateless: only the
// client stores the video and call history. Never interpret a video_id as a URL.
const (
	metadataTool       = "client_video_metadata"
	readTool           = "client_video_read"
	maxReadCalls       = 64
	maxClientFrames    = 256
	maxClientVideos    = 16
	maxClientBodyBytes = maxVideoRequestBodyBytes + DefaultMaxTurnFrameBytes
)

type object = map[string]any

type clientVideo struct {
	metadata bool
	audio    bool
	duration float64
	read     bool
}

type clientReplay struct {
	videos  map[string]*clientVideo
	pending map[string]object
	frames  []string
}

func RunSingle(ctx context.Context, body []byte, infer func([]byte, *Turn) ([]byte, error)) ([]byte, error) {
	r := requestFromContext(ctx)
	if r == nil {
		return nil, NewTurnError("missing client media request")
	}
	if len(body)+r.audioBytes > maxClientBodyBytes {
		return nil, NewTurnError("combined client media and input exceed the 20 MiB bridge limit")
	}
	estimate := int64(len(body)+r.audioBytes) + 64<<10
	lease := WorkingLeaseFromContext(ctx)
	if lease != nil {
		if err := lease.SetDocBytes(estimate * 2); err != nil {
			return nil, err
		}
		defer func() { _ = lease.SetDocBytes(0) }()
	}
	var req object
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if decoder.Decode(&req) != nil {
		return nil, NewTurnError("invalid media request")
	}
	replay := clientReplay{videos: make(map[string]*clientVideo), pending: make(map[string]object)}
	if err := replay.translateInput(r, req); err != nil {
		return nil, err
	}
	if err := replay.translateTools(r, req); err != nil {
		return nil, err
	}
	if moderate := frameModeratorFromContext(ctx); moderate != nil && len(replay.frames) > 0 {
		if err := moderate(ctx, replay.frames); err != nil {
			return nil, VideoFailure(ctx, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(req)
	if err != nil || int64(len(payload)) > estimate {
		return nil, NewTurnError("media replay exceeds request budget")
	}
	if lease != nil {
		if err := lease.SetTurnPayloadBytes(int64(len(payload))); err != nil {
			return nil, err
		}
	}
	response, err := infer(payload, nil)
	if err != nil {
		// Unlike the hosted loop, no upload has occurred. Preserve the
		// inference layer's classified retry for an unbilled terminal failure.
		return nil, err
	}
	result := ojson.ParseBytes(response)
	if !result.Get("output").IsArray() {
		return nil, NewPostUploadStatusError(http.StatusBadGateway)
	}
	if err := validateTerminalTurnResponse(result); err != nil {
		return nil, err
	}
	if !r.client {
		return response, nil
	}
	final := ojson.NewDoc(response)
	if err := restoreFinalResponseRequestSettings(final, body, result); err != nil {
		return nil, err
	}
	if err := final.SetRaw("output", "[]"); err != nil {
		return nil, err
	}
	for _, item := range result.Get("output").Array() {
		name := item.Get("name").String()
		if item.Get("type").String() != "function_call" || (name != metadataTool && name != readTool) {
			if err := final.SetRaw("output.-1", item.Raw); err != nil {
				return nil, err
			}
			continue
		}
		call, err := replay.toNativeCall(item)
		if err != nil {
			return nil, err
		}
		if err := final.Set("output.-1", call); err != nil {
			return nil, err
		}
	}
	return final.Bytes(), nil
}

func (s *clientReplay) translateInput(r *mediaRequest, req object) error {
	input, _ := req["input"].([]any)
	var items []any
	usedAudio := 0
	seen := make(map[string]bool)
	for _, raw := range input {
		item, _ := raw.(object)
		if !r.client && strings.HasPrefix(stringField(item, "type"), "video_") {
			return NewTurnError("client video replay requires a video_read tool")
		}
		switch item["type"] {
		case "video_metadata_call", "video_read_call":
			callID, _ := item["call_id"].(string)
			videoID, _ := item["video_id"].(string)
			if callID == "" || len(callID) > 256 || strings.TrimSpace(callID) != callID || item["execution"] != "client" || s.videos[videoID] == nil || seen[callID] || len(seen) >= maxReadCalls {
				return NewTurnError("invalid client video call or video_id")
			}
			s.pending[callID] = item
			seen[callID] = true
			args := object{"video_id": videoID}
			name := metadataTool
			if item["type"] == "video_read_call" {
				name = readTool
				frames, _ := item["frames"].(object)
				args["start"], args["end"], args["fps"] = item["start_seconds"], item["end_seconds"], frames["fps"]
			}
			encoded, err := json.Marshal(args)
			if err != nil {
				return err
			}
			items = append(items, object{"type": "function_call", "name": name, "call_id": callID, "arguments": string(encoded)})
		case "video_metadata_call_output", "video_read_call_output":
			output, err := s.translateOutput(item)
			if err != nil {
				return err
			}
			items = append(items, output...)
		default:
			parts, _ := item["content"].([]any)
			toolOutput := item["type"] == "function_call_output"
			if toolOutput {
				parts, _ = item["output"].([]any)
			}
			for i, part := range parts {
				p, _ := part.(object)
				switch p["type"] {
				case "input_video_reference":
					id, _ := p["video_id"].(string)
					if id == "" || len(id) > 64 || item["role"] != "user" || !r.client || (len(s.videos) >= maxClientVideos && s.videos[id] == nil) {
						return NewTurnError("invalid client video reference")
					}
					if s.videos[id] == nil {
						s.videos[id] = &clientVideo{audio: true}
					}
					quoted, err := json.Marshal(id)
					if err != nil {
						return err
					}
					parts[i] = object{"type": "input_text", "text": "[Client video ID: " + string(quoted) + ". Inspect it using the video tools before answering.]"}
				case "input_audio":
					id, _ := p["file_id"].(string)
					if id == "" {
						continue
					}
					file := r.audio[id]
					if file == nil || (!toolOutput && item["role"] != "user") {
						return NewTurnError("invalid audio reference")
					}
					usedAudio += base64.StdEncoding.EncodedLen(len(file.data)) + len("data:;base64,") + len(file.media.audioMIME)
					if usedAudio > r.audioBytes {
						return NewTurnError("audio reference changed")
					}
					delete(p, "file_id")
					p["audio_url"] = "data:" + file.media.audioMIME + ";base64," + base64.StdEncoding.EncodeToString(file.data)
				}
			}
			items = append(items, raw)
		}
	}
	if len(s.pending) != 0 || usedAudio != r.audioBytes {
		return NewTurnError("replay all requested video outputs with the original call_id and media references")
	}
	req["input"] = items
	return nil
}

func (s *clientReplay) translateOutput(item object) ([]any, error) {
	callID, _ := item["call_id"].(string)
	call := s.pending[callID]
	kind, _ := call["type"].(string)
	if call == nil || item["execution"] != "client" || item["type"] != kind+"_output" {
		return nil, NewTurnError("unmatched client video output")
	}
	delete(s.pending, callID)
	videoID, _ := call["video_id"].(string)
	video := s.videos[videoID]
	result := object{"type": "function_call_output", "call_id": callID}
	if diagnostic, ok := item["output"].(string); ok {
		// A client may be unable to decode the requested interval. Do not
		// force another identical tool call before it can explain the failure.
		video.read = true
		result["output"] = diagnostic
		return []any{result}, nil
	}
	out, _ := item["output"].(object)
	if kind == "video_metadata_call" {
		duration, ok := mediaNumber(out["duration_seconds"])
		hasAudio, audioOK := out["has_audio"].(bool)
		if !ok || duration <= 0 || !audioOK {
			return nil, NewTurnError("invalid video metadata")
		}
		video.duration, video.audio, video.metadata = duration, hasAudio, true
		encoded, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		result["output"] = string(encoded)
		return []any{result}, nil
	}
	var parts []object
	var stamps []float64
	start, startOK := mediaNumber(call["start_seconds"])
	end, endOK := mediaNumber(call["end_seconds"])
	if !startOK || !endOK || start < 0 || start >= end || item["status"] != "completed" || call["status"] != "completed" {
		return nil, NewTurnError("invalid video time range or status")
	}
	var wantFrames, wantAudio bool
	modes, _ := call["modalities"].([]any)
	for _, m := range modes {
		switch m {
		case "frames":
			wantFrames = true
		case "audio":
			wantAudio = true
		default:
			return nil, NewTurnError("unknown video read modality")
		}
	}
	frames, _ := out["frames"].([]any)
	if (len(frames) > 0) != wantFrames || (out["audio"] != nil && !wantAudio) || (wantAudio && video.metadata && video.audio && out["audio"] == nil) {
		return nil, NewTurnError("return the requested frames and audio together, or a diagnostic string")
	}
	previous := -1.0
	for _, frame := range frames {
		f, _ := frame.(object)
		stamp, ok := mediaNumber(f["timestamp_seconds"])
		url, _ := f["image_url"].(string)
		if !ok || stamp < start || stamp >= end || stamp <= previous || len(s.frames) >= maxClientFrames ||
			!inlineMedia(url, "image/jpeg", "image/png") {
			return nil, NewTurnError("expected ordered inline JPEG/PNG frames within the requested time range")
		}
		s.frames = append(s.frames, url)
		stamps = append(stamps, stamp)
		parts = append(parts, object{"type": "input_image", "image_url": url})
		previous = stamp
	}
	info := object{"video_id": videoID, "frame_timestamps_seconds": stamps, "audio_present": false}
	if out["audio"] != nil {
		audio, _ := out["audio"].(object)
		stamp, ok := mediaNumber(audio["start_seconds"])
		url, _ := audio["audio_url"].(string)
		if !ok || math.Abs(stamp-start) > 1e-6 || !inlineMedia(url, "audio/wav", "audio/mp4") {
			return nil, NewTurnError("expected a synchronized inline WAV or M4A clip")
		}
		parts = append(parts, object{"type": "input_audio", "audio_url": url})
		info["audio_present"], info["audio_start_seconds"] = true, stamp
	}
	if len(parts) == 0 {
		return nil, NewTurnError("missing video frames/audio; return a diagnostic string if media is unavailable")
	}
	encoded, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	video.read = true
	result["output"] = "Media follows in order. " + string(encoded)
	return []any{result, object{"role": "user", "content": parts}}, nil
}

func mediaNumber(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
}

func stringField(o object, key string) string {
	v, _ := o[key].(string)
	return v
}

func inlineMedia(url, mime1, mime2 string) bool {
	prefix, content, ok := strings.Cut(url, ";base64,")
	return ok && (prefix == "data:"+mime1 || prefix == "data:"+mime2) && validStdBase64(content)
}

func (s *clientReplay) translateTools(r *mediaRequest, req object) error {
	tools, _ := req["tools"].([]any)
	var translated []any
	var ids []string
	needsMetadata, needsRead := false, false
	for id, video := range s.videos {
		ids = append(ids, id)
		needsMetadata = needsMetadata || (!video.metadata && !video.read)
		needsRead = needsRead || !video.read
	}
	slices.Sort(ids)
	choice, _ := req["tool_choice"].(object)
	for _, raw := range tools {
		tool, _ := raw.(object)
		switch tool["type"] {
		case "function", "namespace", "custom", "web_search", "web_search_preview", "tool_search":
			fn, _ := tool["function"].(object)
			if tool["name"] == readTool || tool["name"] == metadataTool || fn["name"] == readTool || fn["name"] == metadataTool {
				return NewTurnError("reserved video function name")
			}
			translated = append(translated, raw)
		case "video_read":
			if len(ids) == 0 && (req["tool_choice"] == nil || req["tool_choice"] == "auto" || req["tool_choice"] == "none" || choice["type"] == "function") {
				continue
			}
			if tool["execution"] != "client" || len(ids) == 0 {
				return NewTurnError("client video_read requires a video_id in input")
			}
			id := object{"type": "string", "enum": ids}
			number := object{"type": "number"}
			translated = append(translated,
				clientTool(metadataTool, "Read client video duration, dimensions, frame rate and audio availability.", object{"video_id": id}, []string{"video_id"}),
				clientTool(readTool, "Inspect client video frames and available audio in seconds [start,end). Choose fps for at most 12 frames per call. Use the returned media to answer.", object{"video_id": id, "start": number, "end": number, "fps": number}, []string{"video_id", "start", "end", "fps"}))
		default:
			return NewTurnError("unsupported tool in media request")
		}
	}
	if r.client {
		req["tools"] = translated
		if len(ids) > 0 {
			req["parallel_tool_calls"] = false
		}
		if choice["type"] == "video_read" || (len(tools) == 1 && needsRead && (req["tool_choice"] == nil || req["tool_choice"] == "auto")) {
			name := readTool
			if needsMetadata {
				name = metadataTool
			}
			req["tool_choice"] = object{"type": "function", "name": name}
		}
	}
	return nil
}

func clientTool(name, description string, properties object, required []string) object {
	return object{"type": "function", "name": name, "description": description, "strict": true, "parameters": object{
		"type": "object", "properties": properties, "required": required, "additionalProperties": false,
	}}
}

func (s *clientReplay) toNativeCall(item ojson.Result) (object, error) {
	badCall := NewPostUploadStatusError(http.StatusBadGateway)
	args := ojson.Parse(item.Get("arguments").String())
	id, callID := args.Get("video_id").String(), item.Get("call_id").String()
	video := s.videos[id]
	if video == nil || callID == "" || item.Get("status").String() == "incomplete" {
		return nil, badCall
	}
	call := object{"execution": "client", "video_id": id, "call_id": callID}
	if item.Get("name").String() == metadataTool {
		call["id"], call["type"] = "vmc_"+callID, "video_metadata_call"
		return call, nil
	}
	start, end, fps := args.Get("start").Float(), args.Get("end").Float(), args.Get("fps").Float()
	if video.metadata {
		end = min(end, video.duration)
	}
	if args.Get("start").Type != ojson.Number || args.Get("end").Type != ojson.Number || args.Get("fps").Type != ojson.Number ||
		!(start >= 0 && start < end && end-start <= 10800 && fps >= 0.001 && fps <= 60) {
		return nil, badCall
	}
	fps = min(fps, float64(maxFrames)/(end-start))
	call["id"], call["type"], call["status"] = "vrc_"+callID, "video_read_call", "completed"
	call["start_seconds"], call["end_seconds"] = start, end
	call["frames"] = object{"fps": fps}
	call["modalities"] = []string{"frames"}
	if video.audio {
		call["modalities"] = []string{"frames", "audio"}
	}
	return call, nil
}
