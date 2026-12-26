package service

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tidwall/gjson"
)

var toolResourceID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,200}$`)

// GJSON selects the first occurrence of a key; Go's struct decoder merges
// duplicate fields and accepts case variants. Require an unambiguous object
// on both sides of the gateway, including nested creation receipts.
func ValidCodexToolJSON(raw []byte) bool {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return false
	}
	node := gjson.ParseBytes(raw)
	return node.IsObject() && unambiguousToolJSON(node, 0)
}

func unambiguousToolJSON(node gjson.Result, depth int) bool {
	if depth > 24 {
		return false
	}
	if !node.IsObject() && !node.IsArray() {
		return true
	}
	seen := make(map[string]bool)
	ok := true
	node.ForEach(func(k, v gjson.Result) bool {
		if k.Type == gjson.String {
			key := strings.ToLower(k.Str)
			if seen[key] {
				ok = false
				return false
			}
			seen[key] = true
		}
		ok = unambiguousToolJSON(v, depth+1)
		return ok
	})
	return ok
}

func toolData(data toolObject) *mcp.CallToolResult {
	raw, _ := json.Marshal(data)
	return &mcp.CallToolResult{StructuredContent: data, Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}}}
}

// Only select primitive values. An upstream field changing from a string
// to a nested object must not smuggle private metadata into the result.
func toolFields(src toolObject, fields ...string) toolObject {
	dst := make(toolObject, len(fields))
	for _, key := range fields {
		switch value := src[key].(type) {
		case string, float64, bool:
			dst[key] = value
		}
	}
	return dst
}

type appReply struct {
	IsError bool       `json:"isError"`
	Data    toolObject `json:"structuredContent"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
		MIME string `json:"mimeType"`
		Data []byte `json:"data"`
	} `json:"content"`
}

// A resource ID can ONLY originate in the canonical structured receipt of a
// successful create operation. Never infer ownership from text, hyperlinks,
// an input parameter, MCP metadata, a search result, or a read response.
func (p codexToolPolicy) project(args toolObject, raw []byte, page *codexVideoPage) (*mcp.CallToolResult, *CodexToolResource) {
	var reply appReply
	if !ValidCodexToolJSON(raw) || json.Unmarshal(raw, &reply) != nil {
		return nil, nil
	}
	data := reply.Data
	if reply.IsError || data["error"] != nil || data["success"] == false || data["ok"] == false {
		return toolFailure("The upstream tool rejected this request. Do not retry automatically."), nil
	}
	for _, field := range []string{"status", "state"} {
		status, _ := data[field].(string)
		switch strings.ToLower(strings.TrimSpace(status)) {
		case "failed", "error", "failure", "denied", "cancelled", "canceled", "rejected", "blocked", "expired":
			return toolFailure("The upstream tool rejected this request. Do not retry automatically."), nil
		}
	}
	var out toolObject
	var created *CodexToolResource
	record := func(id string) *CodexToolResource {
		return &CodexToolResource{Kind: p.kind, ID: id}
	}
	switch p.upstream {
	case "chatgpt_space.create_space", "chatgpt_space.get_space":
		id, _ := data["id"].(string)
		if !toolResourceID.MatchString(id) {
			return nil, nil
		}
		if p.upstream == "chatgpt_space.create_space" {
			created = record(id)
		} else if args["space_id"] != id {
			return nil, nil
		}
		out = toolFields(data, "name", "created_at", "updated_at")
		out["space_id"] = id
	case "chatgpt_space.create_page", "chatgpt_space.read_page":
		meta, _ := data["metadata"].(toolObject)
		id, _ := meta["page_id"].(string)
		body, _ := data["content"].(toolObject)
		if !toolResourceID.MatchString(id) || (body != nil && body["page_id"] != id) {
			return nil, nil
		}
		if p.upstream == "chatgpt_space.create_page" {
			if space := meta["drive_space_id"]; space != nil && space != args["space_id"] {
				return nil, nil
			}
			created = record(id)
		} else if args["page_id"] != id || body == nil {
			return nil, nil
		}
		out = toolFields(body, "title", "through_sequence", "markdown")
		out["page_id"] = id
		if blocks, ok := body["blocks"].([]any); ok {
			clean := make([]toolObject, 0, len(blocks))
			for _, b := range blocks {
				block, ok := b.(toolObject)
				if !ok {
					return nil, nil
				}
				clean = append(clean, toolFields(block, "id", "hash", "kind", "markdown"))
			}
			out["blocks"] = clean
		}
	case "chatgpt_space.patch_page":
		ops, ok := data["operation_results"].([]any)
		if !ok || len(ops) == 0 {
			return nil, nil
		}
		for _, op := range ops {
			result, ok := op.(toolObject)
			if !ok || result["status"] == "rejected" || result["error_code"] != nil || result["ignored_reason"] != nil {
				return toolFailure("Edit not fully applied. Read the Page again before editing."), nil
			}
		}
		out = toolFields(data, "new_sequence", "through_sequence")
		out["page_id"] = args["page_id"]
	case "sites.check_slug_availability":
		if _, ok := data["available"].(bool); !ok || data["slug"] != args["slug"] {
			return nil, nil
		}
		out = toolFields(data, "slug", "available")
	case "sites.create_site", "sites.get_site", "sites.update_site_metadata":
		id, _ := data["id"].(string)
		if !toolResourceID.MatchString(id) {
			return nil, nil
		}
		if p.upstream == "sites.create_site" {
			if data["slug"] != args["slug"] {
				return nil, nil
			}
			created = record(id)
		} else if args["project_id"] != id {
			return nil, nil
		}
		// Site replies can contain repository credentials, signed URLs,
		// environment settings, permission lists and authentication tokens.
		out = toolFields(data, "title", "description", "slug", "status", "created_at", "updated_at")
		out["project_id"] = id
	case "sound.create_voice", "sound.get_voice":
		id, _ := data["voice_id"].(string)
		if !toolResourceID.MatchString(id) {
			return nil, nil
		}
		if p.upstream == "sound.create_voice" {
			created = record(id)
		} else if args["voice_id"] != id {
			return nil, nil
		}
		out = toolFields(data, "voice_id", "description")
	case "sound.generate_audio", "sound.extend_audio", "sound.get_audio_result":
		id, _ := data["task_id"].(string)
		if p.upstream == "sound.get_audio_result" {
			if data["task_id"] != nil && args["task_id"] != id {
				return nil, nil
			}
		} else if data["task_id"] != nil {
			if !toolResourceID.MatchString(id) {
				return nil, nil
			}
			created = record(id)
		}
		media := reply.media(false, true, nil)
		if id == "" && len(media) == 0 {
			return nil, nil
		}
		result := toolData(toolFields(data, "task_id", "status", "seconds", "retry_after_seconds"))
		result.Content = append(result.Content, media...)
		return result, created
	case "video_understanding.video_view":
		modes, _ := args["modalities"].([]any)
		return reply.videoResult(slices.Contains(modes, any("frames")), slices.Contains(modes, any("audio")), page), nil
	default:
		return nil, nil
	}
	return toolData(out), created
}

func (r *appReply) media(images, audio bool, page *codexVideoPage) []mcp.Content {
	var content []mcp.Content
	for i, block := range r.Content {
		if len(block.Data) == 0 {
			continue
		}
		var label string
		if i > 0 && r.Content[i-1].Type == "text" {
			label = strings.TrimSpace(r.Content[i-1].Text)
		}
		switch block.Type {
		case "image":
			if images && (block.MIME == "image/png" || block.MIME == "image/jpeg" || block.MIME == "image/webp") {
				page.frameLabel(label)
				content = append(content, &mcp.ImageContent{MIMEType: block.MIME, Data: block.Data})
			}
		case "audio":
			if audio && (block.MIME == "audio/wav" || block.MIME == "audio/mp4" || block.MIME == "audio/mpeg") {
				if page != nil && page.duplicateAudio(label, block.MIME, block.Data) {
					continue
				}
				content = append(content, &mcp.AudioContent{MIMEType: block.MIME, Data: block.Data})
			}
		}
	}
	return content
}

func (r *appReply) videoResult(images, audio bool, page *codexVideoPage) *mcp.CallToolResult {
	if page == nil {
		return nil
	}
	// Only the structured result and the leading metadata block are control
	// data. Never interpret captions, transcripts or later text as a cursor.
	metadata := []toolObject{r.Data}
	if len(r.Content) > 0 && r.Content[0].Type == "text" {
		header := strings.TrimSpace(r.Content[0].Text)
		if strings.HasPrefix(header, "{") {
			var fields toolObject
			if !ValidCodexToolJSON([]byte(header)) || json.Unmarshal([]byte(header), &fields) != nil {
				return nil
			}
			metadata = append(metadata, fields)
		}
	}
	out := toolObject{}
	var next string
	for _, m := range metadata {
		for _, k := range []string{"width", "height", "duration_seconds", "source_fps", "fps", "start", "end", "start_seconds", "end_seconds"} {
			if x, ok := m[k].(float64); ok {
				out[k] = x
			}
		}
		if x, ok := m["has_audio"].(bool); ok {
			out["has_audio"] = x
		}
		if window, ok := m["window_seconds"].([]any); ok && len(window) == 2 {
			a, aOK := window[0].(float64)
			b, bOK := window[1].(float64)
			if aOK && bOK && a >= 0 && b >= a {
				out["window_seconds"] = []float64{a, b}
			}
		}
		if m["next_cursor"] != nil {
			cursor, ok := m["next_cursor"].(string)
			if !ok || (next != "" && next != cursor) {
				return nil
			}
			next = cursor
		}
	}
	media := r.media(images, audio, page)
	if len(media) == 0 && len(out) == 0 && next == "" && page.omitted == 0 {
		return nil
	}
	if next != "" {
		if page.save == nil || next == page.state.Cursor {
			return nil
		}
		page.state.Cursor = next
		token := page.save(page.state)
		if token == "" {
			return toolFailure("Cannot safely continue this video. Select a shorter interval.")
		}
		out["next_cursor"], out["more"] = token, true
	}
	status := "not_requested"
	if audio {
		switch {
		case len(page.ranges) != 0:
			status = "present"
		case page.omitted > 0:
			status = "already_sent"
		case out["has_audio"] == false:
			status = "no_audio_stream"
		case next != "":
			status = "pending"
		default:
			status = "unavailable"
		}
	}
	if page.hasFrameTime {
		out["frame_timestamps_seconds"] = page.stamps
	}
	if page.hasAudioTime {
		out["audio_ranges_seconds"] = page.ranges
	}
	if page.omitted > 0 {
		out["omitted_duplicate_audio"] = page.omitted
	}
	out["frame_count"], out["audio_status"] = len(page.stamps), status
	result := toolData(out)
	result.Content = append(result.Content, media...)
	return result
}
