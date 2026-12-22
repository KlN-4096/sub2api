package service

import (
	"crypto/sha256"
	"encoding/json"
	"hash"
	"maps"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// Only the immediately preceding completed turn on this physical socket can
// supply previous_response_id. Never cache a prompt, tool result or media blob.
type openAISSEWSCursor struct {
	responseID string
	inputCount int
	inputHash  [sha256.Size]byte
	output     openAISSEWSOutput
	minOutputs int
}

type openAISSEWSOutput struct {
	count   int
	digest  [sha256.Size]byte
	ids     [sha256.Size]byte
	hasIDs  bool
	invalid bool
}

// Codex replays typed items, omitting server IDs, completed status and empty
// output annotations. Do not ignore call_id, phase, arguments, encrypted
// content, nonempty annotations or any user-supplied fields. If IDs are
// supplied, they must match the actual output IDs too.
func (o *openAISSEWSOutput) add(item map[string]any) {
	if o.invalid || len(item) == 0 {
		o.invalid = true
		return
	}
	// The item is a private decode of just this output, never a request map.
	switch item["type"] {
	case "message", "function_call", "custom_tool_call", "reasoning":
		if item["status"] == "completed" {
			delete(item, "status")
		}
		id, _ := item["id"].(string)
		if id != "" {
			o.hasIDs = true
			delete(item, "id")
		}
		o.ids = sha256.Sum256(append(o.ids[:], []byte(id)...))
		if item["type"] == "reasoning" {
			// HTTP compatibility fills an omitted summary and does not
			// replay empty plaintext content. Never drop the ciphertext.
			if item["summary"] == nil {
				item["summary"] = []any{}
			}
			if content, ok := item["content"].([]any); (ok && len(content) == 0) || item["content"] == nil {
				delete(item, "content")
			}
		}
		if item["type"] == "message" && item["role"] == "assistant" {
			if content, ok := item["content"].([]any); ok {
				for _, raw := range content {
					part, ok := raw.(map[string]any)
					if !ok || part["type"] != "output_text" {
						continue
					}
					for _, field := range []string{"annotations", "logprobs"} {
						if values, ok := part[field].([]any); (ok && len(values) == 0) || part[field] == nil {
							delete(part, field)
						}
					}
				}
			}
		}
	case "item_reference", "compaction", "compaction_summary", "compaction_trigger":
		o.invalid = true
		return
	}
	h := sha256.New()
	_, _ = h.Write(o.digest[:])
	if err := json.NewEncoder(h).Encode(item); err != nil {
		o.invalid = true
		return
	}
	h.Sum(o.digest[:0])
	o.count++
}

func (o *openAISSEWSOutput) addRaw(raw string) {
	var item map[string]any
	if decodeOpenAIJSONUseNumber([]byte(raw), &item) != nil {
		o.invalid = true
		return
	}
	o.add(item)
}

func (o openAISSEWSOutput) matches(other openAISSEWSOutput) bool {
	return !o.invalid && !other.invalid && o.count > 0 && o.count == other.count &&
		o.digest == other.digest && (!other.hasIDs || o.ids == other.ids)
}

type openAISSEWSFrame struct {
	data      []byte
	fullBytes int
	reason    string
	next      openAISSEWSCursor
}

type openAISSEWSInputHash struct {
	hash.Hash
	size int
}

func (h *openAISSEWSInputHash) Write(p []byte) (int, error) {
	h.size += len(p)
	return h.Hash.Write(p)
}

// Encode one item at a time. On a hit, never materialize the full history
// again just to hash it, measure it or apply the WS wire profile. Each
// encoder newline accounts for the comma after a removed item in the array.
func (f *openAISSEWSFrame) plan(items []json.RawMessage, prev *openAISSEWSCursor, escapeHTML bool) (skip, saved int, err error) {
	f.reason = "cold"
	if prev != nil && prev.responseID != "" {
		f.reason = "history_changed"
		if end := prev.inputCount + prev.output.count; end < len(items) {
			skip = end
		}
	}
	h := &openAISSEWSInputHash{Hash: sha256.New()}
	enc := json.NewEncoder(h)
	enc.SetEscapeHTML(escapeHTML)
	var replay openAISSEWSOutput
	for i, raw := range items {
		if err := enc.Encode(raw); err != nil {
			return 0, 0, err
		}
		if skip == 0 {
			continue
		}
		if i+1 == prev.inputCount {
			var prefix [sha256.Size]byte
			h.Sum(prefix[:0])
			if prefix != prev.inputHash {
				skip = 0
			}
		} else if i >= prev.inputCount && i < skip {
			replay.addRaw(openAIWSPayloadStringView(raw))
			if i+1 == skip {
				// Only a bounded resp_* identifier can enter the cursor.
				saved = h.size - len(`"previous_response_id":"",`) - len(prev.responseID)
			}
		} else if i >= skip {
			switch gjson.GetBytes(raw, "type").Str {
			case "item_reference", "compaction", "compaction_summary", "compaction_trigger":
				skip, f.reason = 0, "history_boundary"
			}
		}
	}
	f.next.inputCount = len(items)
	h.Sum(f.next.inputHash[:0])
	if skip == 0 {
		return 0, 0, nil
	}
	if !prev.output.matches(replay) {
		f.reason = "output_changed"
		return 0, 0, nil
	}
	if saved <= 0 {
		f.reason = "no_savings"
		return 0, 0, nil
	}
	f.reason = "delta"
	return skip, saved, nil
}

func makeOpenAISSEWSFrame(c *gin.Context, account *Account, payload map[string]any, state string, prev *openAISSEWSCursor) (openAISSEWSFrame, error) {
	var frame openAISSEWSFrame
	items, _ := payload["input"].([]json.RawMessage)
	deviceProfile := codexDeviceWireProfileEnabled(c, account)
	skip, saved, err := frame.plan(items, prev, !deviceProfile)
	if err != nil {
		return openAISSEWSFrame{}, err
	}
	if skip > 0 {
		payload = maps.Clone(payload)
		payload["input"] = items[skip:]
		payload["previous_response_id"] = prev.responseID
	}
	encode := json.Marshal
	if deviceProfile {
		encode = marshalOpenAIUpstreamJSON
	}
	data, err := encode(payload)
	if err != nil {
		return openAISSEWSFrame{}, err
	}
	frame.data = applyCodexWSFrameWireProfile(c, account, data, state)
	frame.fullBytes = len(frame.data) + saved
	return frame, nil
}

func (next *openAISSEWSCursor) observeOutput(event string, data []byte) {
	if next.inputCount == 0 {
		return
	}
	if index := gjson.GetBytes(data, "output_index"); index.Type == gjson.Number {
		next.minOutputs = max(next.minOutputs, int(index.Int())+1)
	}
	switch event {
	case "response.output_item.done":
		// Some Codex completions carry usage only. In that case require a
		// contiguous, explicitly indexed sequence of output_item.done events.
		index := gjson.GetBytes(data, "output_index")
		if index.Type != gjson.Number || index.Int() != int64(next.output.count) {
			next.output.invalid = true
			return
		}
		next.output.addRaw(gjson.Get(openAIWSPayloadStringView(data), "item").Raw)
	case "response.completed", "response.done":
		id := gjson.GetBytes(data, "response.id").String()
		status := gjson.GetBytes(data, "response.status").String()
		if !openAIResponseIDPattern.MatchString(id) || (status != "" && status != "completed") ||
			openAIResponsesCompletedHasError(data) {
			return
		}
		if output := gjson.Get(openAIWSPayloadStringView(data), "response.output"); output.IsArray() {
			var completed openAISSEWSOutput
			output.ForEach(func(_, item gjson.Result) bool {
				completed.addRaw(item.Raw)
				return !completed.invalid
			})
			if completed.invalid || (completed.count > 0 && next.output.count > 0 && !completed.matches(next.output)) {
				return
			}
			if completed.count > 0 {
				next.output = completed
			}
		}
		if !next.output.invalid && next.output.count > 0 && next.output.count >= next.minOutputs {
			next.responseID = strings.Clone(id)
		}
	}
}
