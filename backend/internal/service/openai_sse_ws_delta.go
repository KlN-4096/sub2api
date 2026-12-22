package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"hash"
	"maps"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const codexTurnUUIDLength = 36

// Only the immediately preceding completed turn on this physical socket can
// supply previous_response_id. Never cache a prompt, tool result or media blob.
type openAISSEWSCursor struct {
	responseID  string
	inputCount  int
	inputHash   [sha256.Size]byte
	clientCount int
	clientHash  [sha256.Size]byte
	turnHash    [sha256.Size]byte
	output      openAISSEWSOutput
	minOutputs  int
}

type openAISSEWSOutput struct {
	count     int
	digest    [sha256.Size]byte
	ids       [sha256.Size]byte
	replayIDs [sha256.Size]byte
	hasIDs    bool
	invalid   bool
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
	// Responses accepts an easy-input assistant message as a string. Compare
	// it to one output_text part, never join multiple parts or a refusal.
	if item["role"] == "assistant" {
		if _, present := item["type"]; !present {
			item["type"] = "message"
		}
		if text, ok := item["content"].(string); ok && item["type"] == "message" {
			item["content"] = []any{map[string]any{"type": "output_text", "text": text}}
		}
	}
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
		// store=false clients can omit encrypted reasoning IDs while
		// preserving the IDs of messages and tool calls. Compare against
		// that exact sequence too, never discard a supplied ID.
		cipher, _ := item["encrypted_content"].(string)
		if item["type"] == "reasoning" && strings.HasPrefix(id, "rs_") && len(id) > len("rs_") && cipher != "" {
			id = ""
		}
		o.replayIDs = sha256.Sum256(append(o.replayIDs[:], []byte(id)...))
		if item["type"] == "function_call" {
			// Clients such as pi parse and reserialize arguments. Only remove
			// insignificant JSON whitespace; keep strings, numbers, order and
			// duplicate keys intact. This never changes the actual tool input.
			if args, ok := item["arguments"].(string); ok && strings.ContainsAny(args, " \n\r\t") {
				var compact bytes.Buffer
				if json.Compact(&compact, []byte(args)) == nil {
					item["arguments"] = compact.String()
				}
			}
		}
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
			if item["phase"] == nil {
				delete(item, "phase")
			}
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

func decodeOpenAISSEWSOutput(raw string) map[string]any {
	var item map[string]any
	if hasDuplicateJSONObjectKeys(gjson.Parse(raw)) || decodeOpenAIJSONUseNumber([]byte(raw), &item) != nil {
		return nil
	}
	return item
}

// Only the upstream may decorate output items with these fields. A client
// replay normally omits both. Match both turn IDs to the actual outbound
// request, and leave any unknown fields in the digest. Never edit the wire.
func codexOutputTurnMetadata(item map[string]any, raw string, turnHash [sha256.Size]byte) bool {
	meta, _ := item["metadata"].(map[string]any)
	internal, _ := item["internal_chat_message_metadata_passthrough"].(map[string]any)
	turn, _ := meta["turn_id"].(string)
	if len(meta) != 1 || len(turn) != codexTurnUUIDLength || internal["turn_id"] != turn || sha256.Sum256([]byte(turn)) != turnHash {
		return false
	}
	switch item["type"] {
	case "reasoning":
		if len(internal) != 1 {
			return false
		}
	case "message":
		tokens, ok := internal["content_token_count"].(json.Number)
		if item["role"] != "assistant" || len(internal) != 3 || !ok {
			return false
		}
		if n, err := tokens.Int64(); err != nil || n < 0 {
			return false
		}
	case "function_call", "custom_tool_call":
		if len(internal) != 2 {
			return false
		}
	default:
		return false
	}
	if _, ok := internal["create_time"].(json.Number); item["type"] != "reasoning" && !ok {
		return false
	}
	return !hasDuplicateJSONObjectKeys(gjson.Get(raw, "metadata")) &&
		!hasDuplicateJSONObjectKeys(gjson.Get(raw, "internal_chat_message_metadata_passthrough"))
}

func (o *openAISSEWSOutput) addRaw(raw string, turnHash [sha256.Size]byte) {
	item := decodeOpenAISSEWSOutput(raw)
	if codexOutputTurnMetadata(item, raw, turnHash) {
		delete(item, "metadata")
		delete(item, "internal_chat_message_metadata_passthrough")
	}
	o.add(item)
}

func (o *openAISSEWSOutput) matchesContent(other *openAISSEWSOutput) bool {
	return !o.invalid && !other.invalid && o.count > 0 && o.count == other.count &&
		o.digest == other.digest
}

type openAISSEWSCall struct {
	nativeID string
	result   string
}

// Compare the finalized HTTP history, but verify IDs against the original
// request too. Under store=false the OAuth adapter removes reasoning IDs and
// can rewrite call_X to fc_X/ctc_X. A socket, unlike stateless HTTP, still
// expects the exact ID it issued. Never infer that ID by reversing a prefix.
func (o openAISSEWSOutput) continuation(items []json.RawMessage, client []gjson.Result) ([]json.RawMessage, int, string) {
	if len(client) != len(items) {
		return nil, 0, "output_alignment"
	}
	var replay openAISSEWSOutput
	var calls map[string]openAISSEWSCall
	for i, raw := range items[:o.count] {
		item := decodeOpenAISSEWSOutput(openAIWSPayloadStringView(raw))
		typ, _ := item["type"].(string)
		src := client[i]
		if item == nil || src.Get("type").Str != typ || hasDuplicateJSONObjectKeys(src) {
			return nil, 0, "output_alignment"
		}
		if id := src.Get("id"); id.Exists() {
			if id.Type != gjson.String || id.Str == "" || (item["id"] != nil && item["id"] != id.Str) {
				return nil, 0, "output_id_changed"
			}
			item["id"] = id.Str
		}
		if typ == "function_call" || typ == "custom_tool_call" {
			id, _ := item["call_id"].(string)
			native := src.Get("call_id").Str
			if id == "" || native == "" || calls[id].nativeID != "" {
				return nil, 0, "output_call_id_changed"
			}
			if native != id && (!strings.HasPrefix(native, "call_") || len(native) > codexCallIDMaxLength || normalizeCodexCallIDForItemType(typ, native) != id) {
				return nil, 0, "output_call_id_changed"
			}
			item["call_id"] = native
			if calls == nil {
				calls = make(map[string]openAISSEWSCall)
			}
			calls[id] = openAISSEWSCall{nativeID: native, result: typ + "_output"}
		}
		replay.add(item)
	}
	if replay.hasIDs && o.ids != replay.ids && o.replayIDs != replay.ids {
		return nil, 0, "output_id_changed"
	}
	if !o.matchesContent(&replay) {
		return nil, 0, "output_changed"
	}
	return openAISSEWSToolResults(items[o.count:], client[o.count:], calls)
}

func openAISSEWSToolResults(suffix []json.RawMessage, client []gjson.Result, calls map[string]openAISSEWSCall) ([]json.RawMessage, int, string) {
	if len(calls) == 0 {
		return suffix, 0, "delta"
	}
	// Modify only matching results in this delta, never the full request
	// (needed for a pre-write HTTP fallback or a rejected cursor).
	extra := 0
	var patchedSuffix []json.RawMessage
	for i, raw := range suffix {
		item := parseRawJSONView(raw)
		typ := item.Get("type").Str
		if typ != "function_call_output" && typ != "custom_tool_call_output" {
			continue
		}
		id := item.Get("call_id").Str
		call, paired := calls[id]
		if !paired && isStandaloneNamedFunctionCallOutput(typ, id, item.Get("name").Str) {
			continue
		}
		src := client[i]
		if !paired || call.result != typ || src.Get("type").Str != typ || src.Get("call_id").Str != call.nativeID ||
			hasDuplicateJSONObjectKeys(src) || hasDuplicateJSONObjectKeys(item) {
			return nil, 0, "tool_result_changed"
		}
		delete(calls, id)
		if call.nativeID != id {
			patched, err := sjson.SetBytes(raw, "call_id", call.nativeID)
			if err != nil {
				return nil, 0, "tool_result_changed"
			}
			if patchedSuffix == nil {
				patchedSuffix = slices.Clone(suffix)
			}
			patchedSuffix[i] = patched
			extra += len(patched) - len(raw)
		}
	}
	if len(calls) != 0 {
		return nil, 0, "tool_result_missing"
	}
	if patchedSuffix != nil {
		return patchedSuffix, extra, "delta"
	}
	return suffix, extra, "delta"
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

// The stateless HTTP conversion is not injective (e.g. call_X and fc_X).
// Check both histories before continuing. Stream the original items into a
// second digest; only the new tail is needed for restoring verified IDs.
func (next *openAISSEWSCursor) clientTail(input []byte, prev *openAISSEWSCursor) []gjson.Result {
	h := sha256.New()
	var tail []gjson.Result
	parseRawJSONView(input).ForEach(func(_, item gjson.Result) bool {
		if prev != nil && next.clientCount == prev.clientCount {
			var prefix [sha256.Size]byte
			h.Sum(prefix[:0])
			if prefix != prev.clientHash {
				prev = nil
			}
		}
		if prev != nil && next.clientCount >= prev.clientCount {
			tail = append(tail, item)
		}
		_, _ = h.Write(openAIWSRawMessageFromResult(input, item))
		_, _ = h.Write([]byte{0})
		next.clientCount++
		return true
	})
	h.Sum(next.clientHash[:0])
	return tail
}

// Encode one item at a time. On a hit, never materialize the full history
// again just to hash it, measure it or apply the WS wire profile. Each
// encoder newline accounts for the comma after a removed item in the array.
func (f *openAISSEWSFrame) plan(items []json.RawMessage, original []byte, prev *openAISSEWSCursor, escapeHTML bool) (suffix []json.RawMessage, saved int, err error) {
	skip := 0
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
	for i, raw := range items {
		if err := enc.Encode(raw); err != nil {
			return nil, 0, err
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
		} else if i+1 == skip {
			// Only a bounded resp_* identifier can enter the cursor.
			saved = h.size - len(`"previous_response_id":"",`) - len(prev.responseID)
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
		f.next.clientTail(original, nil)
		return nil, 0, nil
	}
	tail := f.next.clientTail(original, prev)
	if len(tail) == 0 {
		f.reason = "client_history_changed"
		return nil, 0, nil
	}
	var extra int
	suffix, extra, f.reason = prev.output.continuation(items[prev.inputCount:], tail)
	if suffix == nil {
		return nil, 0, nil
	}
	saved -= extra
	if saved <= 0 {
		f.reason = "no_savings"
		return nil, 0, nil
	}
	return suffix, saved, nil
}

func makeOpenAISSEWSFrame(c *gin.Context, account *Account, payload map[string]any, original []byte, state string, prev *openAISSEWSCursor) (openAISSEWSFrame, error) {
	var frame openAISSEWSFrame
	items, _ := payload["input"].([]json.RawMessage)
	deviceProfile := codexDeviceWireProfileEnabled(c, account)
	suffix, saved, err := frame.plan(items, original, prev, !deviceProfile)
	if err != nil {
		return openAISSEWSFrame{}, err
	}
	if suffix != nil {
		payload = maps.Clone(payload)
		payload["input"] = suffix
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
	// The wire profile may add timing fields but never changes this turn ID.
	if account.IsOpenAIOAuthLike() {
		meta, _ := payload["client_metadata"].(map[string]any)
		if turn, _ := meta["turn_id"].(string); len(turn) == codexTurnUUIDLength && uuid.Validate(turn) == nil {
			frame.next.turnHash = sha256.Sum256([]byte(turn))
		}
	}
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
		next.output.addRaw(gjson.Get(openAIWSPayloadStringView(data), "item").Raw, next.turnHash)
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
				completed.addRaw(item.Raw, next.turnHash)
				return !completed.invalid
			})
			if completed.invalid {
				return
			}
			if completed.count > 0 {
				// The optional reasoning-ID projection is for client replay
				// only, not for resolving contradictory upstream sequences.
				if next.output.count > 0 && (!completed.matchesContent(&next.output) ||
					(next.output.hasIDs && completed.ids != next.output.ids)) {
					return
				}
				next.output = completed
			}
		}
		if !next.output.invalid && next.output.count > 0 && next.output.count >= next.minOutputs {
			next.responseID = strings.Clone(id)
		}
	}
}
