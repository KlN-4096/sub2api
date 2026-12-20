package service

import (
	"strings"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// One writer (upstream -> client). Keep the existing first-frame metric
// independent of reasoning deltas, tool arguments and visible text.
type openAIWSOutputTiming struct {
	startedAt time.Time
	deltaMs   *int
	textMs    *int
	answer    openAIFirstAnswer
}

func (t *openAIWSOutputTiming) observe(payload []byte, eventType string) {
	data := openAIWSPayloadStringView(payload)
	t.answer.observe(data, eventType, t.startedAt)
	if t.textMs != nil || !strings.HasSuffix(eventType, ".delta") || gjson.Get(data, "delta").String() == "" {
		return
	}
	if t.deltaMs == nil {
		ms := int(time.Since(t.startedAt).Milliseconds())
		t.deltaMs = &ms
	}
	if eventType == "response.output_text.delta" || eventType == "response.refusal.delta" {
		ms := int(time.Since(t.startedAt).Milliseconds())
		t.textMs = &ms
	}
}

// Diagnostic only. Never store messages, log hashes, or use these matches to
// decide routing, retries or billing. A missing parent alone proves nothing.
const (
	openAIWSInputHistoryMax = 1024
	openAIWSInputHistoryTTL = 10 * time.Minute
)

type openAIWSInputHistory struct {
	mu   sync.Mutex
	seen map[openAIWSInputFingerprint]time.Time
}

type openAIWSInputFingerprint struct {
	account, group int64
	scope, input   uint64
}

func (h *openAIWSInputHistory) classify(c *gin.Context, accountID int64, turn int, frame []byte) string {
	data := openAIWSPayloadStringView(frame)
	if gjson.Get(data, "generate").Type == gjson.False {
		return "warmup"
	}
	if strings.TrimSpace(gjson.Get(data, "previous_response_id").String()) != "" {
		return "delta"
	}
	input := gjson.Get(data, "input")
	if input.Type == gjson.Null || input.Raw == `""` || input.Raw == "[]" {
		return "no_input"
	}
	if keyID := getAPIKeyIDFromContext(c); keyID > 0 {
		if scope, _ := resolveOpenAIWSExecutionScope(c, frame, keyID); scope != "" {
			key := openAIWSInputFingerprint{
				account: accountID, group: getOpenAIGroupIDFromContext(c),
				scope: xxhash.Sum64String(scope), input: xxhash.Sum64String(input.Raw),
			}
			if h.repeated(key) {
				return "full_repeat"
			}
		}
	}
	if turn == 1 {
		return "full_initial"
	}
	return "full_unlinked"
}

func (h *openAIWSInputHistory) repeated(key openAIWSInputFingerprint) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.seen == nil {
		h.seen = make(map[openAIWSInputFingerprint]time.Time)
	}
	now := time.Now()
	previous, found := h.seen[key]
	if !found && len(h.seen) >= openAIWSInputHistoryMax {
		var oldest openAIWSInputFingerprint
		var earliest time.Time
		for k, at := range h.seen {
			if earliest.IsZero() || at.Before(earliest) {
				oldest, earliest = k, at
			}
		}
		delete(h.seen, oldest)
	}
	h.seen[key] = now
	return found && now.Sub(previous) < openAIWSInputHistoryTTL
}
