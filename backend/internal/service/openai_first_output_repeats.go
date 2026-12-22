package service

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const firstOutputRepeatWindow = 10 * time.Minute

// Local observability only. The bounded session cache retains digests, never
// request bodies, credentials, client session IDs or a new billing identity.
type openAIFirstOutputTimeouts struct {
	mu   sync.Mutex // serialize the read/advance pair
	runs sessionMemoryCache
}

type firstOutputRun struct {
	content [sha256.Size]byte
	last    time.Time
	count   int
}

func (r firstOutputRun) sessionExpiresAt() time.Time           { return r.last.Add(firstOutputRepeatWindow) }
func (r firstOutputRun) sessionCost() int                      { return sha256.Size + 32 }
func (r firstOutputRun) cloneSessionValue() sessionMemoryValue { return r }

func (t *openAIFirstOutputTimeouts) observe(c *gin.Context, accountID int64, body []byte, started time.Time, err error) {
	var failure *UpstreamFailoverError
	var event *OpsUpstreamErrorEvent
	if errors.As(err, &failure) && failure.StatusCode == http.StatusGatewayTimeout &&
		gjson.GetBytes(failure.ResponseBody, "error.type").Str == "first_output_timeout" {
		raw, _ := c.Get(OpsUpstreamErrorsKey)
		events, _ := raw.([]*OpsUpstreamErrorEvent)
		if n := len(events); n > 0 {
			if last := events[n-1]; last != nil && last.AccountID == accountID && last.Kind == "first_output_timeout" {
				event = last
			}
		}
	}
	if event == nil && t.runs.ItemCount() == 0 {
		return
	}
	key := getAPIKeyFromContext(c)
	if key == nil || key.ID <= 0 || accountID <= 0 {
		return
	}
	root := parseRawJSONView(body)
	// On success only the metadata is needed to clear a streak. Don't
	// deserialize or hash a possibly multi-MiB successful request.
	meta := root.Get("client_metadata")
	var envelope []byte
	if meta.IsObject() {
		envelope = []byte(`{"client_metadata":` + meta.Raw + `}`)
	}
	identity := openAIResponsesSessionIdentity(c, accountID, key, envelope)
	if identity == nil {
		return
	}
	encoded, _ := json.Marshal(identity)
	scope := sha256.Sum256(encoded)
	if event == nil || !root.IsObject() || hasDuplicateJSONObjectKeys(root) || hasDuplicateJSONObjectKeys(meta) {
		t.clear(string(scope[:]))
		return
	}
	// Volatile turn/request IDs and timestamps are carried in client_metadata.
	// Include all model fields, tools, media and history, not just the last text.
	fields := make(map[string][sha256.Size]byte)
	root.ForEach(func(k, value gjson.Result) bool {
		if k.Str != "client_metadata" {
			fields[k.Str] = sha256.Sum256(openAIWSRawMessageFromResult(body, value))
		}
		return true
	})
	data, _ := json.Marshal([]any{isOpenAIResponsesLiteHeader(c.GetHeader(responsesLiteHeader)), fields})
	count := t.advance(string(scope[:]), sha256.Sum256(data), started)
	if count > 1 {
		event.Detail += fmt.Sprintf(" consecutive_timeouts=%d", count)
		logger.LegacyPrintf("service.openai_gateway", "OpenAI repeated first output timeout: account=%d consecutive_timeouts=%d", accountID, count)
	}
}

func (t *openAIFirstOutputTimeouts) clear(scope string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runs.Delete(scope)
}

func (t *openAIFirstOutputTimeouts) advance(scope string, content [sha256.Size]byte, started time.Time) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	current := firstOutputRun{content: content, last: time.Now(), count: 1}
	if value, ok := t.runs.Load(scope); ok {
		if prior, ok := value.(firstOutputRun); ok && prior.content == content && !started.Before(prior.last) {
			current.count += prior.count
		}
	}
	t.runs.Store(scope, current)
	return current.count
}
