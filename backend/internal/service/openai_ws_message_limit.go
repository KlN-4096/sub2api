package service

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// openAIWSMaxMessageBytesHeader is the WebSocket handshake response header the
// ChatGPT Codex backend uses to announce the largest message it accepts. The
// official Codex client reads the same header to decide when a request is too
// large for WebSocket.
const openAIWSMaxMessageBytesHeader = "x-codex-websocket-max-message-bytes"

const (
	// openAIWSUpstreamMessageLimitTTL bounds how long an announced limit is
	// trusted without a fresh handshake from the same account.
	openAIWSUpstreamMessageLimitTTL = 24 * time.Hour
	// openAIWSUpstreamMessageLimitMargin leaves room for fields the gateway adds
	// to a client message before forwarding it upstream.
	openAIWSUpstreamMessageLimitMargin int64 = 1024 * 1024
	// openAIWSUpstreamMessageLimitMax rejects implausible header values.
	openAIWSUpstreamMessageLimitMax int64 = 1 << 30
)

// HTTP bridge threshold sources, reported in bridge logs.
const (
	openAIWSBridgeThresholdSourceDefault  = "default"
	openAIWSBridgeThresholdSourceConfig   = "config"
	openAIWSBridgeThresholdSourceUpstream = "upstream"
)

type openAIWSUpstreamMessageLimit struct {
	bytes      int64
	observedAt time.Time
}

// openAIWSUpstreamMessageLimitRegistry remembers the message limit announced
// by the most recent upstream handshake of each account for pre-dial routing.
// Codex passthrough also checks its own handshake before writing a create.
type openAIWSUpstreamMessageLimitRegistry struct {
	mu     sync.RWMutex
	limits map[int64]openAIWSUpstreamMessageLimit
}

var openAIWSUpstreamMessageLimits = &openAIWSUpstreamMessageLimitRegistry{
	limits: make(map[int64]openAIWSUpstreamMessageLimit),
}

// Internal routing signal, only valid before the first upstream write.
var errOpenAIWSBridgeBeforeWrite = errors.New("first request exceeds live websocket limit")

// parseOpenAIWSMaxMessageBytes returns the limit announced in handshake
// response headers, or false when the header is missing or invalid.
func parseOpenAIWSMaxMessageBytes(headers http.Header) (int64, bool) {
	if headers == nil {
		return 0, false
	}
	raw := strings.TrimSpace(headers.Get(openAIWSMaxMessageBytesHeader))
	if raw == "" {
		return 0, false
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 || value > openAIWSUpstreamMessageLimitMax {
		return 0, false
	}
	return value, true
}

// record stores the limit announced by a successful handshake. A handshake
// without a valid limit clears the stored value so the account falls back to
// the configured threshold.
func (r *openAIWSUpstreamMessageLimitRegistry) record(accountID int64, headers http.Header, now time.Time) {
	if r == nil || accountID <= 0 {
		return
	}
	limit, ok := parseOpenAIWSMaxMessageBytes(headers)
	r.mu.Lock()
	defer r.mu.Unlock()
	if !ok {
		delete(r.limits, accountID)
		return
	}
	r.limits[accountID] = openAIWSUpstreamMessageLimit{bytes: limit, observedAt: now}
}

func (r *openAIWSUpstreamMessageLimitRegistry) lookup(accountID int64, now time.Time) (int64, bool) {
	if r == nil || accountID <= 0 {
		return 0, false
	}
	r.mu.RLock()
	entry, ok := r.limits[accountID]
	r.mu.RUnlock()
	if !ok || now.Sub(entry.observedAt) > openAIWSUpstreamMessageLimitTTL {
		return 0, false
	}
	return entry.bytes, true
}

func recordOpenAIWSUpstreamMessageLimit(accountID int64, headers http.Header) {
	openAIWSUpstreamMessageLimits.record(accountID, headers, time.Now())
}

// openAIWSHTTPBridgeThreshold returns the first-message size from which an
// account's WebSocket session is bridged to HTTP, and where the value came
// from. A limit announced by the upstream handshake raises the threshold to
// just below that limit; an explicit http_bridge_threshold_bytes setting caps
// it. Without either, the historical default applies.
func (s *OpenAIGatewayService) openAIWSHTTPBridgeThreshold(account *Account) (int64, string) {
	configured := int64(0)
	if s != nil && s.cfg != nil {
		configured = s.cfg.Gateway.OpenAIWS.HTTPBridgeThresholdBytes
	}

	var limit int64
	if account != nil {
		limit, _ = openAIWSUpstreamMessageLimits.lookup(account.ID, time.Now())
	}
	return openAIWSBridgeThreshold(configured, limit)
}

func openAIWSBridgeThreshold(configured, limit int64) (int64, string) {
	upstream := limit
	if limit > openAIWSUpstreamMessageLimitMargin {
		upstream -= openAIWSUpstreamMessageLimitMargin
	}
	switch {
	case upstream > 0 && (configured <= 0 || upstream < configured):
		return upstream, openAIWSBridgeThresholdSourceUpstream
	case configured > 0:
		return configured, openAIWSBridgeThresholdSourceConfig
	default:
		return openAIWSHTTPBridgeThresholdBytesDefault, openAIWSBridgeThresholdSourceDefault
	}
}

func (s *OpenAIGatewayService) bridgeAfterCodexWSHandshake(account *Account, headers http.Header, payload []byte) bool {
	if !account.IsOpenAIOAuthLike() || !s.openAIWSHTTPBridgeEnabled() {
		return false
	}
	// Use this socket's header, not another concurrent dial's cached value.
	limit, _ := parseOpenAIWSMaxMessageBytes(headers)
	threshold, source := openAIWSBridgeThreshold(s.cfg.Gateway.OpenAIWS.HTTPBridgeThresholdBytes, limit)
	if int64(len(payload)) < threshold || !openAIWSUnchainedCreate(payload) {
		return false
	}
	logOpenAIWSModeInfo("ingress_ws_bridge_before_write account_id=%d payload_bytes=%d threshold_bytes=%d threshold_source=%s",
		account.ID, len(payload), threshold, source)
	return true
}

// SetOpenAIWSClientMaxMessageBytesHeader announces the gateway's client read
// limit in the WebSocket handshake response, so Codex clients stop before
// uploading a message the gateway would reject. It must be called before the
// connection is accepted.
func SetOpenAIWSClientMaxMessageBytesHeader(headers http.Header, readLimit int64) {
	if headers == nil || readLimit <= 0 {
		return
	}
	headers.Set(openAIWSMaxMessageBytesHeader, strconv.FormatInt(readLimit, 10))
}
