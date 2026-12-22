package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

type openAISSEWSBridge struct {
	identity       [sha256.Size]byte
	promptCacheKey string
	isCodexCLI     bool
	responsesLite  bool
	clientInput    []byte // request-local view; never stored in the pool
}

func (s *OpenAIGatewayService) newOpenAISSEWSBridge(c *gin.Context, account *Account, body []byte, stream bool) *openAISSEWSBridge {
	if !stream || !account.isOpenAISSEWSBridgeEnabled() || s.cfg == nil || !s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled ||
		s.getOpenAIWSProtocolResolver().Resolve(account).Transport != OpenAIUpstreamTransportResponsesWebsocketV2 ||
		GetOpenAIClientTransport(c) != OpenAIClientTransportHTTP || !isCodexResponsesOptionsPath(c) ||
		c.Request.Method != http.MethodPost || isExplicitOpenAICompactContext(c) ||
		account.UsesGatewayPool() || account.qualityGuardEnabled() || account.UsesOpenAIRawRelay() ||
		account.IsMultiProtocolAPIKey() || account.UsesNativeCNResponses() || account.IsOpenAIAgentIdentity() ||
		s.IsOpenAIOAuthRoutedToPlugin(account) || s.isOpenAIWSFallbackCooling(account.ID) {
		return nil
	}
	key := getAPIKeyFromContext(c)
	lite := isOpenAIResponsesLiteHeader(c.GetHeader(responsesLiteHeader))
	if key == nil || key.ID <= 0 || account.ID <= 0 || (lite && !account.IsOpenAIOAuthLike()) {
		return nil
	}
	// Inspect the original client envelope, not the normalized OAuth request
	// (which can force stream=true or remove previous_response_id).
	root := parseRawJSONView(body)
	input := root.Get("input")
	if !input.IsArray() || input.Index <= 0 || hasDuplicateJSONObjectKeys(root) || HasCompactionTriggerInInput(body) {
		return nil
	}
	// Several identity helpers also check metadata located after input.
	// Do not scan a multi-MiB image history once for each missing header.
	envelope := replaceOpenAIRawInput(body, input, nil)
	raw := parseRawJSONView(envelope)
	meta := raw.Get("client_metadata")
	if raw.Get("stream").Type != gjson.True ||
		raw.Get("previous_response_id").Exists() || raw.Get("conversation").Exists() ||
		raw.Get("prompt").Exists() || raw.Get("background").Bool() ||
		raw.Get("generate").Type == gjson.False || raw.Get("type").Exists() ||
		(meta.Exists() && (!meta.IsObject() || hasDuplicateJSONObjectKeys(meta) || meta.Get(responsesLiteWSMetadataKey).Exists())) {
		return nil
	}
	metadata := openAIWSExecutionTurnMetadata(c, envelope)
	if metadata.RequestKind == openAIWSRequestKindCompaction || metadata.RequestKind == openAIWSRequestKindPrewarm {
		return nil
	}
	identity := openAIResponsesSessionIdentity(c, account.ID, key, envelope)
	if identity == nil {
		return nil
	}
	cacheKey := raw.Get("prompt_cache_key").Str
	encoded, _ := json.Marshal(append(identity, cacheKey, raw.Get("model").Str, lite))
	return &openAISSEWSBridge{
		identity: sha256.Sum256(encoded), promptCacheKey: cacheKey,
		isCodexCLI:    openai.IsCodexOfficialClientByHeaders(c.GetHeader("User-Agent"), c.GetHeader("originator")) || s.cfg.Gateway.ForceCodexCLI,
		responsesLite: lite, clientInput: openAIWSRawMessageFromResult(body, input),
	}
}

// Both the bridge and timeout telemetry require explicit session identity,
// not a prompt_cache_key which may be shared by unrelated conversations.
func openAIResponsesSessionIdentity(c *gin.Context, accountID int64, key *APIKey, envelope []byte) []any {
	raw := parseRawJSONView(envelope)
	thread := resolveOpenAIWSClientThreadID(c, envelope)
	bodySession := strings.TrimSpace(raw.Get("client_metadata.session_id").Str)
	if thread == "" && bodySession == "" && explicitOpenAIHeaderSessionID(c) == "" {
		return nil
	}
	metadata := openAIWSExecutionTurnMetadata(c, envelope)
	identity := []any{
		accountID, getOpenAIGroupIDFromContext(c), key.ID, key.UserID, thread, metadata.ThreadID,
		bodySession, raw.Get("client_metadata.thread_id").Str,
		resolveOpenAIWSExecutionLane(c, envelope), openAIWSExecutionSubagent(c, envelope),
		c.GetHeader(openAIWSWindowIDHeader), openAIWSPayloadCodexWindowID(envelope),
	}
	// Some desktop versions send the window only inside turn metadata.
	// Turn IDs change every request; window changes must break the chain.
	for _, source := range []string{c.GetHeader(openAIWSTurnMetadataHeader), raw.Get("client_metadata." + openAIWSTurnMetadataHeader).Str} {
		meta := gjson.Parse(source)
		identity = append(identity, meta.Get("session_id").Str, meta.Get("thread_id").Str,
			meta.Get("window_id").Str, meta.Get("context_window_id").Str, meta.Get("window_number").String())
	}
	for _, name := range explicitOpenAIHeaderSessionNames {
		identity = append(identity, strings.TrimSpace(c.GetHeader(name)))
	}
	return identity
}

// Include all model-affecting options in pool compatibility, not just model.
// In particular, hosted tool availability can be fixed on the first create.
func (b *openAISSEWSBridge) scope(payload map[string]any, headers http.Header) (string, error) {
	options := maps.Clone(payload)
	delete(options, "input")
	delete(options, "client_metadata")
	delete(options, "stream_options")
	h := sha256.New()
	_, _ = h.Write(b.identity[:])
	// A rotated upstream API key must not inherit a connection authenticated
	// with the old key. Only the combined digest survives this call.
	credential := sha256.Sum256([]byte(headers.Get("Authorization")))
	_, _ = h.Write(credential[:])
	enc := json.NewEncoder(h)
	if err := enc.Encode(options); err != nil {
		return "", err
	}
	items, _ := payload["input"].([]json.RawMessage)
	for _, item := range items {
		if gjson.GetBytes(item, "type").Str == openAIAdditionalToolsItemType {
			if err := enc.Encode(item); err != nil {
				return "", err
			}
		}
	}
	return "sse:" + hex.EncodeToString(h.Sum(nil)), nil
}

// Keep large input items as immutable views into the already finalized HTTP
// body. Decode only the envelope, even on the raw passthrough path.
func openAISSEWSRequest(body []byte) (map[string]any, error) {
	root := parseRawJSONView(body)
	input := root.Get("input")
	if !input.IsArray() || input.Index <= 0 || hasDuplicateJSONObjectKeys(root) {
		return nil, nil
	}
	items, _, err := openAIWSExtractNormalizedInputSequence(body)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	req, err := getOpenAIRequestBodyMap(nil, replaceOpenAIRawInput(body, input, nil))
	if err != nil {
		return nil, err
	}
	if req["previous_response_id"] != nil || req["conversation"] != nil || req["prompt"] != nil ||
		req["background"] == true || req["generate"] == false || req["stream"] != true {
		return nil, nil
	}
	req["input"] = items
	return req, nil
}

// (nil, nil) is the only signal to use the original HTTP pipeline. It is
// allowed before a create was sent, or after an explicit cursor rejection
// with no work/usage/output. Never replay on an ambiguous write/read failure.
func (s *OpenAIGatewayService) forwardOpenAISSEWS(
	ctx context.Context, c *gin.Context, account *Account, bridge *openAISSEWSBridge,
	body []byte, token, originalModel, mappedModel string, effort *string, start time.Time,
) (*OpenAIForwardResult, error) {
	req, err := openAISSEWSRequest(body)
	if err != nil || req == nil {
		return nil, err
	}
	// Keep the HTTP builder's mapped GPT-5.5 downgrade, including zstd, intact.
	if bridge.responsesLite && openAIWSPayloadString(req, "model") == "gpt-5.5" {
		return nil, nil
	}
	if err := validateOpenAIWSBearerToken(account, token); err != nil {
		return nil, err
	}
	wsURL, err := s.buildOpenAIResponsesWSURL(account)
	if err != nil {
		return nil, err
	}
	payload := s.buildOpenAIWSCreatePayload(req, account)
	if bridge.responsesLite {
		// Codex puts this HTTP capability on every create, not the handshake.
		setOpenAIWSClientMetadataIfMissing(payload, responsesLiteWSMetadataKey, "true")
	}
	if metadata, ok := payload["client_metadata"].(map[string]any); ok {
		if state, _ := metadata[openAICodexTurnStateHeader].(string); s.openAICodexTurnStateMintedByOther(c, account, state) {
			delete(metadata, openAICodexTurnStateHeader)
		}
	}
	turnState := s.guardOpenAICodexTurnStateValue(c, account, c.GetHeader(openAIWSTurnStateHeader))
	turnMetadata := strings.TrimSpace(c.GetHeader(openAIWSTurnMetadataHeader))
	setOpenAIWSTurnMetadata(payload, turnMetadata)
	applyStagedCodexFingerprintClientMetadata(c, account, payload)
	decision := OpenAIWSProtocolDecision{Transport: OpenAIUpstreamTransportResponsesWebsocketV2, Reason: "sse_ws_bridge"}
	headers, _, err := s.buildOpenAIWSHeaders(ctx, c, account, token, decision, bridge.isCodexCLI,
		turnState, turnMetadata, bridge.promptCacheKey, mappedModel, openAIWSPayloadString(payload, "service_tier"))
	if err != nil {
		return nil, err
	}
	scope, err := bridge.scope(payload, headers)
	if err != nil {
		return nil, err
	}
	acquire := openAIWSAcquireRequest{Account: account, WSURL: wsURL, Headers: headers, SSEBridgeScope: scope}
	if account.ProxyID != nil && account.Proxy != nil {
		acquire.ProxyURL = account.Proxy.URL()
	}
	groupID := getOpenAIGroupIDFromContext(c)
	store := s.getOpenAIWSStateStore()
	acquire.PreferredConnID, _ = store.GetSessionConn(groupID, scope)
	recovering := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		attemptStart := time.Now()
		acquireCtx, cancel := context.WithTimeout(ctx, s.openAIWSAcquireTimeout())
		pool := s.getOpenAIWSConnPool()
		lease, err := pool.Acquire(acquireCtx, acquire)
		if err == nil && account.IsOpenAIOAuthLike() && lease.AgeBefore() >= openAICodexWSRetireAge {
			// Check the actual lease after any queue wait. The HTTP caller
			// supplied a complete history; no create has been sent yet.
			lease.MarkBroken()
			lease.Release()
			acquire.PreferredConnID = ""
			acquire.ForceNewConn = true
			lease, err = pool.Acquire(acquireCtx, acquire)
		}
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			var dialErr *openAIWSDialError
			if !errors.As(err, &dialErr) && (errors.Is(err, errOpenAIWSConnQueueFull) || errors.Is(err, context.DeadlineExceeded)) {
				// Never use an HTTP fallback to escape local WS capacity.
				MarkOpsRequestScopedError(c, "rate_limit_error")
				if !c.Writer.Written() {
					c.Header("Retry-After", "1")
					writeOpenAIResponsesFallbackError(c, http.StatusTooManyRequests, "rate_limit_error", "Upstream WebSocket pool is busy. Please retry later.")
				}
				return nil, fmt.Errorf("%w: %w", ErrOpenAIWSLocalCapacity, err)
			}
			if dialErr != nil {
				switch dialErr.StatusCode {
				case 0, http.StatusOK, http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed,
					http.StatusUpgradeRequired, http.StatusNotImplemented:
					s.markOpenAIWSFallbackCooling(account.ID, "sse_ws_handshake")
					s.sseWSFallback(c, account, "handshake")
					return nil, nil
				case http.StatusTooManyRequests:
					s.persistOpenAIWSRateLimitSignal(ctx, account, dialErr.ResponseHeaders, nil, "rate_limit_exceeded", "rate_limit_error", err.Error(), mappedModel)
				}
			}
			s.handleOpenAIWSDialTransientFailure(ctx, account, mappedModel, err)
			s.writeOpenAIWSFallbackErrorResponse(c, account, wrapOpenAIWSFallback(classifyOpenAIWSAcquireError(err), err))
			return nil, err
		}
		res, err := s.runOpenAISSEWSTurn(ctx, c, lease, acquire, payload, bridge.clientInput, turnState, originalModel, mappedModel, effort, start, attemptStart, recovering)
		if !recovering && errors.Is(err, errOpenAISSEWSLostCursor) && !openAIStreamClientOutputStarted(c, false) && ctx.Err() == nil {
			recovering = true
			s.openaiSSEWSMetrics.recoveries.Add(1)
			acquire.PreferredConnID = ""
			acquire.ForceNewConn = true
			beginUpstreamResponseModelObservation(c)
			continue
		}
		if res != nil && err == nil {
			s.bindHTTPResponseAccount(ctx, c, account, res.ResponseID)
		}
		return res, err
	}
}

func (s *OpenAIGatewayService) runOpenAISSEWSTurn(
	ctx context.Context, c *gin.Context, lease *openAIWSConnLease, acquire openAIWSAcquireRequest,
	payload map[string]any, clientInput []byte, turnState, originalModel, mappedModel string, effort *string,
	start, attemptStart time.Time, recovering bool,
) (*OpenAIForwardResult, error) {
	account := acquire.Account
	reusable := false
	defer func() {
		if !reusable {
			lease.MarkBroken()
		}
		lease.Release()
	}()
	prev := lease.conn.sseBridgeCursor
	lease.conn.sseBridgeCursor = nil
	if recovering {
		prev = nil
	}
	frame, err := makeOpenAISSEWSFrame(c, account, payload, clientInput, turnState, prev)
	if err != nil {
		return nil, err
	}
	limit, _ := parseOpenAIWSMaxMessageBytes(lease.HandshakeHeaders())
	threshold, _ := openAIWSBridgeThreshold(s.cfg.Gateway.OpenAIWS.HTTPBridgeThresholdBytes, limit)
	if int64(len(frame.data)) >= threshold {
		s.sseWSFallback(c, account, "frame_too_large")
		return nil, nil
	}
	c.Set("openai_ws_transport_decision", string(OpenAIUpstreamTransportResponsesWebsocketV2))
	c.Set("openai_ws_transport_reason", "sse_ws_bridge")
	c.Set(OpsOpenAIWSConnIDKey, lease.ConnID())
	c.Set(OpsOpenAIWSConnReusedKey, lease.Reused())
	SetOpsLatencyMs(c, OpsOpenAIWSConnPickMsKey, lease.ConnPickDuration().Milliseconds())
	SetOpsLatencyMs(c, OpsOpenAIWSQueueWaitMsKey, lease.QueueWaitDuration().Milliseconds())
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.scheduleCodexWSSideCalls(c, account, acquire.Headers, frame.data)
	if err := writeCodexWSFrame(ctx, c, account, lease, frame.data, s.openAIWSWriteTimeout()); err != nil {
		return nil, fmt.Errorf("write upstream websocket create: %w", err)
	}
	handshakeState := ""
	if !lease.Reused() {
		handshakeState = extractOpenAICodexTurnState(acquire.Headers)
	}
	markCodexWSFrameTurnStateSent(c, account, frame.data, handshakeState)
	SetOpsLatencyMs(c, OpsUpstreamLatencyMsKey, time.Since(attemptStart).Milliseconds())
	stream := newOpenAISSEWSStream(ctx, lease, s.openAIWSReadTimeout(), frame)
	sentBytes := len(frame.data)
	frame.data = nil
	stream.noteMetadata = func(frame []byte) {
		s.noteOpenAICodexTurnStateFromWSEvent(c, account, frame)
	}
	resp := stream.responseForSSE()
	if mapping, ok := openAIResponsesClientToolMapping(c); ok {
		resp.Body = newResponsesClientToolStreamBody(resp.Body, mapping, s.cfg.Gateway.MaxLineSize, s.cfg)
	}
	defer func() { _ = resp.Body.Close() }()
	result, err := s.consumeOpenAISSEWS(ctx, c, resp, account, originalModel, mappedModel, effort, start)
	reusable = stream.finish(err)
	s.openaiSSEWSMetrics.record(account.ID, frame, sentBytes, recovering, lease.Reused(), reusable)
	if reusable {
		s.getOpenAIWSStateStore().BindSessionConn(getOpenAIGroupIDFromContext(c), acquire.SSEBridgeScope, lease.ConnID(), s.openAIWSSessionStickyTTL())
	}
	if result == nil {
		return nil, err
	}
	result.ServiceTier = resolvedOpenAIUpstreamServiceTier(c, extractOpenAIServiceTier(payload))
	result.UpstreamHeaders = resp.Header
	if !lease.Reused() {
		// The handler uses this snapshot for quota updates, never as HTTP
		// response headers. Do not refresh the timestamp on a reused socket.
		result.ResponseHeaders = lease.HandshakeHeaders()
	}
	stampOpenAIResponsesUpstreamEndpoint(c, result)
	return result, err
}

func (s *OpenAIGatewayService) consumeOpenAISSEWS(ctx context.Context, c *gin.Context, resp *http.Response, account *Account,
	originalModel, mappedModel string, effort *string, start time.Time) (*OpenAIForwardResult, error) {
	var stream *openaiStreamingResult
	var err error
	if account.IsOpenAIPassthroughEnabled() {
		s.noteOpenAICodexTurnStateOrigin(c, account, extractOpenAICodexTurnState(resp.Header))
		var pass *openaiStreamingResultPassthrough
		pass, err = s.handleStreamingResponsePassthrough(ctx, resp, c, account, start, originalModel, mappedModel)
		if pass != nil {
			stream = &openaiStreamingResult{usage: pass.usage, responseID: pass.responseID, firstTokenMs: pass.firstTokenMs,
				firstAnswerMs: pass.firstAnswerMs, imageCount: pass.imageCount, imageOutputSizes: pass.imageOutputSizes}
		}
	} else {
		var effortValue string
		if effort != nil {
			effortValue = *effort
		}
		stream, err = s.handleStreamingResponseWithReasoning(ctx, resp, c, account, start, originalModel, mappedModel, effortValue)
	}
	var failover *UpstreamFailoverError
	if stream == nil && err == nil {
		return nil, errors.New("no stream result after websocket create")
	}
	if stream == nil || errors.As(err, &failover) || err != nil && !openAIUsageHasTokens(stream.usage) && stream.imageCount == 0 {
		return nil, err
	}
	result := &OpenAIForwardResult{
		RequestID: stream.responseID, ResponseID: stream.responseID, Model: originalModel, UpstreamModel: mappedModel,
		UpstreamRequestType:           RequestTypeWSV2,
		UpstreamResponseModel:         observedUpstreamResponseModel(c),
		UpstreamResponseModelConflict: observedUpstreamResponseModelConflict(c),
		UpstreamResponseServiceTier:   observedUpstreamResponseServiceTier(c),
		ReasoningEffort:               effort, Stream: true, Duration: time.Since(start),
		FirstTokenMs: stream.firstTokenMs, FirstAnswerMs: openAIForwardFirstAnswerMs(c, stream.firstAnswerMs),
		ImageCount: stream.imageCount, ImageOutputSizes: stream.imageOutputSizes,
	}
	if stream.usage != nil {
		result.Usage = *stream.usage
	}
	return result, err
}

type openAISSEWSMetrics struct {
	turns, deltas, recoveries, fallbacks, fullBytes, sentBytes atomic.Uint64
}

type OpenAISSEWSMetricsSnapshot struct {
	Turns          uint64  `json:"turns"`
	DeltaTurns     uint64  `json:"delta_turns"`
	DeltaRatio     float64 `json:"delta_ratio"`
	Recoveries     uint64  `json:"recoveries"`
	HTTPFallbacks  uint64  `json:"http_fallbacks"`
	FullJSONBytes  uint64  `json:"full_json_bytes"`
	SentJSONBytes  uint64  `json:"sent_json_bytes"`
	SavedJSONBytes int64   `json:"saved_json_bytes"`
}

func (m *openAISSEWSMetrics) snapshot() OpenAISSEWSMetricsSnapshot {
	snap := OpenAISSEWSMetricsSnapshot{
		Turns: m.turns.Load(), DeltaTurns: m.deltas.Load(), Recoveries: m.recoveries.Load(),
		HTTPFallbacks: m.fallbacks.Load(), FullJSONBytes: m.fullBytes.Load(), SentJSONBytes: m.sentBytes.Load(),
	}
	if snap.Turns > 0 {
		snap.DeltaRatio = float64(snap.DeltaTurns) / float64(snap.Turns)
	}
	snap.SavedJSONBytes = int64(snap.FullJSONBytes) - int64(snap.SentJSONBytes)
	return snap
}

// Charge every written WS create. Only completed turns earn a full-frame
// baseline, so rejected deltas remain overhead even when recovery uses HTTP.
func (m *openAISSEWSMetrics) record(accountID int64, frame openAISSEWSFrame, sentBytes int, recovery, reused, completed bool) {
	if !recovery {
		m.turns.Add(1)
	}
	saved := -sentBytes
	if completed {
		m.fullBytes.Add(uint64(frame.fullBytes))
		saved += frame.fullBytes
		if frame.reason == "delta" {
			m.deltas.Add(1)
		}
	}
	m.sentBytes.Add(uint64(sentBytes))
	logOpenAIWSModeInfo("sse_ws_bridge account_id=%d reused=%t reason=%s recovery=%t completed=%t full_json_bytes=%d sent_json_bytes=%d saved_json_bytes=%d",
		accountID, reused, frame.reason, recovery, completed, frame.fullBytes, sentBytes, saved)
}

func (s *OpenAIGatewayService) sseWSFallback(c *gin.Context, account *Account, reason string) {
	s.openaiSSEWSMetrics.fallbacks.Add(1)
	c.Set("openai_ws_transport_decision", string(OpenAIUpstreamTransportHTTPSSE))
	c.Set("openai_ws_transport_reason", "sse_ws_fallback_"+reason)
	logOpenAIWSModeInfo("sse_ws_fallback account_id=%d reason=%s", account.ID, reason)
}
