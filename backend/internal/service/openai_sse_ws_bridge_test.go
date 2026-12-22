package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	sseBridgeFirst = `{"role":"user","content":"Please remember this whole message, including all of its text."}`
	sseBridgeReply = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}`
	sseBridgeNext  = `{"role":"user","content":"continue"}`
)

func newSSEBridgeTestService(t *testing.T, url string) (*OpenAIGatewayService, *Account) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	cfg := codexWSWireProfileConfig()
	pool := newOpenAIWSConnPool(cfg)
	t.Cleanup(pool.Close)
	svc := &OpenAIGatewayService{
		cfg: cfg, toolCorrector: NewCodexToolCorrector(),
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), openaiWSPool: pool,
		httpUpstream: &httpUpstreamRecorder{resp: &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
			Body: io.NopCloser(strings.NewReader("data: " + string(sseBridgeCompleted("resp_http")) + "\n\n")),
		}},
	}
	account := &Account{
		ID: 107, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 1,
		Credentials: map[string]any{"api_key": "test", "base_url": url},
		Extra:       map[string]any{"openai_apikey_responses_websockets_v2_mode": OpenAIWSModeWSBridge, "openai_apikey_responses_websockets_v2_enabled": true},
	}
	return svc, account
}

func sseBridgeContext() (*gin.Context, *httptest.ResponseRecorder) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Request.Header.Set("session_id", "test-session")
	c.Set("api_key", &APIKey{ID: 5})
	SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
	return c, rec
}

func sseBridgeBody(items ...string) []byte {
	return []byte(`{"model":"gpt-5.5","stream":true,"store":false,"input":[` + strings.Join(items, ",") + `]}`)
}

func sseBridgeHTTP(t *testing.T, svc *OpenAIGatewayService) *httpUpstreamRecorder {
	t.Helper()
	upstream, ok := svc.httpUpstream.(*httpUpstreamRecorder)
	require.True(t, ok)
	return upstream
}

func sseBridgeCompleted(id string) []byte {
	return []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"status":"completed","output":[%s],"usage":{"input_tokens":3,"output_tokens":1}}}`, id, sseBridgeReply))
}

func sseBridgeForward(t *testing.T, svc *OpenAIGatewayService, account *Account, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	c, rec := sseBridgeContext()
	result, err := svc.Forward(context.Background(), c, account, body)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.Stream)
	require.False(t, result.OpenAIWSMode)
	require.Contains(t, rec.Body.String(), "response.completed")
	return rec
}

func TestSSEWSBridgeHTTPStreamReusesSocketAndSendsOnlySuffix(t *testing.T) {
	var connections atomic.Int32
	frames := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		connections.Add(1)
		for i := 1; ; i++ {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			frames <- data
			event := sseBridgeCompleted(fmt.Sprintf("resp_%d", i))
			if parent := gjson.GetBytes(data, "previous_response_id").Str; parent != "" {
				event, err = sjson.SetBytes(event, "response.previous_response_id", parent)
				if err != nil {
					return
				}
			}
			if conn.Write(r.Context(), coderws.MessageText, event) != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	svc, account := newSSEBridgeTestService(t, server.URL)

	for i, body := range [][]byte{sseBridgeBody(sseBridgeFirst), sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext)} {
		c, rec := sseBridgeContext()
		SetOpenAIHTTPResponseOwner(c, 91, 5)
		result, err := svc.Forward(context.Background(), c, account, body)
		require.NoError(t, err)
		require.Nil(t, sseBridgeHTTP(t, svc).lastReq, "opted-in streaming POST must use the WS upstream")
		require.True(t, result.Stream)
		require.False(t, result.OpenAIWSMode, "the client is still using SSE")
		require.Equal(t, RequestTypeWSV2, result.UpstreamRequestType)
		require.Equal(t, fmt.Sprintf("resp_%d", i+1), result.RequestID)
		require.Equal(t, 3, result.Usage.InputTokens)
		require.Equal(t, 1, result.Usage.OutputTokens)
		user, key, ok, err := svc.getOpenAIWSStateStore().GetHTTPResponseOwner(context.Background(), 0, result.ResponseID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, int64(91), user)
		require.Equal(t, int64(5), key)
		require.Equal(t, string(OpenAIUpstreamTransportResponsesWebsocketV2), c.GetString("openai_ws_transport_decision"))
		require.Equal(t, OpenAIClientTransportHTTP, GetOpenAIClientTransport(c))
		require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, rec.Body.String(), `data: {"type":"response.completed"`)
		if i == 1 {
			require.Contains(t, rec.Body.String(), `"previous_response_id":null`)
			require.NotContains(t, rec.Body.String(), "resp_1")
		}
	}
	require.Equal(t, int32(1), connections.Load())
	require.Len(t, frames, 2)
	first, second := <-frames, <-frames
	require.Equal(t, "response.create", gjson.GetBytes(first, "type").String())
	require.False(t, gjson.GetBytes(first, "previous_response_id").Exists())
	require.JSONEq(t, "["+sseBridgeFirst+"]", gjson.GetBytes(first, "input").Raw)
	require.Equal(t, "resp_1", gjson.GetBytes(second, "previous_response_id").String())
	require.JSONEq(t, "["+sseBridgeNext+"]", gjson.GetBytes(second, "input").Raw)
	metrics := svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge
	require.Equal(t, uint64(2), metrics.Turns)
	require.Equal(t, 0.5, metrics.DeltaRatio)
	require.Equal(t, uint64(len(strings.TrimSpace(string(first)))+len(strings.TrimSpace(string(second)))), metrics.SentJSONBytes)
	require.Positive(t, metrics.SavedJSONBytes)
}

func TestSSEWSBridgeLargeHistoryChecksFinalFrameNotHTTPBody(t *testing.T) {
	upstream := &codexWSRealUpstream{}
	incoming := make(chan []byte, 2)
	upstream.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()
		ws.SetReadLimit(4 << 20)
		for i := 1; i <= 2; i++ {
			_, frame, err := ws.Read(r.Context())
			if err != nil {
				return
			}
			incoming <- frame
			if err := ws.Write(r.Context(), coderws.MessageText, sseBridgeCompleted(fmt.Sprintf("resp_%d", i))); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.server.Close)
	svc, _ := newSSEBridgeTestService(t, "")
	svc.openaiWSPool.setClientDialerForTest(&codexWSRealDialer{upstream: upstream})
	account := wireProfileTestAccount(true)
	account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
	account.Extra["openai_passthrough"] = true
	const marker = "unescaped <tag> & stable"
	const historySize = 1 << 20
	svc.cfg.Gateway.OpenAIWS.HTTPBridgeThresholdBytes = historySize + 4096
	image := `{"type":"message","role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,` + strings.Repeat("QUJD", historySize/4) + `"}]}`
	next := `{"type":"message","role":"user","content":"` + strings.Repeat("next", 1024) + `"}`
	bodies := [][]byte{sseBridgeBody(image), sseBridgeBody(image, sseBridgeReply, next)}
	var frames [2][]byte
	for i, raw := range bodies {
		body, err := sjson.SetBytes(raw, "instructions", marker)
		require.NoError(t, err)
		c := newConvTestContext(t, body)
		SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
		result, err := svc.Forward(context.Background(), c, account, body)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("resp_%d", i+1), result.ResponseID)
		require.Len(t, incoming, 1)
		frames[i] = <-incoming
		requireCodexWSWireBytes(t, frames[i], true, marker)
	}
	require.Greater(t, len(frames[0]), historySize)
	require.Less(t, len(frames[1]), 16<<10)
	require.Equal(t, "resp_1", gjson.GetBytes(frames[1], "previous_response_id").Str)
	require.JSONEq(t, "["+next+"]", gjson.GetBytes(frames[1], "input").Raw)
	require.False(t, bytes.Contains(frames[1], []byte("data:image")))
	require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
	stats := svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge
	require.Equal(t, uint64(len(frames[0])+len(frames[1])), stats.SentJSONBytes)
	require.Greater(t, stats.SavedJSONBytes, int64(historySize))
	require.Greater(t, int64(stats.FullJSONBytes)-int64(len(frames[0])), svc.cfg.Gateway.OpenAIWS.HTTPBridgeThresholdBytes)
	t.Logf("second create: full JSON=%d bytes, wire JSON=%d bytes, omitted=%d bytes", stats.FullJSONBytes-uint64(len(frames[0])), len(frames[1]), stats.SavedJSONBytes)
}

func TestSSEWSBridgeNativeWSUsesPassthrough(t *testing.T) {
	upstream := newCodexWSRealUpstream(t)
	svc, account := newSSEBridgeTestService(t, upstream.server.URL)
	svc.openaiWSPassthroughDialer = &codexWSRealDialer{upstream: upstream}
	wrongPath := &openAIWSAlwaysFailDialer{}
	svc.openaiWSPool.setClientDialerForTest(wrongPath)
	require.Equal(t, OpenAIWSIngressModePassthrough, account.ResolveOpenAIResponsesWebSocketV2Mode("off"))
	require.True(t, svc.isOpenAIAccountTransportCompatible(account, OpenAIUpstreamTransportResponsesWebsocketV2Ingress))
	second := `{"type":"response.create","model":"gpt-5.5","previous_response_id":"resp_1","input":[` + sseBridgeNext + `]}`
	runCodexWSIngress(t, svc, account, codexWSIngressInbound(), []string{codexWSTestFrame, second})
	frames := upstream.Frames()
	require.Len(t, frames, 2)
	require.Equal(t, "resp_1", gjson.GetBytes(frames[1], "previous_response_id").String())
	require.JSONEq(t, "["+sseBridgeNext+"]", gjson.GetBytes(frames[1], "input").Raw)
	require.Zero(t, wrongPath.DialCount())
	require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
	require.Zero(t, svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge.Turns)
}

func TestSSEWSBridgeOAuthAndHTTPPassthrough(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		t.Run(fmt.Sprintf("passthrough=%t", passthrough), func(t *testing.T) {
			svc, _ := newSSEBridgeTestService(t, "")
			account := wireProfileTestAccount(true)
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
			account.Extra["openai_passthrough"] = passthrough
			svc.cfg.Gateway.OpenAIWS.PrewarmGenerateEnabled = true
			require.Equal(t, OpenAIWSIngressModePassthrough, account.ResolveOpenAIResponsesWebSocketV2Mode("off"))
			capture := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"response.output_item.done","output_index":0,"item":{"id":"msg_one","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[],"logprobs":[]}]}}`),
				codexWSCompletedEvent("resp_one"),
				[]byte(`{"type":"response.output_text.delta","delta":"ok"}`),
				sseBridgeCompleted("resp_two"),
			}}
			handshake := http.Header{}
			handshake.Set(openAIWSTurnStateHeader, "test-state")
			handshake.Set("Set-Cookie", "test-cookie")
			dialer := &openAIWSCaptureDialer{conn: capture, handshake: handshake}
			svc.openaiWSPool.setClientDialerForTest(dialer)
			for i, body := range [][]byte{sseBridgeBody(sseBridgeFirst), sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext)} {
				c := newConvTestContext(t, body)
				c.Request.Header.Set(openAIWSTurnMetadataHeader, strings.ReplaceAll(convTestTurnMetadata(), convTestTurn, fmt.Sprintf("turn-%d", i)))
				SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
				result, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.NotNil(t, result)
				require.Equal(t, []string{"resp_one", "resp_two"}[i], result.ResponseID)
				require.False(t, result.OpenAIWSMode)
				require.Equal(t, RequestTypeWSV2, result.UpstreamRequestType)
				require.Equal(t, "test-state", c.Writer.Header().Get(openAIWSTurnStateHeader))
				require.Empty(t, c.Writer.Header().Get("Set-Cookie"))
				if i == 1 {
					require.NotNil(t, result.FirstAnswerMs)
					require.Nil(t, result.ResponseHeaders)
				} else {
					require.Equal(t, "test-state", result.ResponseHeaders.Get(openAIWSTurnStateHeader))
				}
			}
			require.Equal(t, 1, dialer.DialCount())
			require.Len(t, capture.rawWrites, 2, "no synthetic prewarm turns")
			requireCodexWSStreamRequestStart(t, capture.rawWrites[0], "")
			require.Equal(t, false, capture.lastWrite["store"])
			require.Equal(t, "resp_one", capture.lastWrite["previous_response_id"])
			require.Len(t, capture.lastWrite["input"], 1)
		})
	}
}

func TestSSEWSBridgeToolContinuationAndBilling(t *testing.T) {
	const reasoning = `{"type":"reasoning","id":"rs_r","summary":[],"encrypted_content":"cipher","content":null}`
	const tool = `{"id":"fc_cmd","type":"function_call","call_id":"call_1","name":"tool","arguments":"{}","status":"completed"}`
	const toolResult = `{"type":"function_call_output","call_id":"call_1","output":"ok"}`
	svc, _ := newSSEBridgeTestService(t, "")
	account := wireProfileTestAccount(true)
	account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
	conn := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.output_item.done","output_index":0,"item":` + reasoning + `}`),
		[]byte(`{"type":"response.output_item.done","output_index":1,"item":` + tool + `}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp_call","status":"completed","model":"gpt-5.5","service_tier":"default","output":[` + reasoning + `,` + tool + `],"usage":{"input_tokens":5,"output_tokens":2}}}`),
		sseBridgeCompleted("resp_result"),
	}}
	svc.openaiWSPool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
	for i, body := range [][]byte{
		sseBridgeBody(sseBridgeFirst),
		sseBridgeBody(sseBridgeFirst, `{"type":"reasoning","encrypted_content":"cipher","summary":[]}`,
			`{"type":"function_call","call_id":"call_1","name":"tool","arguments":"{}"}`, toolResult),
	} {
		body, err := sjson.SetBytes(body, "service_tier", "priority")
		require.NoError(t, err)
		c := newConvTestContext(t, body)
		SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
		res, err := svc.Forward(context.Background(), c, account, body)
		require.NoError(t, err)
		require.NotNil(t, res)
		if i == 0 {
			require.NotNil(t, res.ServiceTier)
			require.Equal(t, "priority", *res.ServiceTier)
			require.Equal(t, "default", res.UpstreamResponseServiceTier)
			require.Equal(t, 5, res.Usage.InputTokens)
		}
	}
	require.Len(t, conn.writes, 2)
	require.Equal(t, "resp_call", conn.lastWrite["previous_response_id"])
	require.JSONEq(t, "["+toolResult+"]", gjson.GetBytes(conn.rawWrites[1], "input").Raw)
}

func TestSSEWSBridgeResponsesLite(t *testing.T) {
	const prefix = `{"type":"additional_tools","role":"developer","id":"at_1","tools":[{"type":"function","name":"lookup","parameters":{"type":"object","properties":{}}}]}`
	const historySize = 1 << 20
	history := `{"type":"message","role":"user","content":[{"type":"input_text","text":"` + strings.Repeat("a", historySize) + `"}]}`
	for _, passthrough := range []bool{false, true} {
		t.Run(fmt.Sprintf("passthrough=%t", passthrough), func(t *testing.T) {
			svc, _ := newSSEBridgeTestService(t, "")
			account := wireProfileTestAccount(true)
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
			account.Extra["openai_passthrough"] = passthrough
			conn := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_one"), sseBridgeCompleted("resp_two")}}
			dialer := &openAIWSCaptureDialer{conn: conn}
			svc.openaiWSPool.setClientDialerForTest(dialer)
			for i, input := range []string{history, history + "," + sseBridgeReply + "," + sseBridgeNext} {
				body := []byte(`{"model":"gpt-6.3-astra","stream":true,"store":false,"parallel_tool_calls":false,"reasoning":{"effort":"medium","context":"all_turns"},"client_metadata":{"keep":"yes"},"input":[` + prefix + "," + input + `]}`)
				c := newConvTestContext(t, body)
				c.Request.Header.Set(responsesLiteHeader, "true")
				SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
				result, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.Equal(t, RequestTypeWSV2, result.UpstreamRequestType)
				require.False(t, result.OpenAIWSMode)
				require.Len(t, conn.rawWrites, i+1)
				frame := conn.rawWrites[i]
				require.Equal(t, `"true"`, gjson.GetBytes(frame, "client_metadata."+responsesLiteWSMetadataKey).Raw)
				require.Equal(t, "yes", gjson.GetBytes(frame, "client_metadata.keep").Str)
				require.Equal(t, "all_turns", gjson.GetBytes(frame, "reasoning.context").Str)
				require.Equal(t, gjson.False, gjson.GetBytes(frame, "parallel_tool_calls").Type)
				if i == 0 {
					require.Equal(t, "additional_tools", gjson.GetBytes(frame, "input.0.type").Str)
				} else {
					require.Equal(t, "resp_one", gjson.GetBytes(frame, "previous_response_id").Str)
					require.JSONEq(t, "["+sseBridgeNext+"]", gjson.GetBytes(frame, "input").Raw)
				}
			}
			require.Empty(t, dialer.lastHeaders.Get(responsesLiteHeader))
			require.Equal(t, 1, dialer.DialCount())
			require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
			require.Greater(t, len(conn.rawWrites[0]), historySize)
			require.Less(t, len(conn.rawWrites[1]), 4096)
			require.Greater(t, svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge.SavedJSONBytes, int64(historySize))
		})
	}
}

func TestSSEWSBridgeLiteBoundaryAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name, model string
		wantDial    int
		wantHeader  bool
	}{
		{"oversized", "gpt-6.3-astra", 1, true},
		{"mapped-gpt55", "gpt-5.5", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := newSSEBridgeTestService(t, "")
			account := wireProfileTestAccount(false)
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
			dialer := &openAIWSCaptureDialer{conn: &openAIWSCaptureConn{}, handshake: http.Header{}}
			dialer.handshake.Set(openAIWSMaxMessageBytesHeader, "100")
			svc.openaiWSPool.setClientDialerForTest(dialer)
			body := []byte(`{"model":"` + tc.model + `","stream":true,"input":[` + sseBridgeFirst + `]}`)
			c := newConvTestContext(t, body)
			SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
			plain := svc.newOpenAISSEWSBridge(c, account, body, true)
			require.NotNil(t, plain)
			c.Request.Header.Set(responsesLiteHeader, "true")
			lite := svc.newOpenAISSEWSBridge(c, account, body, true)
			require.NotNil(t, lite)
			require.NotEqual(t, plain.identity, lite.identity)
			res, err := svc.Forward(context.Background(), c, account, body)
			require.NoError(t, err)
			require.Equal(t, RequestTypeStream, res.UpstreamRequestType)
			require.Equal(t, tc.wantDial, dialer.DialCount())
			require.Empty(t, dialer.conn.rawWrites)
			up := sseBridgeHTTP(t, svc)
			require.NotNil(t, up.lastReq)
			require.Equal(t, tc.wantHeader, isOpenAIResponsesLiteHeader(up.lastReq.Header.Get(responsesLiteHeader)))
			require.False(t, isOpenAIResponsesLiteWebSocketPayload(up.lastBody))
			require.False(t, gjson.GetBytes(up.lastBody, "previous_response_id").Exists())
			require.Equal(t, "true", c.GetHeader(responsesLiteHeader))
		})
	}
}

func TestSSEWSBridgePiToolReplay(t *testing.T) {
	const reasoning = `{"id":"rs_1","type":"reasoning","encrypted_content":"cipher","summary":[]}`
	const tool = `{"type":"function_call","id":"fc_item","call_id":"call_1","name":"lookup","arguments":"{\"path\": \"a/b\"}","status":"completed"}`
	const result = `{"type":"function_call_output","call_id":"call_1","output":"ok"}`
	for _, tc := range []struct {
		ua          string
		passthrough bool
	}{
		{"pi/1.10.0", false},
		{"pi/1.10.0", true},
		{"unrecognized-sdk/1", false},
		{"", true},
	} {
		t.Run(fmt.Sprintf("%s/passthrough=%t", tc.ua, tc.passthrough), func(t *testing.T) {
			svc, _ := newSSEBridgeTestService(t, "")
			account := wireProfileTestAccount(true)
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
			account.Extra["openai_passthrough"] = tc.passthrough
			conn := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"response.output_item.done","output_index":0,"item":` + reasoning + `}`),
				[]byte(`{"type":"response.output_item.done","output_index":1,"item":` + tool + `}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp_tool","status":"completed","output":[` + reasoning + `,` + tool + `],"usage":{"input_tokens":5,"output_tokens":2}}}`),
				sseBridgeCompleted("resp_result"),
				sseBridgeCompleted("resp_next"),
			}}
			svc.openaiWSPool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
			// pi 1.10 replays the reasoning signature and JSON.stringify(toolCall.arguments).
			replay := strings.Replace(tool, `: \"a/b`, `:\"a/b`, 1)
			for _, body := range [][]byte{
				sseBridgeBody(sseBridgeFirst),
				sseBridgeBody(sseBridgeFirst, reasoning, replay, result),
				sseBridgeBody(sseBridgeFirst, reasoning, replay, result, `{"role":"assistant","content":"ok"}`, sseBridgeNext),
			} {
				c, _ := sseBridgeContext()
				c.Request.Header.Set("User-Agent", tc.ua)
				r, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.Equal(t, RequestTypeWSV2, r.UpstreamRequestType)
			}
			require.Len(t, conn.rawWrites, 3)
			require.Equal(t, "resp_tool", conn.writes[1]["previous_response_id"], "%s", gjson.GetBytes(conn.rawWrites[1], "input").Raw)
			require.JSONEq(t, "["+result+"]", gjson.GetBytes(conn.rawWrites[1], "input").Raw)
			require.Equal(t, "resp_result", conn.writes[2]["previous_response_id"])
			require.JSONEq(t, "["+sseBridgeNext+"]", gjson.GetBytes(conn.rawWrites[2], "input").Raw)
		})
	}
}

func TestSSEWSBridgeCodexOutputMetadataReplay(t *testing.T) {
	const (
		reasoning = `{"type":"reasoning","encrypted_content":"cipher","summary":[]}`
		withID    = `{"id":"rs_a","type":"reasoning","encrypted_content":"cipher","summary":[]}`
		message   = `{"type":"message","id":"msg_a","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"checking","annotations":[]}]}`
		call      = `{"type":"custom_tool_call","id":"ctc_item","name":"lookup","input":"a  b","call_id":"call_a"}`
		result    = `{"type":"custom_tool_call_output","call_id":"call_a","output":"matched"}`
		turn      = `"turn_id":"` + convTestTurn + `"`
		otherTurn = `"turn_id":"00000000-0000-4000-8000-000000000001"`
	)
	c, _ := sseBridgeContext()
	account := wireProfileTestAccount(false)
	build := func(prev *openAISSEWSCursor, items ...string) openAISSEWSFrame {
		t.Helper()
		body := sseBridgeBody(append([]string{sseBridgeFirst}, items...)...)
		payload, err := openAISSEWSRequest(body)
		require.NoError(t, err)
		payload["client_metadata"] = map[string]any{"turn_id": convTestTurn}
		frame, err := makeOpenAISSEWSFrame(c, account, payload, []byte(parseRawJSONView(body).Get("input").Raw), "", prev)
		require.NoError(t, err)
		return frame
	}
	decorate := func(item, extra string) string {
		return strings.TrimSuffix(item, "}") + `,"metadata":{` + turn + `},"internal_chat_message_metadata_passthrough":{` + turn + extra + `}}`
	}
	out := []string{
		decorate(strings.TrimSuffix(withID, "}")+`,"content":[]}`, ""),
		decorate(message, `,"create_time":123.5,"content_token_count":2`),
		decorate(call, `,"create_time":124.5`),
	}
	complete := func(items ...string) *openAISSEWSCursor {
		t.Helper()
		first := build(nil)
		for i, item := range items {
			first.next.observeOutput("response.output_item.done", []byte(fmt.Sprintf(`{"output_index":%d,"item":%s}`, i, item)))
		}
		first.next.observeOutput("response.completed", []byte(`{"response":{"id":"resp_codex","status":"completed","output":[]}}`))
		return &first.next
	}
	for name, prev := range map[string]*openAISSEWSCursor{
		"server_metadata":  complete(out...),
		"without_metadata": complete(withID, message, call),
	} {
		for _, replay := range []string{withID, reasoning} {
			t.Run(name+"/reasoning_id="+gjson.Get(replay, "id").Str, func(t *testing.T) {
				second := build(prev, replay, message, call, result)
				require.Equal(t, "delta", second.reason)
				require.Equal(t, "resp_codex", gjson.GetBytes(second.data, "previous_response_id").Str)
				require.JSONEq(t, "["+result+"]", gjson.GetBytes(second.data, "input").Raw)
				require.Equal(t, len(build(nil, replay, message, call, result).data), second.fullBytes)
			})
		}
	}
	for name, changed := range map[string]string{
		"other_turn":      strings.ReplaceAll(out[2], turn, otherTurn),
		"disagree":        strings.Replace(out[2], turn, otherTurn, 1),
		"extra_metadata":  strings.Replace(out[2], turn, turn+`,"custom":"value"`, 1),
		"unknown_field":   decorate(call, `,"custom":{"x":1}`),
		"duplicate_field": decorate(call, `,`+turn),
		"wrong_type":      decorate(call, `,"create_time":"124.5"`),
	} {
		t.Run(name, func(t *testing.T) {
			second := build(complete(out[0], out[1], changed), withID, message, call, result)
			require.False(t, gjson.GetBytes(second.data, "previous_response_id").Exists())
			require.Equal(t, int64(5), gjson.GetBytes(second.data, "input.#").Int())
		})
	}
	for name, replay := range map[string][]string{
		"wrong_reasoning": {strings.Replace(withID, "rs_a", "rs_b", 1), message, call},
		"wrong_message":   {reasoning, strings.Replace(message, "msg_a", "msg_b", 1), call},
		"missing_tool_id": {reasoning, message, strings.Replace(call, `"id":"ctc_item",`, "", 1)},
		"changed_input":   {reasoning, message, strings.Replace(call, "a  b", "a b", 1)},
		"client_metadata": {reasoning, message, strings.Replace(call, `"id"`, `"metadata":{`+turn+`},"id"`, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			full := build(complete(out...), append(replay, result)...)
			require.False(t, gjson.GetBytes(full.data, "previous_response_id").Exists())
			require.JSONEq(t, "["+sseBridgeFirst+","+strings.Join(replay, ",")+","+result+"]", gjson.GetBytes(full.data, "input").Raw)
		})
	}
	t.Run("no_encrypted_reasoning", func(t *testing.T) {
		prev := complete(`{"type":"reasoning","id":"rs_a","summary":[]}`, message, call)
		second := build(prev, `{"type":"reasoning","summary":[]}`, message, call, result)
		require.Equal(t, "output_id_changed", second.reason)
	})
	t.Run("no_oauth_turn_binding", func(t *testing.T) {
		body := sseBridgeBody(sseBridgeFirst)
		payload, err := openAISSEWSRequest(body)
		require.NoError(t, err)
		payload["client_metadata"] = map[string]any{"turn_id": convTestTurn}
		keyAccount := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
		first, err := makeOpenAISSEWSFrame(c, keyAccount, payload, []byte(parseRawJSONView(body).Get("input").Raw), "", nil)
		require.NoError(t, err)
		require.Zero(t, first.next.turnHash)
		first.next.observeOutput("response.completed", []byte(`{"response":{"id":"resp_no_turn","output":[`+out[2]+`]}}`))
		require.Equal(t, "output_changed", build(&first.next, call, result).reason)
	})
	t.Run("conflicting_final_ids", func(t *testing.T) {
		first := build(nil)
		first.next.observeOutput("response.output_item.done", []byte(`{"output_index":0,"item":`+reasoning+`}`))
		first.next.observeOutput("response.output_item.done", []byte(`{"output_index":1,"item":`+call+`}`))
		first.next.observeOutput("response.completed", []byte(`{"response":{"id":"resp_bad","output":[`+withID+`,`+call+`]}}`))
		require.Empty(t, first.next.responseID)
	})
}

func TestSSEWSBridgeOAuthTurnMetadataOnWire(t *testing.T) {
	const (
		call   = `{"type":"custom_tool_call","id":"ctc_item","call_id":"call_a","name":"lookup","input":"query","status":"completed"}`
		result = `{"type":"custom_tool_call_output","call_id":"call_a","output":"ok"}`
	)
	for _, passthrough := range []bool{false, true} {
		t.Run(fmt.Sprintf("passthrough=%t", passthrough), func(t *testing.T) {
			svc, _ := newSSEBridgeTestService(t, "")
			account := wireProfileTestAccount(true)
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
			account.Extra["openai_passthrough"] = passthrough
			// The upstream echoes the scoped wire ID, not the client's ID.
			wireTurn := func(raw string) string { return scopeCodexAccountIdentityValue(account, 77, "turn", raw) }
			metadata := fmt.Sprintf(`,"metadata":{"turn_id":%[1]q},"internal_chat_message_metadata_passthrough":{"turn_id":%[1]q,"create_time":123.5}`, wireTurn(convTestTurn))
			conn := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_first","status":"completed","output":[` + strings.TrimSuffix(call, "}") + metadata + `}],"usage":{"input_tokens":5,"output_tokens":2}}}`),
				sseBridgeCompleted("resp_second"),
			}}
			svc.openaiWSPool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
			for i, body := range [][]byte{sseBridgeBody(sseBridgeFirst), sseBridgeBody(sseBridgeFirst, call, result)} {
				turn := []string{convTestTurn, "00000000-0000-4000-8000-000000000001"}[i]
				body, err := sjson.SetBytes(body, "client_metadata.turn_id", turn)
				require.NoError(t, err)
				c := newConvTestContext(t, body)
				c.Request.Header.Set(openAIWSTurnMetadataHeader, strings.ReplaceAll(convTestTurnMetadata(), convTestTurn, turn))
				SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
				r, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.Equal(t, RequestTypeWSV2, r.UpstreamRequestType)
				require.Len(t, conn.rawWrites, i+1)
				require.Equal(t, wireTurn(turn), gjson.GetBytes(conn.rawWrites[i], "client_metadata.turn_id").Str)
			}
			require.Equal(t, "resp_first", conn.writes[1]["previous_response_id"])
			require.JSONEq(t, "["+result+"]", gjson.GetBytes(conn.rawWrites[1], "input").Raw)
		})
	}
}

func TestSSEWSBridgeNormalizedReplayRequiresExactToolIdentity(t *testing.T) {
	const reasoning = `{"type":"reasoning","id":"rs_a","encrypted_content":"cipher","summary":[]}`
	const call = `{"id":"fc_item","type":"function_call","call_id":"call_a","name":"lookup","arguments":"{\"n\": 9007199254740993, \"s\": \"x y\"}"}`
	const result = `{"type":"function_call_output","call_id":"call_a","output":"done"}`
	const custom = `{"id":"ctc_item","type":"custom_tool_call","call_id":"call_b","name":"test","input":"unmodified  text"}`
	const customResult = `{"type":"custom_tool_call_output","call_id":"call_b","output":"done"}`
	c, _ := sseBridgeContext()
	account := wireProfileTestAccount(false)
	build := func(prev *openAISSEWSCursor, items ...string) openAISSEWSFrame {
		t.Helper()
		body := sseBridgeBody(items...)
		normalized := strings.NewReplacer(`"id":"rs_a",`, "", `"id":"rs_b",`, "", `"call_a"`, `"fc_a"`, `"call_b"`, `"ctc_b"`).Replace(string(body))
		payload, err := openAISSEWSRequest([]byte(normalized))
		require.NoError(t, err)
		frame, err := makeOpenAISSEWSFrame(c, account, payload, []byte(parseRawJSONView(body).Get("input").Raw), "", prev)
		require.NoError(t, err)
		return frame
	}
	first := build(nil, sseBridgeFirst)
	first.next.observeOutput("response.completed", []byte(`{"response":{"id":"resp_1","output":[`+reasoning+`,`+call+`,`+custom+`]}}`))
	replay := strings.ReplaceAll(strings.ReplaceAll(call, ": ", ":"), ", ", ",")
	second := build(&first.next, sseBridgeFirst, reasoning, replay, custom, customResult, result)
	require.Equal(t, "delta", second.reason)
	require.JSONEq(t, "["+customResult+","+result+"]", gjson.GetBytes(second.data, "input").Raw)
	full := build(nil, sseBridgeFirst, reasoning, replay, custom, customResult, result)
	require.Equal(t, len(full.data), second.fullBytes)
	second.next.observeOutput("response.completed", sseBridgeCompleted("resp_2"))
	changedID := build(&second.next, sseBridgeFirst, reasoning, strings.Replace(replay, "call_a", "fc_a", 1), custom,
		customResult, strings.Replace(result, "call_a", "fc_a", 1), sseBridgeReply, sseBridgeNext)
	require.NotEqual(t, "delta", changedID.reason, "call IDs cannot be changed in older turns either")
	for name, items := range map[string][]string{
		"cipher":      {strings.Replace(reasoning, "cipher", "new", 1), replay, custom, result, customResult},
		"reasoningID": {strings.Replace(reasoning, "rs_a", "rs_b", 1), replay, custom, result, customResult},
		"callID":      {reasoning, strings.Replace(replay, "call_a", "fc_a", 1), custom, result, customResult},
		"toolID":      {reasoning, strings.Replace(replay, "fc_item", "fc_new", 1), custom, result, customResult},
		"resultID":    {reasoning, replay, custom, strings.Replace(result, "call_a", "fc_a", 1), customResult},
		"precision":   {reasoning, strings.Replace(replay, "0993", "0992", 1), custom, result, customResult},
		"spaceInText": {reasoning, strings.Replace(replay, "x y", "xy", 1), custom, result, customResult},
		"customText":  {reasoning, replay, strings.Replace(custom, "  ", " ", 1), result, customResult},
		"duplicate":   {reasoning, replay, custom, strings.Replace(result, `"call_id":`, `"call_id":"call_x","call_id":`, 1), customResult},
	} {
		t.Run(name, func(t *testing.T) {
			changed := build(&first.next, append([]string{sseBridgeFirst}, items...)...)
			require.NotEqual(t, "delta", changed.reason)
			require.False(t, gjson.GetBytes(changed.data, "previous_response_id").Exists())
			require.Equal(t, int64(6), gjson.GetBytes(changed.data, "input.#").Int())
		})
	}
}

func TestSSEWSBridgePreservesPassthroughClientToolAdaptation(t *testing.T) {
	svc, account := newSSEBridgeTestService(t, "")
	account.Extra["openai_passthrough"] = true
	body, err := sjson.SetRawBytes(openAIClientToolsRequest(true), "input", []byte("["+sseBridgeFirst+"]"))
	require.NoError(t, err)
	const call = `{"type":"function_call","id":"fc_1","call_id":"call_1","name":"exec","arguments":"{\"input\":\"example\"}","status":"completed"}`
	conn := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.output_item.done","output_index":0,"item":` + call + `}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp_exec","output":[` + call + `],"usage":{"input_tokens":1,"output_tokens":1}}}`),
	}}
	svc.openaiWSPool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
	rec := sseBridgeForward(t, svc, account, body)
	require.Len(t, conn.rawWrites, 1)
	assertOpenAIClientToolsLowered(t, conn.rawWrites[0])
	require.Contains(t, rec.Body.String(), `"type":"custom_tool_call"`)
	require.Contains(t, rec.Body.String(), `"input":"example"`)
}

func TestSSEWSBridgeOnlyEligibleRequests(t *testing.T) {
	svc, base := newSSEBridgeTestService(t, "")
	body := sseBridgeBody(sseBridgeFirst)
	c, _ := sseBridgeContext()
	require.NotNil(t, svc.newOpenAISSEWSBridge(c, base, body, true))
	for _, tc := range []struct {
		name  string
		alter func(*gin.Context, *Account)
	}{
		{"off", func(_ *gin.Context, a *Account) { a.Extra["openai_apikey_responses_websockets_v2_mode"] = "off" }},
		{"other_bridge", func(_ *gin.Context, a *Account) {
			a.Extra["openai_apikey_responses_websockets_v2_mode"] = "http_bridge"
		}},
		{"ctx_pool", func(_ *gin.Context, a *Account) { a.Extra["openai_apikey_responses_websockets_v2_mode"] = "ctx_pool" }},
		{"passthrough", func(_ *gin.Context, a *Account) {
			a.Extra["openai_apikey_responses_websockets_v2_mode"] = "passthrough"
		}},
		{"force_http", func(_ *gin.Context, a *Account) { a.Extra["openai_ws_force_http"] = true }},
		{"wrong_auth_field", func(_ *gin.Context, a *Account) { a.Type = AccountTypeOAuth }},
		{"ws", func(c *gin.Context, _ *Account) { SetOpenAIClientTransport(c, OpenAIClientTransportWS) }},
		{"no_key", func(c *gin.Context, _ *Account) { c.Set("api_key", nil) }},
		{"no_scope", func(c *gin.Context, _ *Account) { c.Request.Header.Del("session_id") }},
		{"compact", func(c *gin.Context, _ *Account) { c.Request.URL.Path += "/compact" }},
		{"native_compact", func(c *gin.Context, _ *Account) { MarkOpenAINativeCompactionV2(c) }},
		{"prewarm", func(c *gin.Context, _ *Account) {
			c.Request.Header.Set(openAIWSTurnMetadataHeader, `{"request_kind":"prewarm"}`)
		}},
		{"other_endpoint", func(c *gin.Context, _ *Account) { c.Request.URL.Path = "/v1/chat/completions" }},
		{"api_key_lite", func(c *gin.Context, _ *Account) { c.Request.Header.Set(responsesLiteHeader, "true") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := sseBridgeContext()
			a := *base
			a.Extra = maps.Clone(base.Extra)
			tc.alter(c, &a)
			require.Nil(t, svc.newOpenAISSEWSBridge(c, &a, body, true))
		})
	}
	for _, change := range []struct {
		key   string
		value any
	}{
		{"stream", false}, {"background", true}, {"generate", false}, {"prompt", "prompt_id"},
		{"conversation", "conv_1"}, {"input", "one-off"}, {"previous_response_id", "resp_client"},
		{"input.0.type", "compaction_trigger"},
		{"client_metadata", "not-an-object"}, {"client_metadata." + responsesLiteWSMetadataKey, "true"},
	} {
		modified, err := sjson.SetBytes(body, change.key, change.value)
		require.NoError(t, err)
		require.Nil(t, svc.newOpenAISSEWSBridge(c, base, modified, true), change.key)
	}
	c.Request.Header.Del("session_id")
	require.Nil(t, svc.newOpenAISSEWSBridge(c, base, []byte(`{"stream":true,"prompt_cache_key":"shared","input":[{}]}`), true))
	require.NotNil(t, svc.newOpenAISSEWSBridge(c, base, []byte(`{"stream":true,"input":[{}],"client_metadata":{"session_id":"body-only"}}`), true))
	c.Request.Header.Set("thread-id", "thread")
	require.NotNil(t, svc.newOpenAISSEWSBridge(c, base, body, true))
	require.Nil(t, svc.newOpenAISSEWSBridge(c, base, []byte(`{"stream":true,"stream":false,"input":[{}]}`), true))
	require.Nil(t, svc.newOpenAISSEWSBridge(c, base, body, false))
	oauth := wireProfileTestAccount(false)
	oauth.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
	oauth.Extra[openAIQualityGuardEnabledKey] = true
	require.Nil(t, svc.newOpenAISSEWSBridge(c, oauth, body, true))
	ws := &svc.cfg.Gateway.OpenAIWS
	for _, flag := range []*bool{&ws.Enabled, &ws.ModeRouterV2Enabled, &ws.ResponsesWebsocketsV2, &ws.APIKeyEnabled, &ws.ForceHTTP} {
		*flag = !*flag
		require.Nil(t, svc.newOpenAISSEWSBridge(c, base, body, true))
		*flag = !*flag
	}
	require.NoError(t, validateScopedOpenAIOptions([]byte(`{"openai_oauth_responses_websockets_v2_mode":"ws_bridge"}`)))
}

func TestSSEWSBridgeRenewsOldSubscriptionSocketBeforeSending(t *testing.T) {
	svc, _ := newSSEBridgeTestService(t, "")
	account := wireProfileTestAccount(true)
	account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSModeWSBridge
	first := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_a"), sseBridgeCompleted("resp_wrong")}}
	fresh := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_b")}}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{first, fresh}}
	svc.openaiWSPool.setClientDialerForTest(dialer)
	sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
	ap := svc.openaiWSPool.getOrCreateAccountPool(account.ID)
	ap.mu.Lock()
	for _, conn := range ap.conns {
		conn.createdAtNano.Store(time.Now().Add(-59 * time.Minute).UnixNano())
	}
	ap.lastCleanupAt = time.Now()
	ap.mu.Unlock()
	sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext))
	require.Equal(t, 2, dialer.DialCount())
	require.Len(t, first.rawWrites, 1)
	require.Len(t, fresh.rawWrites, 1)
	require.False(t, gjson.GetBytes(fresh.rawWrites[0], "previous_response_id").Exists())
	require.Len(t, gjson.GetBytes(fresh.rawWrites[0], "input").Array(), 3)
}

func TestSSEWSBridgeSessionIsolationAndColdReconnect(t *testing.T) {
	for _, change := range []string{"key", "user", "group", "account", "credential", "thread", "lane", "window", "session", "options", "model", "disconnect"} {
		t.Run(change, func(t *testing.T) {
			svc, account := newSSEBridgeTestService(t, "")
			first := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_a")}}
			other := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_b")}}
			dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{first, other}}
			svc.openaiWSPool.setClientDialerForTest(dialer)
			sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
			c, _ := sseBridgeContext()
			body := sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext)
			switch change {
			case "key":
				c.Set("api_key", &APIKey{ID: 99})
			case "user":
				c.Set("api_key", &APIKey{ID: 5, UserID: 2})
			case "group":
				group := int64(99)
				c.Set("api_key", &APIKey{ID: 5, GroupID: &group})
			case "account":
				account.ID++
			case "credential":
				account.Credentials["api_key"] = "rotated-test"
			case "thread":
				c.Request.Header.Set("thread-id", "other")
			case "lane":
				c.Request.Header.Set(openAIWSTurnMetadataHeader, `{"request_kind":"review"}`)
			case "window":
				c.Request.Header.Set(openAIWSTurnMetadataHeader, `{"context_window_id":"other"}`)
			case "session":
				c.Request.Header.Set("session_id", "other")
			case "options":
				body, _ = sjson.SetBytes(body, "instructions", "changed")
			case "model":
				body, _ = sjson.SetBytes(body, "model", "gpt-5.4")
			case "disconnect":
				svc.openaiWSPool.ClearAccount(account.ID)
			}
			result, err := svc.Forward(context.Background(), c, account, body)
			require.NoError(t, err)
			require.Equal(t, "resp_b", result.ResponseID)
			require.Equal(t, 2, dialer.DialCount())
			require.NotContains(t, other.lastWrite, "previous_response_id")
			require.Len(t, other.lastWrite["input"], 3)
		})
	}
}

func TestSSEWSBridgeReplaysFullOnceOnlyAfterExplicitRejection(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, rejection := range []string{
			`{"type":"error","error":{"code":"previous_response_not_found","message":"cursor gone"}}`,
			`{"type":"error","code":"previous_response_not_found","message":"cursor gone"}`,
			`{"type":"response.failed","response":{"error":{"code":"previous_response_not_found","message":"cursor gone"}}}`,
		} {
			t.Run(fmt.Sprintf("%v/%s", passthrough, gjson.Get(rejection, "type")), func(t *testing.T) {
				svc, account := newSSEBridgeTestService(t, "")
				account.Extra["openai_passthrough"] = passthrough
				svc.cfg.Gateway.StreamKeepaliveInterval = 5
				old := &openAIWSCaptureConn{events: [][]byte{
					sseBridgeCompleted("resp_one"),
					[]byte(`{"type":"response.created","response":{"id":"resp_rejected","model":"not-used"}}`),
					[]byte(rejection),
				}}
				fresh := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_new")}}
				dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{old, fresh}}
				svc.openaiWSPool.setClientDialerForTest(dialer)
				sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
				body := sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext)
				rec := sseBridgeForward(t, svc, account, body)
				require.NotContains(t, rec.Body.String(), "cursor gone")
				require.NotContains(t, rec.Body.String(), "resp_rejected")
				require.Contains(t, rec.Body.String(), "resp_new")
				require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
				require.Equal(t, 2, dialer.DialCount())
				require.Len(t, old.writes, 2)
				require.True(t, old.closed)
				require.Equal(t, "resp_one", old.lastWrite["previous_response_id"])
				require.Len(t, fresh.writes, 1)
				require.NotContains(t, fresh.lastWrite, "previous_response_id")
				require.JSONEq(t, gjson.GetBytes(body, "input").Raw, gjson.GetBytes(fresh.rawWrites[0], "input").Raw)
				metrics := svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge
				require.Equal(t, uint64(1), metrics.Recoveries)
				require.Zero(t, metrics.DeltaRatio)
				require.Equal(t, -int64(len(old.rawWrites[1])), metrics.SavedJSONBytes, "failed delta is overhead")
			})
		}
	}
}

func TestSSEWSBridgeNeverReplaysWorkOrAmbiguousFailures(t *testing.T) {
	lost := []byte(`{"type":"response.failed","response":{"error":{"code":"previous_response_not_found","type":"invalid_request_error","message":"cursor gone"}}}`)
	for _, tc := range []struct {
		name   string
		events [][]byte
	}{
		{"eof", nil},
		{"malformed", [][]byte{[]byte(`{bad`)}},
		{"empty_error_after_tool", [][]byte{[]byte(`{"type":"response.output_item.added","item":{"type":"function_call","name":"tool"}}`), lost}},
		{"metered", [][]byte{[]byte(`{"type":"response.failed","response":{"usage":{"input_tokens":2},"error":{"type":"invalid_request_error","code":"previous_response_not_found"}}}`)}},
		{"total_only", [][]byte{[]byte(`{"type":"response.failed","response":{"usage":{"total_tokens":4},"error":{"type":"invalid_request_error","code":"previous_response_not_found"}}}`)}},
		{"metered_metadata", [][]byte{[]byte(`{"type":"response.in_progress","response":{"usage":{"input_tokens":7}}}`), lost}},
		{"terminal_has_tool", [][]byte{[]byte(`{"type":"response.failed","response":{"output":[{"type":"function_call","name":"tool"}],"error":{"type":"invalid_request_error","code":"previous_response_not_found"}}}`)}},
		{"answer", [][]byte{[]byte(`{"type":"response.output_text.delta","delta":"hello"}`), lost}},
		{"mismatched_response", [][]byte{[]byte(`{"type":"response.created","response":{"id":"resp_expected"}}`), sseBridgeCompleted("resp_wrong")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, account := newSSEBridgeTestService(t, "")
			conn := &openAIWSCaptureConn{events: append([][]byte{sseBridgeCompleted("resp_one")}, tc.events...)}
			dialer := &openAIWSCaptureDialer{conn: conn}
			svc.openaiWSPool.setClientDialerForTest(dialer)
			sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
			c, _ := sseBridgeContext()
			_, err := svc.Forward(context.Background(), c, account, sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext))
			require.Error(t, err)
			var failover *UpstreamFailoverError
			if errors.As(err, &failover) {
				require.False(t, failover.ShouldRetryNextAccount())
				require.False(t, failover.RetryableOnSameAccount)
			}
			require.Zero(t, svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge.Recoveries)
			require.Equal(t, 1, dialer.DialCount())
			require.Len(t, conn.writes, 2)
			require.True(t, conn.closed)
			require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
		})
	}
}

func TestSSEWSBridgeFailedRecoveryDoesNotRecurseOrSwitchAccounts(t *testing.T) {
	svc, account := newSSEBridgeTestService(t, "")
	lost := []byte(`{"type":"response.failed","response":{"error":{"code":"previous_response_not_found","message":"cursor gone"}}}`)
	old := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_a"), lost}}
	fresh := &openAIWSCaptureConn{events: [][]byte{lost}}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{old, fresh}}
	svc.openaiWSPool.setClientDialerForTest(dialer)
	sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
	c, _ := sseBridgeContext()
	_, err := svc.Forward(context.Background(), c, account, sseBridgeBody(sseBridgeFirst, sseBridgeReply, sseBridgeNext))
	require.Error(t, err)
	var failover *UpstreamFailoverError
	if errors.As(err, &failover) {
		require.False(t, failover.ShouldRetryNextAccount())
		require.False(t, failover.RetryableOnSameAccount)
	}
	require.Equal(t, 2, dialer.DialCount())
	require.Len(t, old.writes, 2)
	require.Len(t, fresh.writes, 1)
	require.Len(t, fresh.lastWrite["input"], 3)
	require.NotContains(t, fresh.lastWrite, "previous_response_id")
	require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
}

func TestSSEWSBridgeRejectedHandshakeDoesNotBypassPolicy(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			t.Cleanup(server.Close)
			svc, account := newSSEBridgeTestService(t, server.URL)
			c, rec := sseBridgeContext()
			_, err := svc.Forward(context.Background(), c, account, sseBridgeBody(sseBridgeFirst))
			require.Error(t, err)
			require.Equal(t, status, rec.Code)
			require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
			require.Zero(t, svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge.HTTPFallbacks)
		})
	}
}

type sseBridgeGatedConn struct {
	*openAIWSCaptureConn
	entered chan struct{}
	resume  chan struct{}
}

func (g *sseBridgeGatedConn) ReadMessage(ctx context.Context) ([]byte, error) {
	g.mu.Lock()
	second := len(g.writes) == 2
	g.mu.Unlock()
	if second {
		close(g.entered)
		select {
		case <-g.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.openAIWSCaptureConn.ReadMessage(ctx)
}

func TestSSEWSBridgeAtCapacityChecksQueuedBranchAgainstLatestTurn(t *testing.T) {
	svc, account := newSSEBridgeTestService(t, "")
	svc.cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = 4
	svc.cfg.Gateway.OpenAIWS.QueueLimitPerConn = 1
	conn := &sseBridgeGatedConn{
		openAIWSCaptureConn: &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_a"), sseBridgeCompleted("resp_b"), sseBridgeCompleted("resp_c")}},
		entered:             make(chan struct{}), resume: make(chan struct{}),
	}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{conn}}
	svc.openaiWSPool.setClientDialerForTest(dialer)
	sseBridgeForward(t, svc, account, sseBridgeBody(sseBridgeFirst))
	first, _ := sseBridgeContext()
	second, _ := sseBridgeContext()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 2)
	branch := func(c *gin.Context, text string) {
		_, err := svc.Forward(ctx, c, account, sseBridgeBody(sseBridgeFirst, sseBridgeReply, text))
		done <- err
	}
	go branch(first, sseBridgeNext)
	select {
	case <-conn.entered:
	case <-ctx.Done():
		t.Fatal("second turn did not reach the socket")
	}
	go branch(second, `{"role":"user","content":"branch"}`)
	require.Eventually(t, func() bool {
		_, waiters, _ := svc.openaiWSPool.AccountPoolLoad(account.ID)
		return waiters == 1
	}, time.Second, time.Millisecond)
	third, rec := sseBridgeContext()
	_, err := svc.Forward(ctx, third, account, sseBridgeBody(sseBridgeFirst))
	require.ErrorIs(t, err, ErrOpenAIWSLocalCapacity)
	require.True(t, IsOpsRequestScopedError(third))
	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	require.NotEmpty(t, rec.Header().Get("Retry-After"))
	require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
	close(conn.resume)
	for range 2 {
		require.NoError(t, <-done)
	}
	require.Equal(t, 1, dialer.DialCount())
	require.Len(t, conn.writes, 3)
	require.Equal(t, "resp_a", conn.writes[1]["previous_response_id"])
	require.NotContains(t, conn.writes[2], "previous_response_id")
	require.Len(t, conn.writes[2]["input"], 3)
	require.Equal(t, "branch", gjson.GetBytes(conn.rawWrites[2], "input.2.content").String())
	require.Positive(t, svc.SnapshotOpenAIWSPoolMetrics().AcquireQueueWaitTotal)
}

func TestSSEWSBridgeMissingOrPartialOutputsNeverCommitCursor(t *testing.T) {
	for _, sample := range []struct {
		name   string
		events []string
	}{
		{"no_output", []string{`{"type":"response.completed","response":{"id":"resp_1"}}`}},
		{"bad_id", []string{`{"type":"response.completed","response":{"id":"msg_a","output":[` + sseBridgeReply + `]}}`}},
		{"failed", []string{`{"type":"response.completed","response":{"id":"resp_1","status":"failed","output":[` + sseBridgeReply + `]}}`}},
		{"missing_done", []string{
			`{"type":"response.output_item.done","output_index":0,"item":` + sseBridgeReply + `}`,
			`{"type":"response.output_item.added","output_index":1,"item":{"type":"function_call"}}`,
			`{"type":"response.completed","response":{"id":"resp_1"}}`,
		}},
		{"conflict", []string{
			`{"type":"response.output_item.done","output_index":0,"item":` + sseBridgeReply + `}`,
			`{"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","role":"assistant","content":"changed"}]}}`,
		}},
	} {
		t.Run(sample.name, func(t *testing.T) {
			cursor := openAISSEWSCursor{inputCount: 1}
			for _, event := range sample.events {
				cursor.observeOutput(gjson.Get(event, "type").Str, []byte(event))
			}
			require.Empty(t, cursor.responseID)
		})
	}
}

func TestSSEWSBridgePreWriteFallbackKeepsOriginalHTTPBody(t *testing.T) {
	for _, reason := range []string{"handshake", "frame_too_large"} {
		t.Run(reason, func(t *testing.T) {
			server := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(server.Close)
			svc, account := newSSEBridgeTestService(t, server.URL)
			dialer := &openAIWSCaptureDialer{conn: &openAIWSCaptureConn{}, handshake: http.Header{}}
			if reason == "frame_too_large" {
				dialer.handshake.Set(openAIWSMaxMessageBytesHeader, "100")
				svc.openaiWSPool.setClientDialerForTest(dialer)
			}
			c, _ := sseBridgeContext()
			body := sseBridgeBody(sseBridgeFirst)
			res, err := svc.Forward(context.Background(), c, account, body)
			require.NoError(t, err)
			require.Equal(t, "resp_http", res.ResponseID)
			require.Equal(t, RequestTypeStream, res.UpstreamRequestType)
			require.Empty(t, dialer.conn.writes)
			up := sseBridgeHTTP(t, svc)
			require.NotNil(t, up.lastReq)
			require.JSONEq(t, "["+sseBridgeFirst+"]", gjson.GetBytes(up.lastBody, "input").Raw)
			require.False(t, gjson.GetBytes(up.lastBody, "previous_response_id").Exists())
			require.False(t, gjson.GetBytes(up.lastBody, "type").Exists())
			require.Equal(t, "sse_ws_fallback_"+reason, c.GetString("openai_ws_transport_reason"))
			require.Equal(t, uint64(1), svc.SnapshotOpenAIWSPerformanceMetrics().SSEBridge.HTTPFallbacks)
		})
	}
}

func TestSSEWSBridgeHistoryIsAnExactPrefix(t *testing.T) {
	const original = `{"type":"message","role":"user","content":[{"type":"input_text","text":"a <b> & c"},{"type":"input_image","image_url":"data:image/png;base64,AAAA"}]}`
	const encrypted = `{"type":"reasoning","encrypted_content":"cipher-a","summary":[]}`
	const call = `{"type":"function_call","call_id":"call_1","name":"tool","arguments":"{\"n\":1}"}`
	const result = `{"type":"function_call_output","call_id":"call_1","output":"ok"}`
	c, _ := sseBridgeContext()
	account := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	build := func(prev *openAISSEWSCursor, items ...string) openAISSEWSFrame {
		t.Helper()
		body := sseBridgeBody(items...)
		payload, err := openAISSEWSRequest(body)
		require.NoError(t, err)
		payload["type"] = "response.create"
		frame, err := makeOpenAISSEWSFrame(c, account, payload, []byte(parseRawJSONView(body).Get("input").Raw), "", prev)
		require.NoError(t, err)
		return frame
	}
	first := build(nil, original)
	first.next.observeOutput("response.completed", []byte(`{"response":{"id":"resp_1","output":[`+encrypted+`,`+call+`]}}`))
	second := build(&first.next, original, encrypted, call, result)
	require.Equal(t, "delta", second.reason)
	require.Equal(t, len(build(nil, original, encrypted, call, result).data), second.fullBytes)
	require.JSONEq(t, "["+result+"]", gjson.GetBytes(second.data, "input").Raw)
	second.next.observeOutput("response.completed", sseBridgeCompleted("resp_2"))
	third := build(&second.next, original, encrypted, call, result, sseBridgeReply, sseBridgeNext)
	require.Equal(t, "resp_2", gjson.GetBytes(third.data, "previous_response_id").Str)
	require.JSONEq(t, "["+sseBridgeNext+"]", gjson.GetBytes(third.data, "input").Raw)
	for name, items := range map[string][]string{
		"image_changed":       {strings.Replace(original, "AAAA", "BBBB", 1), encrypted, call, result},
		"encrypted_changed":   {original, strings.Replace(encrypted, "cipher-a", "cipher-b", 1), call, result},
		"call_id_changed":     {original, encrypted, strings.Replace(call, "call_1", "call_2", 1), result},
		"arguments_changed":   {original, encrypted, strings.Replace(call, `:1}`, `:2}`, 1), result},
		"result_changed_id":   {original, encrypted, call, strings.Replace(result, "call_1", "call_2", 1)},
		"result_changed_type": {original, encrypted, call, strings.Replace(result, "function_call", "custom_tool_call", 1)},
		"result_missing":      {original, encrypted, call, sseBridgeNext},
		"result_duplicate":    {original, encrypted, call, result, result},
		"response_missing":    {original, result},
		"compacted":           {`{"type":"compaction","encrypted_content":"new"}`, sseBridgeNext},
		"compaction_boundary": {original, encrypted, call, `{"type":"compaction","encrypted_content":"new"}`},
		"no_suffix":           {original, encrypted, call},
	} {
		t.Run(name, func(t *testing.T) {
			changed := build(&first.next, items...)
			require.NotEqual(t, "delta", changed.reason)
			require.False(t, gjson.GetBytes(changed.data, "previous_response_id").Exists())
			require.JSONEq(t, "["+strings.Join(items, ",")+"]", gjson.GetBytes(changed.data, "input").Raw)
		})
	}
}

func TestSSEWSBridgeCanceledReadReleasesSlot(t *testing.T) {
	svc, account := newSSEBridgeTestService(t, "")
	conn := &openAIWSCaptureConn{events: [][]byte{sseBridgeCompleted("resp_1")}, readDelays: []time.Duration{time.Minute}}
	dialer := &openAIWSCaptureDialer{conn: conn}
	svc.openaiWSPool.setClientDialerForTest(dialer)
	c, _ := sseBridgeContext()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := svc.Forward(ctx, c, account, sseBridgeBody(sseBridgeFirst))
		done <- err
	}()
	require.Eventually(t, func() bool {
		conn.mu.Lock()
		defer conn.mu.Unlock()
		return len(conn.writes) == 1
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not stop websocket read")
	}
	inflight, waiting, sockets := svc.openaiWSPool.AccountPoolLoad(account.ID)
	require.Zero(t, inflight+waiting+sockets)
	require.Nil(t, sseBridgeHTTP(t, svc).lastReq)
}
