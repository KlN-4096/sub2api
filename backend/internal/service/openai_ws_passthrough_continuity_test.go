//go:build unit

package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestWSAdmissionBusyKeepsCommittedWindow(t *testing.T) {
	for _, mode := range []string{OpenAIWSIngressModeCtxPool, OpenAIWSIngressModeHTTPBridge} {
		t.Run(mode, func(t *testing.T) {
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
			svc := newPassthroughLifecycleService(cfg, newStagedPassthroughConn())
			account := passthroughLifecycleAccount()
			account.Extra["openai_apikey_responses_websockets_v2_mode"] = mode
			capture := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_seed","output":[]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp_retry","output":[]}}`),
			}}
			pool := newOpenAIWSConnPool(cfg)
			defer pool.Close()
			pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: capture})
			svc.openaiWSPool = pool
			httpUp := &httpUpstreamRecorder{responses: []*http.Response{
				{StatusCode: 200, Header: make(http.Header), Body: controlCompletion("resp_seed")},
				{StatusCode: 200, Header: make(http.Header), Body: controlCompletion("resp_retry")},
			}}
			svc.httpUpstream = httpUp
			var attempts, rejected int
			server, done := startPassthroughLifecycleServerWithHooks(t, t.Context(), svc, account, func(*gin.Context) *OpenAIWSIngressHooks {
				return &OpenAIWSIngressHooks{
					BeforeTurn: func(_ int) error {
						attempts++
						if attempts == 2 {
							return NewOpenAIWSClientCloseError(coderws.StatusTryAgainLater, "busy", ErrOpenAIWSLocalCapacity)
						}
						return nil
					},
					AfterTurn: func(_ int, result *OpenAIForwardResult, err error) {
						if result == nil && errors.Is(err, ErrOpenAIWSLocalCapacity) {
							rejected++
						}
					},
				}
			})
			defer server.Close()
			conn := dialPassthroughLifecycleClientWithPayload(t, server, `{"type":"response.create","model":"gpt-5.1","input":"seed","client_metadata":{"x-codex-window-id":"a"}}`)
			defer func() { _ = conn.CloseNow() }()
			read := func() gjson.Result {
				t.Helper()
				frame, err := readPassthroughLifecycleFrame(t, conn, 2*time.Second)
				require.NoError(t, err)
				return gjson.ParseBytes(frame)
			}
			require.Equal(t, "resp_seed", read().Get("response.id").String())
			require.NoError(t, conn.Write(t.Context(), coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.2","input":"denied","client_metadata":{"x-codex-window-id":"b"}}`)))
			require.EqualValues(t, 429, read().Get("status").Int())
			require.NoError(t, conn.Write(t.Context(), coderws.MessageText, []byte(`{"type":"response.create","previous_response_id":"resp_seed","input":"retry"}`)))
			require.Equal(t, "resp_retry", read().Get("response.id").String())
			_ = conn.Close(coderws.StatusNormalClosure, "done")
			require.NoError(t, <-done)
			require.Equal(t, 3, attempts)
			require.Equal(t, 1, rejected)
			if mode == OpenAIWSIngressModeCtxPool {
				require.Len(t, capture.writes, 2)
				require.Equal(t, "resp_seed", capture.writes[1]["previous_response_id"])
				require.Equal(t, "gpt-5.1", capture.writes[1]["model"])
			} else {
				require.Len(t, httpUp.bodies, 2)
				require.Contains(t, string(httpUp.bodies[1]), "seed")
				require.NotContains(t, string(httpUp.bodies[1]), "denied")
				require.Equal(t, "gpt-5.1", gjson.GetBytes(httpUp.bodies[1], "model").String())
			}
		})
	}
}

func TestWSPassthroughInputHistoryIsScopedAndBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
		c.Set("api_key", &APIKey{ID: 1})
		var h openAIWSInputHistory
		frame := []byte(`{"input":[{"role":"user","content":"test"}]}`)
		require.Equal(t, "full_initial", h.classify(c, 42, 1, frame))
		require.Equal(t, "full_unlinked", h.classify(c, 42, 2, frame))
		c.Request.Header.Set(openAIWSThreadIDHeader, "first")
		require.Equal(t, "warmup", h.classify(c, 42, 1, []byte(`{"generate":false,"input":[]}`)))
		require.Equal(t, "no_input", h.classify(c, 42, 1, []byte(`{"input":[]}`)))
		require.Equal(t, "delta", h.classify(c, 42, 2, []byte(`{"previous_response_id":"resp_1","input":"next"}`)))
		require.Equal(t, "full_initial", h.classify(c, 42, 1, frame))
		require.Equal(t, "full_repeat", h.classify(c, 42, 1, frame))
		require.Equal(t, "full_unlinked", h.classify(c, 42, 2, []byte(`{"input":"other"}`)))
		require.Equal(t, "full_initial", h.classify(c, 43, 1, frame))
		c.Set("api_key", &APIKey{ID: 2})
		require.Equal(t, "full_initial", h.classify(c, 42, 1, frame))
		c.Request.Header.Set(openAIWSThreadIDHeader, "second")
		require.Equal(t, "full_initial", h.classify(c, 42, 1, frame))
		time.Sleep(openAIWSInputHistoryTTL)
		require.Equal(t, "full_initial", h.classify(c, 42, 1, frame))
		for i := range openAIWSInputHistoryMax + 1 {
			h.repeated(openAIWSInputFingerprint{account: int64(i)})
		}
		require.Len(t, h.seen, openAIWSInputHistoryMax)
	})
}

func TestWSPassthroughBusyTurnKeepsParent(t *testing.T) {
	upstream := newStagedPassthroughConn()
	svc := newPassthroughLifecycleService(passthroughLifecycleConfig(), upstream)
	var attempts, released, completed atomic.Int32
	server, _ := startPassthroughLifecycleServerWithHooks(t, t.Context(), svc, passthroughLifecycleAccount(), func(*gin.Context) *OpenAIWSIngressHooks {
		return &OpenAIWSIngressHooks{
			BeforeTurn: func(turn int) error {
				if turn > 1 && attempts.Add(1) == 1 {
					return NewOpenAIWSClientCloseError(coderws.StatusTryAgainLater, "account is busy", ErrOpenAIWSLocalCapacity)
				}
				return nil
			},
			AfterTurn: func(_ int, result *OpenAIForwardResult, err error) {
				if errors.Is(err, ErrOpenAIWSLocalCapacity) && result == nil {
					released.Add(1)
				} else if err == nil && result != nil {
					completed.Add(1)
				}
			},
		}
	})
	defer server.Close()
	conn := dialPassthroughLifecycleClient(t, server)
	defer func() { _ = conn.CloseNow() }()
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	upstream.Send(`{"type":"response.completed","response":{"id":"resp_seed"}}`)
	_, err := readPassthroughLifecycleFrame(t, conn, time.Second)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	send := func(input string) {
		t.Helper()
		require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_seed","input":"`+input+`"}`)))
	}
	send("rejected")
	frame, err := readPassthroughLifecycleFrame(t, conn, time.Second)
	require.NoError(t, err, "locally rejected turn must not close the connection")
	require.Equal(t, int64(429), gjson.GetBytes(frame, "status").Int())
	require.NotEmpty(t, gjson.GetBytes(frame, "headers.retry-after").String())
	require.Empty(t, upstream.writes)
	send("retry")
	request := requirePassthroughUpstreamWrite(t, upstream, time.Second)
	require.Equal(t, "resp_seed", gjson.GetBytes(request, "previous_response_id").String())
	require.Contains(t, string(request), "retry")
	upstream.Send(`{"type":"response.completed","response":{"id":"resp_retry"}}`)
	frame, err = readPassthroughLifecycleFrame(t, conn, time.Second)
	require.NoError(t, err)
	require.Equal(t, "resp_retry", gjson.GetBytes(frame, "response.id").String())
	require.EqualValues(t, 1, released.Load())
	require.EqualValues(t, 2, completed.Load())
}

func TestWSPassthroughReasoningProgressHasBoundedIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &openAIWSPassthroughFirstOutputFrameConn{
			inner: newStagedPassthroughConn(),
			resolveDeadline: func([]byte) openAIWSPassthroughFirstOutputDeadline {
				return openAIWSPassthroughFirstOutputDeadline{timeout: time.Minute}
			},
			activeReadTimeout: 15 * time.Minute,
			deadlineChanged:   make(chan struct{}, 1),
		}
		require.NoError(t, conn.WriteFrame(t.Context(), coderws.MessageText, []byte(`{"type":"response.create"}`)))
		conn.observeUpstreamActivity(coderws.MessageText, []byte(`{"type":"response.output_item.added","item":{"type":"reasoning"}}`))
		start := time.Now()
		time.Sleep(40 * time.Second)
		conn.observeUpstreamActivity(coderws.MessageText, []byte(`{"type":"response.in_progress"}`))
		conn.observeUpstreamActivity(coderws.MessageText, []byte(`{"type":"response.interrupt.failed","response_id":"resp_old"}`))
		_, _, err := conn.ReadFrame(t.Context())
		require.ErrorIs(t, err, errOpenAIWSPassthroughFirstOutputTimeout)
		require.Equal(t, 5*time.Minute, time.Since(start))
	})
}

func TestWSPassthroughToolProgressAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &openAIWSPassthroughFirstOutputFrameConn{
			inner: newStagedPassthroughConn(),
			resolveDeadline: func([]byte) openAIWSPassthroughFirstOutputDeadline {
				return openAIWSPassthroughFirstOutputDeadline{timeout: time.Minute}
			},
			activeReadTimeout: 2 * time.Minute,
		}
		start := func() {
			t.Helper()
			require.NoError(t, conn.WriteFrame(t.Context(), coderws.MessageText, []byte(`{"type":"response.create"}`)))
		}
		event := func(payload string) { conn.observeUpstreamActivity(coderws.MessageText, []byte(payload)) }
		start()
		time.Sleep(40 * time.Second)
		event(`{"type":"response.output_item.added","item":{"type":"web_search_call"}}`)
		time.Sleep(100 * time.Second)
		event(`{"type":"response.web_search_call.searching"}`)
		require.Equal(t, time.Now(), conn.deadlineState().deadline.startedAt)
		require.Equal(t, 2*time.Minute, conn.deadlineState().deadline.timeout)
		event(`{"type":"response.completed","response":{"id":"resp_search"}}`)
		require.False(t, conn.deadlineState().armed)
		start()
		ordinary := time.Now()
		time.Sleep(30 * time.Second)
		event(`{"type":"response.output_text.delta","delta":""}`)
		event(`{"type":"response.output_item.added","item":{"type":"message"}}`)
		_, _, err := conn.ReadFrame(t.Context())
		require.ErrorIs(t, err, errOpenAIWSPassthroughFirstOutputTimeout)
		require.Equal(t, time.Minute, time.Since(ordinary))
		start()
		event(`{"type":"response.output_text.delta","delta":"start"}`)
		active := time.Now()
		time.Sleep(time.Minute)
		event(`{"type":"response.in_progress"}`)
		event(`{"type":"codex.rate_limits"}`)
		_, _, err = conn.ReadFrame(t.Context())
		require.ErrorIs(t, err, errOpenAIWSPassthroughActiveTurnTimeout)
		require.Equal(t, 2*time.Minute, time.Since(active))
	})
}

func TestWSPassthroughInterruptAckAcrossTurns(t *testing.T) {
	upstream := newStagedPassthroughConn()
	svc := newPassthroughLifecycleService(passthroughLifecycleConfig(), upstream)
	var ids []string
	server, done := startPassthroughLifecycleServerWithHooks(t, t.Context(), svc, passthroughLifecycleAccount(), func(*gin.Context) *OpenAIWSIngressHooks {
		return &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) {
			if result != nil {
				ids = append(ids, result.RequestID)
			}
		}}
	})
	defer server.Close()
	conn := dialPassthroughLifecycleClient(t, server)
	defer func() { _ = conn.CloseNow() }()
	relay := func(event string) {
		t.Helper()
		upstream.Send(event)
		got, err := readPassthroughLifecycleFrame(t, conn, time.Second)
		require.NoError(t, err)
		require.JSONEq(t, event, string(got))
	}
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	relay(`{"type":"response.created","response":{"id":"resp_old"}}`)
	interrupt := `{"type":"response.interrupt","response_id":"resp_old","mode":"discard_partial_items"}`
	require.NoError(t, conn.Write(t.Context(), coderws.MessageText, []byte(interrupt)))
	require.JSONEq(t, interrupt, string(requirePassthroughUpstreamWrite(t, upstream, time.Second)))
	relay(`{"type":"response.incomplete","response":{"id":"resp_old","incomplete_details":{"reason":"interrupted"}}}`)
	relay(`{"type":"response.interrupt.accepted","response_id":"resp_old"}`)
	require.NoError(t, conn.Write(t.Context(), coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":"next"}`)))
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	relay(`{"type":"response.interrupt.failed","response_id":"resp_old"}`)
	relay(`{"type":"response.created","response":{"id":"resp_new"}}`)
	relay(`{"type":"response.completed","response":{"id":"resp_new"}}`)
	_ = conn.Close(coderws.StatusNormalClosure, "done")
	require.NoError(t, <-done)
	require.Equal(t, []string{"resp_old", "resp_new"}, ids)
}

func TestWSPassthroughCapacityHints(t *testing.T) {
	event := []byte(`{"type":"error","error":{"code":"server_is_overloaded"},"headers":{"Retry-After-Ms":"2800","private":"not-for-synthesis"}}`)
	got := openAIWSClientCapacityEvent(event)
	require.Equal(t, "2800", gjson.GetBytes(got, "error.headers.retry-after-ms").String())
	require.Equal(t, "server_is_overloaded", gjson.GetBytes(got, "error.code").String())
	synthesized := buildOpenAIWSHTTPBridgeFailedEvent("resp_shed", "gpt-5", 100, event, "overload")
	require.Equal(t, "2800", gjson.GetBytes(synthesized, "response.error.headers.retry-after-ms").String())
	require.NotContains(t, string(synthesized), "private")
	require.Equal(t, synthesized, openAIWSClientCapacityEvent(synthesized))
	invalid := []byte(`{"type":"response.failed","response":{"error":{"code":"server_is_overloaded","headers":{"retry-after":"-2"}}}}`)
	fallback := openAIWSClientCapacityEvent(invalid)
	require.Equal(t, "server_error", gjson.GetBytes(fallback, "response.error.code").String())
	require.False(t, gjson.GetBytes(fallback, "response.error.headers.retry-after").Exists())
	quota := []byte(`{"type":"error","error":{"code":"rate_limit_exceeded","headers":{"retry-after":"3600"}}}`)
	require.Equal(t, quota, openAIWSClientCapacityEvent(quota))
}

func TestWSPassthroughDeltaToolAndTextTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		timing := openAIWSOutputTiming{startedAt: time.Now()}
		timing.observe([]byte(`{"delta":""}`), "response.output_text.delta")
		require.Nil(t, timing.deltaMs)
		time.Sleep(20 * time.Millisecond)
		timing.observe([]byte(`{"delta":"reasoning"}`), "response.reasoning_summary_text.delta")
		require.Nil(t, timing.answer.ms)
		time.Sleep(30 * time.Millisecond)
		timing.observe([]byte(`{"delta":"arg"}`), "response.function_call_arguments.delta")
		require.Nil(t, timing.textMs)
		time.Sleep(40 * time.Millisecond)
		timing.observe([]byte(`{"delta":"visible"}`), "response.output_text.delta")
		require.Equal(t, 20, *timing.deltaMs)
		require.Equal(t, 50, *timing.answer.ms)
		require.Equal(t, 90, *timing.textMs)
	})
}

func TestWSPassthroughTimingSeparatesAnswerFromReasoning(t *testing.T) {
	upstream := newStagedPassthroughConn()
	svc := newPassthroughLifecycleService(passthroughLifecycleConfig(), upstream)
	results := make(chan *OpenAIForwardResult, 2)
	server, _ := startPassthroughLifecycleServerWithHooks(t, t.Context(), svc, passthroughLifecycleAccount(), func(*gin.Context) *OpenAIWSIngressHooks {
		return &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) {
			if result != nil {
				results <- result
			}
		}}
	})
	defer server.Close()
	conn := dialPassthroughLifecycleClient(t, server)
	defer func() { _ = conn.CloseNow() }()
	relay := func(event string) {
		t.Helper()
		upstream.Send(event)
		_, err := readPassthroughLifecycleFrame(t, conn, time.Second)
		require.NoError(t, err)
	}
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	relay(`{"type":"codex.rate_limits"}`)
	relay(`{"type":"response.created","response":{"id":"resp_first"}}`)
	relay(`{"type":"response.reasoning_summary_text.delta","delta":"reasoning"}`)
	time.Sleep(30 * time.Millisecond)
	relay(`{"type":"response.output_text.delta","delta":"answer"}`)
	relay(`{"type":"response.completed","response":{"id":"resp_first"}}`)
	first := <-results
	require.NotNil(t, first.FirstTokenMs)
	require.NotNil(t, first.FirstAnswerMs)
	require.GreaterOrEqual(t, *first.FirstAnswerMs-*first.FirstTokenMs, 25)
	require.NoError(t, conn.Write(t.Context(), coderws.MessageText, []byte(`{"type":"response.create","previous_response_id":"resp_first","model":"gpt-5.1"}`)))
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	relay(`{"type":"response.created","response":{"id":"resp_second"}}`)
	relay(`{"type":"response.output_text.delta","delta":"buffered"}`)
	relay(`{"type":"response.metadata","metadata":{"type":"safety_buffering"}}`)
	relay(`{"type":"response.completed","response":{"id":"resp_second"}}`)
	require.Nil(t, (<-results).FirstAnswerMs)
}
