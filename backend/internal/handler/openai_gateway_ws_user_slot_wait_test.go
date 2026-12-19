package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// newOpenAIWSUserSlotTestServer starts a WebSocket gateway in front of one
// upstream account. userSlotFree decides every user slot acquisition attempt;
// the account slot is always free. The returned counter reports how many
// messages reached the upstream.
func newOpenAIWSUserSlotTestServer(t *testing.T, userSlotFree func(attempt int32) bool) (string, *atomic.Int32) {
	return newOpenAIWSSlotTestServer(t, userSlotFree, func(int32) bool { return true }, nil)
}

func newOpenAIWSSlotTestServer(t *testing.T, userSlotFree, accountSlotFree func(int32) bool, bridge service.HTTPUpstream) (string, *atomic.Int32) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	var upstreamMessages atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		for {
			_, _, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			turn := upstreamMessages.Add(1)
			completed := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_slot_wait_%d","model":"gpt-5.1","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}`, turn)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(completed)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)

	groupID := int64(4301)
	accounts := []service.Account{{
		ID:          9951,
		Name:        "openai-ws-slot-wait",
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 5,
		Priority:    1,
		Credentials: map[string]any{
			"api_key":  "sk-slot-wait",
			"base_url": upstream.URL,
		},
		Extra: map[string]any{
			"openai_apikey_responses_websockets_v2_enabled": true,
			"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
		},
	}}

	if bridge != nil {
		accounts[0].Extra["openai_apikey_responses_websockets_v2_mode"] = service.OpenAIWSIngressModeHTTPBridge
	}
	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3
	cfg.Gateway.Scheduling.FallbackMaxWaiting = 3
	cfg.Gateway.Scheduling.FallbackWaitTimeout = 2 * time.Second
	cfg.Gateway.Scheduling.StickySessionMaxWaiting = 3
	cfg.Gateway.Scheduling.StickySessionWaitTimeout = 2 * time.Second

	accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: accounts}
	rateLimitSvc := service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
	billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCacheSvc.Stop)
	var userAttempts, accountAttempts atomic.Int32
	cache := &concurrencyCacheMock{
		acquireUserSlotFn: func(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
			return userSlotFree(userAttempts.Add(1)), nil
		},
		acquireAccountSlotFn: func(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
			return accountSlotFree(accountAttempts.Add(1)), nil
		},
	}
	concurrency := service.NewConcurrencyService(cache)
	gatewaySvc := service.NewOpenAIGatewayService(
		accountRepo, nil, nil, nil, nil, nil, nil, cfg, nil, concurrency,
		service.NewBillingService(cfg, nil), rateLimitSvc, billingCacheSvc, bridge,
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
	)
	h := &OpenAIGatewayHandler{
		cfg:                 cfg,
		gatewayService:      gatewaySvc,
		billingCacheService: billingCacheSvc,
		apiKeyService:       &service.APIKeyService{},
		concurrencyHelper:   NewConcurrencyHelper(concurrency, SSEPingFormatNone, time.Second),
		maxAccountSwitches:  1,
	}

	apiKey := &service.APIKey{
		ID:      1951,
		GroupID: &groupID,
		User:    &service.User{ID: 1851, Status: service.StatusActive},
		Group:   &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
	}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 1})
		c.Next()
	})
	router.GET("/openai/v1/responses", h.ResponsesWebSocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	return "ws" + strings.TrimPrefix(server.URL, "http") + "/openai/v1/responses", &upstreamMessages
}

func dialOpenAIWSUserSlotTestClient(t *testing.T, url string) *coderws.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, url, &coderws.DialOptions{CompressionMode: coderws.CompressionContextTakeover})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func writeOpenAIWSUserSlotTestMessage(t *testing.T, conn *coderws.Conn, message string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(message)))
}

func readOpenAIWSUserSlotTestEvent(conn *coderws.Conn) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, event, err := conn.Read(ctx)
	return event, err
}

func TestOpenAIResponsesWebSocket_WaitsForUserSlotOnEveryTurn(t *testing.T) {
	// Attempts 1-2 find the user at the limit, attempt 3 admits the first turn.
	// The second turn re-acquires its slot: attempt 4 is busy, attempt 5 admits it.
	url, upstreamMessages := newOpenAIWSUserSlotTestServer(t, func(attempt int32) bool {
		return attempt == 3 || attempt >= 5
	})
	conn := dialOpenAIWSUserSlotTestClient(t, url)

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err, "a busy user slot must queue the turn instead of closing the connection")
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	require.Equal(t, "resp_slot_wait_1", gjson.GetBytes(event, "response.id").String())

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_slot_wait_1","input":[{"role":"user","content":"second"}]}`)
	event, err = readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err, "a later turn must also queue for its slot on the same connection")
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	require.Equal(t, "resp_slot_wait_2", gjson.GetBytes(event, "response.id").String())

	require.Equal(t, int32(2), upstreamMessages.Load())
}

func TestOpenAIResponsesWebSocket_AccountSlotTransientBusy(t *testing.T) {
	for _, busy := range []int32{1, 2} {
		t.Run(fmt.Sprint(busy), func(t *testing.T) {
			var attempts atomic.Int32
			url, messages := newOpenAIWSSlotTestServer(t, func(int32) bool { return true }, func(n int32) bool {
				attempts.Store(n)
				if busy == 1 {
					return n > 2
				}
				return n != busy
			}, nil)
			conn := dialOpenAIWSUserSlotTestClient(t, url)
			for _, frame := range []string{
				`{"type":"response.create","model":"gpt-5.1","input":"first"}`,
				`{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_slot_wait_1","input":"second"}`,
			} {
				writeOpenAIWSUserSlotTestMessage(t, conn, frame)
				event, err := readOpenAIWSUserSlotTestEvent(conn)
				require.NoError(t, err)
				require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
			}
			require.Equal(t, int32(2), messages.Load())
			require.GreaterOrEqual(t, attempts.Load(), int32(3))
		})
	}
}

func TestWSAccountSlotBridgeDisconnect(t *testing.T) {
	up := &wsReplayFailoverUpstream{calls: map[int64]int{}, bodies: map[int64][][]byte{}}
	var attempts atomic.Int32
	url, _ := newOpenAIWSSlotTestServer(t, func(int32) bool { return true }, func(n int32) bool {
		attempts.Store(n)
		return n == 1
	}, up)
	conn := dialOpenAIWSUserSlotTestClient(t, url)
	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":"seed"}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	require.Equal(t, "resp_f1_replayed", gjson.GetBytes(event, "response.id").String())
	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_f1_replayed","input":"next"}`)
	require.Eventually(t, func() bool { return attempts.Load() >= 3 }, time.Second, 10*time.Millisecond)
	require.NoError(t, conn.CloseNow())
	before := attempts.Load()
	require.Never(t, func() bool { return attempts.Load() > before }, 450*time.Millisecond, 10*time.Millisecond)
	up.mu.Lock()
	defer up.mu.Unlock()
	require.Equal(t, 1, up.calls[9951])
}

func TestWSAccountSlotBridgeDisconnectDuringFirstUserWait(t *testing.T) {
	up := &wsReplayFailoverUpstream{calls: map[int64]int{}, bodies: map[int64][][]byte{}}
	var attempts atomic.Int32
	url, _ := newOpenAIWSSlotTestServer(t, func(n int32) bool {
		attempts.Store(n)
		return n >= 4
	}, func(int32) bool { return true }, up)
	conn := dialOpenAIWSUserSlotTestClient(t, url)
	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":"seed"}`)
	require.Eventually(t, func() bool { return attempts.Load() > 0 }, time.Second, time.Millisecond)
	require.NoError(t, conn.CloseNow())
	before := attempts.Load()
	require.Never(t, func() bool { return attempts.Load() > before }, 450*time.Millisecond, 10*time.Millisecond)
	up.mu.Lock()
	defer up.mu.Unlock()
	require.Empty(t, up.calls)
}

func TestWSAccountSlotBridgeBusyTurnKeepsSocket(t *testing.T) {
	for _, kind := range []string{"account", "user"} {
		t.Run(kind, func(t *testing.T) {
			previousWait := openAIWSUserSlotWait
			openAIWSUserSlotWait = 300 * time.Millisecond
			t.Cleanup(func() { openAIWSUserSlotWait = previousWait })
			up := &wsReplayFailoverUpstream{calls: map[int64]int{}, bodies: map[int64][][]byte{}}
			var busy atomic.Bool
			url, _ := newOpenAIWSSlotTestServer(t,
				func(int32) bool { return kind != "user" || !busy.Load() },
				func(int32) bool { return kind != "account" || !busy.Load() }, up)
			conn := dialOpenAIWSUserSlotTestClient(t, url)
			writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":"seed"}`)
			event, err := readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "resp_f1_replayed", gjson.GetBytes(event, "response.id").String())
			busy.Store(true)
			writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_f1_replayed","input":"not-admitted"}`)
			event, err = readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err, "a busy turn must not force the socket closed")
			require.Equal(t, "error", gjson.GetBytes(event, "type").String())
			require.Equal(t, int64(429), gjson.GetBytes(event, "status").Int())
			busy.Store(false)
			writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_f1_replayed","input":"retry-delta"}`)
			event, err = readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
			up.mu.Lock()
			defer up.mu.Unlock()
			require.Len(t, up.bodies[9951], 2)
			last := string(up.bodies[9951][1])
			require.Contains(t, last, "seed")
			require.Contains(t, last, "retry-delta")
			require.NotContains(t, last, "not-admitted")
		})
	}
}

func TestWSAccountSlotQueue(t *testing.T) {
	for _, tc := range []string{"available", "cancel", "timeout", "cancel_after_acquire"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var attempts int
			cache := &concurrencyCacheMock{acquireAccountSlotFn: func(_ context.Context, id int64, limit int, _ string) (bool, error) {
				require.Equal(t, int64(11), id)
				require.Equal(t, 2, limit)
				attempts++
				if attempts == 1 {
					if tc == "cancel" {
						cancel()
					}
					return false, nil
				}
				if tc == "cancel_after_acquire" {
					cancel()
				}
				return true, nil
			}}
			h := &OpenAIGatewayHandler{concurrencyHelper: NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)}
			plan := &service.AccountWaitPlan{MaxWaiting: 2, Timeout: time.Second}
			if tc == "timeout" {
				plan.Timeout = time.Millisecond
			}
			held := true
			user := func() { held = false }
			release, ok, err := h.acquireWSAccountPair(ctx, &service.Account{ID: 11}, 2, plan, &user, func(context.Context) (func(), bool, error) {
				require.False(t, held, "queued turn kept the user slot")
				return func() {}, true, nil
			})
			require.False(t, held)
			if user != nil {
				user()
			}
			require.NoError(t, err)
			require.Equal(t, tc == "available", ok)
			require.Zero(t, atomic.LoadInt32(&cache.accountWaiting))
			if ok {
				release()
			} else {
				require.Nil(t, release)
			}
			if tc == "available" || tc == "cancel_after_acquire" {
				require.Equal(t, int32(1), atomic.LoadInt32(&cache.releaseAccountCalled))
			} else {
				require.Equal(t, 1, attempts)
			}
		})
	}
}

func TestWSAccountSlotReleaseWake(t *testing.T) {
	var w wsAccountWaiters
	first, removeFirst := w.enqueue(11)
	second, removeSecond := w.enqueue(11)
	other, removeOther := w.enqueue(12)
	w.onRelease(11, func() {})()
	require.Len(t, first, 1)
	require.Empty(t, second)
	require.Empty(t, other)
	w.onRelease(11, func() {})()
	require.Len(t, second, 1)
	removeFirst()
	removeOther()
	removeSecond()
	require.Empty(t, w.queues)
}

func TestWSAccountSlotDoesNotPenalizeHealthyAccount(t *testing.T) {
	local := service.NewOpenAIWSClientCloseError(coderws.StatusTryAgainLater, "account is busy", service.ErrOpenAIWSLocalCapacity)
	require.False(t, shouldReportOpenAIWSProxyAccountFailure(fmt.Errorf("turn 2: %w", local)))
	upstream := service.NewOpenAIWSClientCloseError(coderws.StatusTryAgainLater, "upstream busy", nil)
	require.True(t, shouldReportOpenAIWSProxyAccountFailure(upstream))
}

func TestWSAccountSlotReleasesAccountWhileUserBusy(t *testing.T) {
	attempts := 0
	cache := &concurrencyCacheMock{acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) {
		attempts++
		return attempts > 1, nil
	}}
	h := &OpenAIGatewayHandler{concurrencyHelper: NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)}
	var userReleased atomic.Int32
	user := func() { userReleased.Add(1) }
	plan := &service.AccountWaitPlan{MaxWaiting: 2, Timeout: time.Second}
	release, ok, err := h.acquireWSAccountPair(t.Context(), &service.Account{ID: 1}, 1, plan, &user, func(context.Context) (func(), bool, error) {
		if attempts == 2 {
			return nil, false, nil
		}
		require.Equal(t, int32(1), atomic.LoadInt32(&cache.releaseAccountCalled))
		return func() { userReleased.Add(1) }, true, nil
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), userReleased.Load())
	user()
	release()
	require.Equal(t, int32(2), userReleased.Load())
	require.Equal(t, int32(2), atomic.LoadInt32(&cache.releaseAccountCalled))
	require.Zero(t, atomic.LoadInt32(&cache.accountWaiting))
	require.Empty(t, h.wsWaiters.queues)
}

func TestWSAccountSlotContention(t *testing.T) {
	const workers, limit = 32, 3
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var inUse, users, active atomic.Int32
	// Saturate the account, then let the queued workers share three slots.
	inUse.Store(limit)
	cache := &concurrencyCacheMock{
		acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) {
			for {
				n := inUse.Load()
				if n >= limit {
					return false, nil
				}
				if inUse.CompareAndSwap(n, n+1) {
					return true, nil
				}
			}
		},
		releaseAccountSlotFn: func(context.Context, int64, string) error {
			inUse.Add(-1)
			return nil
		},
	}
	h := &OpenAIGatewayHandler{concurrencyHelper: NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)}
	plan := &service.AccountWaitPlan{MaxWaiting: workers, Timeout: 4 * time.Second}
	var wg sync.WaitGroup
	var finished atomic.Int32
	for range workers {
		wg.Go(func() {
			users.Add(1)
			drop := func() { users.Add(-1) }
			user := drop
			release, ok, err := h.acquireWSAccountPair(ctx, &service.Account{ID: 11}, limit, plan, &user, func(context.Context) (func(), bool, error) {
				users.Add(1)
				return drop, true, nil
			})
			if err != nil || !ok {
				if user != nil {
					user()
				}
				t.Errorf("failed to acquire pair: acquired=%t err=%v", ok, err)
				return
			}
			defer h.wsWaiters.onRelease(11, release)()
			if user == nil {
				t.Error("slot granted without user capacity")
				return
			}
			defer user()
			if n := active.Add(1); n > limit {
				t.Errorf("concurrency exceeded: %d", n)
			}
			defer active.Add(-1)
			finished.Add(1)
		})
	}
	t.Cleanup(wg.Wait)
	require.Eventually(t, func() bool {
		h.wsWaiters.mu.Lock()
		defer h.wsWaiters.mu.Unlock()
		return len(h.wsWaiters.queues[11]) == workers
	}, time.Second, time.Millisecond)
	require.Zero(t, users.Load(), "queued workers cannot hoard user slots")
	for range limit {
		h.wsWaiters.onRelease(11, func() { inUse.Add(-1) })()
	}
	wg.Wait()
	require.Equal(t, int32(workers), finished.Load())
	require.Zero(t, active.Load())
	require.Zero(t, inUse.Load())
	require.Zero(t, users.Load())
	require.Zero(t, atomic.LoadInt32(&cache.accountWaiting))
	require.Empty(t, h.wsWaiters.queues)
}

func TestOpenAIResponsesWebSocket_ClosesWhenUserSlotWaitTimesOut(t *testing.T) {
	previousWait := openAIWSUserSlotWait
	openAIWSUserSlotWait = 300 * time.Millisecond
	t.Cleanup(func() { openAIWSUserSlotWait = previousWait })

	url, upstreamMessages := newOpenAIWSUserSlotTestServer(t, func(int32) bool { return false })
	conn := dialOpenAIWSUserSlotTestClient(t, url)

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	_, err := readOpenAIWSUserSlotTestEvent(conn)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "got %v", err)
	require.ErrorContains(t, err, "too many concurrent requests")
	require.Zero(t, upstreamMessages.Load(), "a turn without a user slot must not reach the upstream")
}
