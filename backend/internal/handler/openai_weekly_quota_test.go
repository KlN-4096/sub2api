//go:build unit

package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func weeklyExhaustedAccount(id int64, reset time.Time) service.Account {
	account := codexWireAccount(id, "private-account", map[string]any{
		"codex_7d_used_percent": 100.0, "codex_7d_window_minutes": 10080,
		"codex_7d_reset_at":                            reset.Format(time.RFC3339),
		"openai_oauth_responses_websockets_v2_enabled": true,
		"openai_oauth_responses_websockets_v2_mode":    service.OpenAIWSModeWSBridge,
	})
	account.RateLimitResetAt = &reset
	return account
}

func TestOpenAIWeeklyQuotaExhaustedResponses(t *testing.T) {
	reset := time.Now().UTC().Truncate(time.Second).Add(4 * 24 * time.Hour)
	account := weeklyExhaustedAccount(401, reset)
	repo := gatewayPool429EntryRepo{&grokCredentialHandlerRepo{accounts: []service.Account{account}}}
	upstream, router, stop := newCodexWireEntry(t, nil, repo)
	t.Cleanup(stop)
	check := func(t *testing.T, data []byte) {
		t.Helper()
		require.Equal(t, "quota_exhausted", gjson.GetBytes(data, "error.code").Str)
		require.Equal(t, reset.Unix(), gjson.GetBytes(data, "error.resets_at").Int())
		require.Contains(t, gjson.GetBytes(data, "error.message").Str, reset.Format(time.RFC3339))
		require.NotContains(t, string(data), "private-account")
	}
	t.Run("HTTP", func(t *testing.T) {
		rec := codexWireSend(t, router, "/v1/responses", codexWireResponsesBody(true))
		require.Equal(t, http.StatusForbidden, rec.Code, "Retry-After=%s body=%s", rec.Header().Get("Retry-After"), rec.Body.String())
		require.Empty(t, rec.Header().Get("Retry-After"))
		check(t, rec.Body.Bytes())
	})
	for _, path := range []string{EndpointChatCompletions, EndpointMessages} {
		t.Run(path, func(t *testing.T) {
			rec := codexWireSend(t, router, path, `{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}],"max_tokens":32,"stream":true}`)
			require.Equal(t, http.StatusForbidden, rec.Code, "%s", rec.Body.String())
			require.Empty(t, rec.Header().Get("Retry-After"))
			check(t, rec.Body.Bytes())
			if path == EndpointMessages {
				require.Equal(t, "error", gjson.GetBytes(rec.Body.Bytes(), "type").Str)
			}
		})
	}
	t.Run("committed SSE", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, EndpointResponses, nil)
		c.Header("Content-Type", "text/event-stream")
		_, _ = c.Writer.WriteString(":\n\n")
		c.Writer.Flush()
		writeOpenAIWeeklyQuota(c, reset, true)
		require.Equal(t, http.StatusOK, rec.Code)
		failure, ok := parseOpsSSEFailure(rec.Body.Bytes())
		require.True(t, ok)
		require.Equal(t, "quota_exhausted", failure.Code)
		require.Equal(t, http.StatusForbidden, inferStreamFailureStatus(c, failure))
		require.Equal(t, 1, strings.Count(rec.Body.String(), "event: response.failed"))
		require.Contains(t, rec.Body.String(), `"resets_at":`)
	})
	t.Run("WebSocket", func(t *testing.T) {
		srv := httptest.NewServer(router)
		defer srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/responses", nil)
		require.NoError(t, err)
		defer func() { _ = conn.CloseNow() }()
		require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"hi"}]}`)))
		_, data, err := conn.Read(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(http.StatusForbidden), gjson.GetBytes(data, "status").Int())
		check(t, data)
		_, _, err = conn.Read(ctx)
		require.Equal(t, coderws.StatusPolicyViolation, coderws.CloseStatus(err))
	})
	require.Empty(t, upstream.taken())
}

func TestOpenAIWeeklyQuotaNeverSuppressesBackupOrOverload(t *testing.T) {
	reset := time.Now().UTC().Truncate(time.Second).Add(48 * time.Hour)
	exhausted := weeklyExhaustedAccount(1, reset)
	for _, available := range []bool{true, false} {
		backup := codexWireAccount(2, "backup", nil)
		if !available {
			backup.OverloadUntil = &reset
		}
		repo := gatewayPool429EntryRepo{&grokCredentialHandlerRepo{accounts: []service.Account{exhausted, backup}}}
		upstream, router, stop := newCodexWireEntry(t, nil, repo)
		t.Cleanup(stop)
		rec := codexWireSend(t, router, EndpointResponses, codexWireResponsesBody(true))
		require.NotContains(t, rec.Body.String(), "quota_exhausted")
		if available {
			require.Equal(t, http.StatusOK, rec.Code)
			calls := upstream.taken()
			require.Len(t, calls, 1)
			require.Equal(t, backup.ID, calls[0].accountID)
		} else {
			require.Equal(t, http.StatusServiceUnavailable, rec.Code)
			require.Equal(t, "300", rec.Header().Get("Retry-After"))
			require.Empty(t, upstream.taken())
		}
	}
}

func TestOpenAIWeeklyQuotaOnlyMapsConfirmedUsage429(t *testing.T) {
	reset := time.Now().UTC().Truncate(time.Second).Add(48 * time.Hour)
	exhausted := weeklyExhaustedAccount(1, reset)
	repo := gatewayPool429EntryRepo{&grokCredentialHandlerRepo{accounts: []service.Account{exhausted}}}
	upstream, _, stop := newCodexWireEntry(t, nil, repo)
	t.Cleanup(stop)
	for _, typ := range []string{"usage_limit_reached", "rate_limit_error"} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, EndpointResponses, nil)
		group := int64(9001)
		c.Set("api_key", &service.APIKey{ID: 2, GroupID: &group})
		c.Set(quotaRoutingModelKey, "gpt-6.3-astra")
		upstream.handler.handleFailoverExhausted(c, &service.UpstreamFailoverError{
			StatusCode: http.StatusTooManyRequests, ResponseHeaders: http.Header{"Retry-After": {"1200"}},
			ResponseBody: []byte(`{"error":{"type":"` + typ + `"}}`),
		}, false)
		if typ == "usage_limit_reached" {
			require.Equal(t, http.StatusForbidden, rec.Code)
			require.Equal(t, reset.Unix(), gjson.GetBytes(rec.Body.Bytes(), "error.resets_at").Int())
			require.Empty(t, rec.Header().Get("Retry-After"))
		} else {
			require.Equal(t, http.StatusTooManyRequests, rec.Code)
			require.Equal(t, "300", rec.Header().Get("Retry-After"))
		}
	}
}

func TestOpenAIWeeklyQuotaWSFinalTurnChecksMappedPool(t *testing.T) {
	reset := time.Now().UTC().Truncate(time.Second).Add(48 * time.Hour)
	exhausted := weeklyExhaustedAccount(1, reset)
	exhausted.Credentials["model_mapping"] = map[string]any{"gpt-6.3-astra": "gpt-6.3-astra"}
	other := codexWireAccount(2, "other", nil)
	other.Credentials["model_mapping"] = map[string]any{"gpt-6.2-sol": "gpt-6.2-sol"}
	repo := gatewayPool429EntryRepo{&grokCredentialHandlerRepo{accounts: []service.Account{exhausted, other}}}
	upstream, _, stop := newCodexWireEntry(t, nil, repo)
	t.Cleanup(stop)
	for _, tc := range []struct {
		model string
		kind  string
		quota bool
	}{
		{"gpt-6.3-astra", "usage_limit_reached", true},
		{"gpt-6.2-sol", "usage_limit_reached", false},
		{"gpt-6.3-astra", "rate_limit_error", false},
	} {
		t.Run(tc.model+"/"+tc.kind, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := coderws.Accept(w, r, nil)
				if err != nil {
					return
				}
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = r
				group := int64(9001)
				c.Set("api_key", &service.APIKey{ID: 2, GroupID: &group})
				c.Set(quotaRoutingModelKey, tc.model)
				service.BeginOpsStreamTurn(c, 2)
				upstream.handler.closeWSAfterFailover(c, conn, &service.UpstreamFailoverError{
					StatusCode: http.StatusTooManyRequests, NextAccountAction: service.NextAccountStop,
					ResponseBody: []byte(`{"type":"error","error":{"type":"` + tc.kind + `"}}`),
				})
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseNow() }()
			_, payload, err := conn.Read(ctx)
			if !tc.quota {
				require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, int64(403), gjson.GetBytes(payload, "status").Int())
			require.Equal(t, "quota_exhausted", gjson.GetBytes(payload, "error.code").Str)
			require.Equal(t, reset.Unix(), gjson.GetBytes(payload, "error.resets_at").Int())
			_, _, err = conn.Read(ctx)
			require.Equal(t, coderws.StatusPolicyViolation, coderws.CloseStatus(err))
		})
	}
}
