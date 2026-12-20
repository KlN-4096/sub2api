//go:build unit

package service

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func codexResponseOptionsBody(t *testing.T, body []byte, ttl string) []byte {
	t.Helper()
	for _, field := range []struct{ path, value string }{
		{"stream", `true`},
		{"reasoning", `{"effort":"medium","summary":"auto"}`},
		{"prompt_cache_options", `{"ttl":"` + ttl + `"}`},
		{"stream_options", `{"reasoning_summary_delivery":"sequential_cutoff"}`},
	} {
		var err error
		body, err = sjson.SetRawBytes(body, field.path, []byte(field.value))
		require.NoError(t, err)
	}
	return body
}

func requireCodexResponseOptions(t *testing.T, raw []byte, ttl string) {
	t.Helper()
	require.True(t, gjson.ValidBytes(raw))
	if ttl == "" {
		require.False(t, gjson.GetBytes(raw, "prompt_cache_options").Exists())
		require.False(t, gjson.GetBytes(raw, "stream_options").Exists())
		return
	}
	require.JSONEq(t, `{"ttl":"`+ttl+`"}`, gjson.GetBytes(raw, "prompt_cache_options").Raw, "prompt_cache_options")
	require.JSONEq(t, `{"reasoning_summary_delivery":"sequential_cutoff"}`, gjson.GetBytes(raw, "stream_options").Raw, "stream_options")
}

func TestCodexResponseOptionsHTTP(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, tc := range []struct {
			name    string
			enabled bool
			path    string
			ttl     string
			want    string
		}{
			{"short", true, "/v1/responses", "30m", "30m"},
			{"long", true, "/openai/v1/responses/", "12h", "12h"},
			{"disabled", false, "/v1/responses", "30m", ""},
			{"compact", true, "/v1/responses/compact", "30m", ""},
		} {
			t.Run(fmt.Sprintf("raw=%v/%s", passthrough, tc.name), func(t *testing.T) {
				body := codexResponseOptionsBody(t, wireProfileTestBody(t), tc.ttl)
				compact := tc.path == "/v1/responses/compact"
				if compact {
					// The compact handler never passes stream to Forward. Keep the
					// two options here to also exercise the service's own filter.
					var err error
					body, err = sjson.DeleteBytes(body, "stream")
					require.NoError(t, err)
				}
				c := newConvTestContext(t, body)
				c.Request.URL.Path = tc.path
				if tc.name == "long" {
					c.Request.Header.Del("originator")
					c.Request.Header.Set("User-Agent", "offline-responses-client")
				}
				account := wireProfileTestAccount(tc.enabled)
				account.Extra["openai_passthrough"] = passthrough
				svc, up := wireProfileTestService()
				svc.cfg.Gateway.MaxLineSize = defaultMaxLineSize
				up.resp = codexShadowUpstreamResponse(!compact, "")
				_, err := svc.Forward(context.Background(), c, account, body)
				require.NoError(t, err)
				require.Len(t, up.requests, 1)
				requireCodexResponseOptions(t, up.lastBody, tc.want)
				if tc.want != "" {
					requireCodexFieldOrder(t, topLevelKeys(t, up.lastBody), codexWantResponsesOrder)
					require.False(t, gjson.GetBytes(up.lastBody, "request_country").Exists())
					require.Equal(t, "Offline test.", gjson.GetBytes(up.lastBody, "instructions").String())
				}
			})
		}
	}
}

func TestCodexResponseOptionsWS(t *testing.T) {
	for _, mode := range []string{OpenAIWSIngressModePassthrough, OpenAIWSIngressModeCtxPool} {
		t.Run(mode, func(t *testing.T) {
			upstream := newCodexWSPacedConn(codexWSCompletedEvent("resp_1"), codexWSCompletedEvent("resp_2"), codexWSCompletedEvent("resp_3"))
			dialer := &codexWSStagedDialer{conns: []openAIWSClientConn{upstream}}
			cfg := codexWSWireProfileConfig()
			svc := codexWSWireProfileService(cfg)
			svc.openaiWSPassthroughDialer = dialer
			if mode == OpenAIWSIngressModeCtxPool {
				pool := newOpenAIWSConnPool(cfg)
				defer pool.Close()
				pool.setClientDialerForTest(dialer)
				svc.openaiWSPool = pool
			}
			parent, account, _ := codexShadowTestRows(true)
			account.Extra[codexFingerprintConvergenceExtraKey] = false // The credential source owns this setting.
			svc.accountRepo = &stubQuotaAccountRepo{accounts: map[int64]*Account{parent.ID: parent}}
			account.Extra["openai_oauth_responses_websockets_v2_mode"] = mode
			first := codexResponseOptionsBody(t, []byte(codexWSTestFrame), "30m")
			second := codexResponseOptionsBody(t, []byte(codexWSSecondFrame), "12h")
			runCodexWSIngress(t, svc, account, codexWSIngressInbound(), []string{string(first), string(second), codexWSTestFrame})
			require.Len(t, upstream.rawWrites, 3)
			for i, ttl := range []string{"30m", "12h", ""} {
				requireCodexResponseOptions(t, upstream.rawWrites[i], ttl)
				requireCodexFieldOrder(t, topLevelKeys(t, upstream.rawWrites[i]), codexWantWSCreateOrder)
			}
		})
	}
}

func TestCodexResponseOptionsWSHTTPBridge(t *testing.T) {
	cfg := codexWSWireProfileConfig()
	cfg.Gateway.MaxLineSize = defaultMaxLineSize
	svc := codexWSWireProfileService(cfg)
	up := &httpUpstreamRecorder{resp: codexShadowUpstreamResponse(true, "")}
	svc.httpUpstream = up
	account := wireProfileTestAccount(true)
	account.Extra["openai_oauth_responses_websockets_v2_mode"] = OpenAIWSIngressModeHTTPBridge
	frame := codexResponseOptionsBody(t, []byte(codexWSTestFrame), "12h")
	runCodexWSIngress(t, svc, account, codexWSIngressInbound(), []string{string(frame)})
	require.Len(t, up.requests, 1)
	require.Equal(t, http.MethodPost, up.lastReq.Method)
	requireCodexResponseOptions(t, up.lastBody, "12h")
	requireCodexFieldOrder(t, topLevelKeys(t, up.lastBody), codexWantResponsesOrder)
}

func TestCodexResponseOptionsWSPrewarm(t *testing.T) {
	cfg := codexWSWireProfileConfig()
	cfg.Gateway.OpenAIWS.PrewarmGenerateEnabled = true
	svc := codexWSWireProfileService(cfg)
	upstream := newCodexWSRealUpstream(t)
	pool := newOpenAIWSConnPool(cfg)
	defer pool.Close()
	pool.setClientDialerForTest(&codexWSRealDialer{upstream: upstream})
	svc.openaiWSPool = pool
	account := wireProfileTestAccount(true)
	account.Extra["openai_oauth_responses_websockets_v2_enabled"] = true
	body := codexResponseOptionsBody(t, wireProfileTestBody(t), "30m")
	_, err := svc.Forward(context.Background(), newConvTestContext(t, body), account, body)
	require.NoError(t, err)
	frames := upstream.Frames()
	require.Len(t, frames, 2)
	require.Equal(t, "false", gjson.GetBytes(frames[0], "generate").Raw)
	require.False(t, gjson.GetBytes(frames[1], "generate").Exists())
	for _, frame := range frames {
		requireCodexResponseOptions(t, frame, "30m")
		requireCodexFieldOrder(t, topLevelKeys(t, frame), codexWantWSCreateOrder)
	}
}

func TestCodexResponseOptionsWSReuse(t *testing.T) {
	account := wireProfileTestAccount(true)
	frame := codexResponseOptionsBody(t, []byte(codexWSTestFrame), "30m")
	first, _, err := normalizeOpenAIResponsesWebSocketCompatibilityBody(frame, account, false)
	require.NoError(t, err)
	requireCodexResponseOptions(t, first, "30m")
	state, err := buildOpenAIWSIngressPreviousTurnStrictState(first)
	require.NoError(t, err)
	next, err := sjson.SetBytes(first, "previous_response_id", "resp_1")
	require.NoError(t, err)
	next, err = sjson.DeleteBytes(next, "stream_options")
	require.NoError(t, err)
	keep, reason, err := shouldKeepIngressPreviousResponseIDWithStrictState(state, next, "resp_1", false)
	require.NoError(t, err)
	require.True(t, keep, reason)
	next, err = sjson.SetBytes(next, "prompt_cache_options.ttl", "12h")
	require.NoError(t, err)
	keep, reason, err = shouldKeepIngressPreviousResponseIDWithStrictState(state, next, "resp_1", false)
	require.NoError(t, err)
	require.False(t, keep)
	require.Equal(t, "non_input_changed", reason)
}

func TestCodexResponseOptionsBoundaries(t *testing.T) {
	body := []byte(`{"type":"response.create","model":"gpt-5.5","input":[],"prompt_cache_options":{"ttl":"30m","ttl":"12h"},"stream_options":{"include_usage":true}}`)
	out, changed, err := filterCodexOAuthFields(body, openAIResponsesCompatibilityOptions{PreserveCodexOptions: true})
	require.NoError(t, err)
	require.True(t, changed)
	requireCodexResponseOptions(t, out, "")
	body = codexResponseOptionsBody(t, []byte(codexWSTestFrame), "12h")
	for _, path := range []string{"/v1/chat/completions", "/v1/messages", "/v1/responses/compact", "/v1/responses/input_tokens"} {
		c := newConvTestContext(t, body)
		c.Request.URL.Path = path
		require.False(t, isCodexResponsesOptionsPath(c), path)
	}
	for _, typ := range []string{AccountTypeOAuth, AccountTypeSetupToken, AccountTypeAPIKey} {
		for _, enabled := range []bool{false, true} {
			account := wireProfileTestAccount(enabled)
			account.Type = typ
			out, _, err := normalizeOpenAIResponsesWebSocketCompatibilityBody(body, account, false)
			require.NoError(t, err)
			if typ == AccountTypeAPIKey {
				require.Equal(t, body, out)
			} else if enabled {
				requireCodexResponseOptions(t, out, "12h")
			} else {
				requireCodexResponseOptions(t, out, "")
			}
		}
	}
}

func TestCodexResponseOptionsFilter(t *testing.T) {
	for _, tc := range []struct{ name, cache, stream, wantCache, wantStream string }{
		{"unknown", `{"enabled":true}`, `{"include_usage":true}`, "", ""},
		{"types", `{"ttl":12}`, `{"reasoning_summary_delivery":true}`, "", ""},
		{"malformed", `["12h"]`, `"sequential_cutoff"`, "", ""},
		{"bad_ttl", `{"ttl":"24h"}`, `{"reasoning_summary_delivery":"sequential_cutoff"}`, "", "sequential_cutoff"},
		{"bad_delivery", `{"ttl":"30m"}`, `{"reasoning_summary_delivery":"auto"}`, "30m", ""},
		{"mixed", `{"ttl":"12h","enabled":true}`, `{"include_usage":true,"reasoning_summary_delivery":"sequential_cutoff"}`, "12h", "sequential_cutoff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"model":"gpt-5.5","input":[],"prompt_cache_options":` + tc.cache + `,"stream_options":` + tc.stream + `}`)
			var decoded map[string]any
			require.NoError(t, decodeOpenAIJSONUseNumber(body, &decoded))
			result := applyCodexOAuthTransformWithOptions(decoded, codexOAuthTransformOptions{PreserveCodexOptions: true})
			require.NoError(t, result.Error)
			out, changed, err := filterCodexOAuthFields(body, openAIResponsesCompatibilityOptions{PreserveCodexOptions: true})
			require.NoError(t, err)
			require.True(t, changed)
			again, changed, err := filterCodexOAuthFields(out, openAIResponsesCompatibilityOptions{PreserveCodexOptions: true})
			require.NoError(t, err)
			require.False(t, changed)
			require.Same(t, &out[0], &again[0])
			for _, option := range []struct{ field, key, want string }{
				{"prompt_cache_options", "ttl", tc.wantCache},
				{"stream_options", "reasoning_summary_delivery", tc.wantStream},
			} {
				raw := gjson.GetBytes(out, option.field)
				if option.want == "" {
					require.False(t, raw.Exists())
					require.NotContains(t, decoded, option.field)
				} else {
					want := map[string]any{option.key: option.want}
					require.Equal(t, want, raw.Value())
					require.Equal(t, want, decoded[option.field])
				}
			}
		})
	}
}
