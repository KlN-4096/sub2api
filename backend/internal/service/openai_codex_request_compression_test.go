//go:build unit

package service

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func newCodexCompressionAccount(accountType string, extra map[string]any) *Account {
	return &Account{ID: 41, Platform: PlatformOpenAI, Type: accountType, Extra: extra}
}

func codexCompressionEnabledAccount() *Account {
	return newCodexCompressionAccount(AccountTypeOAuth, map[string]any{"codex_request_compression": true})
}

func newCodexUpstreamTestRequest(t *testing.T, target string, body []byte) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, target, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("content-type", "application/json")
	return req
}

func decodeZstd(t *testing.T, compressed []byte) []byte {
	t.Helper()
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()
	decoded, err := decoder.DecodeAll(compressed, nil)
	require.NoError(t, err)
	return decoded
}

func readRequestBody(t *testing.T, body io.Reader) []byte {
	t.Helper()
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	return data
}

func codexCompressionTestBody() []byte {
	return []byte(`{"model":"gpt-5.4","input":[` +
		strings.Repeat(`{"type":"message","role":"user","content":[{"type":"input_text","text":"hello world"}]},`, 200) +
		`{"type":"message","role":"user","content":[{"type":"input_text","text":"done"}]}],"stream":true}`)
}

func TestApplyCodexRequestCompressionCompressesCodexResponses(t *testing.T) {
	body := codexCompressionTestBody()
	req := newCodexUpstreamTestRequest(t, chatgptCodexURL, body)

	require.NoError(t, applyCodexRequestCompression(req, codexCompressionEnabledAccount()))

	require.Equal(t, "zstd", req.Header.Get("Content-Encoding"))
	require.Equal(t, "application/json", req.Header.Get("content-type"))
	wire := readRequestBody(t, req.Body)
	require.Less(t, len(wire), len(body)/4)
	require.Equal(t, int64(len(wire)), req.ContentLength)
	require.Equal(t, body, decodeZstd(t, wire))

	// Retries replay the compressed body, consistent with the header.
	replay, err := req.GetBody()
	require.NoError(t, err)
	require.Equal(t, wire, readRequestBody(t, replay))
}

func TestApplyCodexRequestCompressionSkipsWhenNotApplicable(t *testing.T) {
	body := codexCompressionTestBody()
	tests := []struct {
		name    string
		account *Account
		target  string
		prepare func(req *http.Request)
	}{
		{name: "nil account", account: nil, target: chatgptCodexURL},
		{name: "switch missing", account: newCodexCompressionAccount(AccountTypeOAuth, nil), target: chatgptCodexURL},
		{
			name:    "switch off",
			account: newCodexCompressionAccount(AccountTypeOAuth, map[string]any{"codex_request_compression": false}),
			target:  chatgptCodexURL,
		},
		{
			name:    "non-boolean switch",
			account: newCodexCompressionAccount(AccountTypeOAuth, map[string]any{"codex_request_compression": "true"}),
			target:  chatgptCodexURL,
		},
		{
			name:    "API key account",
			account: newCodexCompressionAccount(AccountTypeAPIKey, map[string]any{"codex_request_compression": true}),
			target:  chatgptCodexURL,
		},
		{name: "compact sub-path", account: codexCompressionEnabledAccount(), target: chatgptCodexURL + "/compact"},
		{name: "platform API", account: codexCompressionEnabledAccount(), target: openaiPlatformAPIURL},
		{name: "custom base URL", account: codexCompressionEnabledAccount(), target: "https://relay.example.com/backend-api/codex/responses"},
		{
			name:    "already encoded",
			account: codexCompressionEnabledAccount(),
			target:  chatgptCodexURL,
			prepare: func(req *http.Request) { req.Header.Set("Content-Encoding", "gzip") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := newCodexUpstreamTestRequest(t, tt.target, body)
			wantEncoding := ""
			if tt.prepare != nil {
				tt.prepare(req)
				wantEncoding = req.Header.Get("Content-Encoding")
			}

			require.NoError(t, applyCodexRequestCompression(req, tt.account))

			require.Equal(t, wantEncoding, req.Header.Get("Content-Encoding"))
			require.Equal(t, int64(len(body)), req.ContentLength)
			require.Equal(t, body, readRequestBody(t, req.Body))
		})
	}
}

func TestApplyCodexRequestCompressionSkipsEmptyBody(t *testing.T) {
	req := newCodexUpstreamTestRequest(t, chatgptCodexURL, nil)
	require.NoError(t, applyCodexRequestCompression(req, codexCompressionEnabledAccount()))
	require.Empty(t, req.Header.Get("Content-Encoding"))
}

func TestApplyCodexRequestCompressionSupportsSetupTokenAccounts(t *testing.T) {
	account := newCodexCompressionAccount(AccountTypeSetupToken, map[string]any{"codex_request_compression": true})
	require.True(t, account.IsCodexRequestCompressionEnabled())

	req := newCodexUpstreamTestRequest(t, chatgptCodexURL, codexCompressionTestBody())
	require.NoError(t, applyCodexRequestCompression(req, account))
	require.Equal(t, "zstd", req.Header.Get("Content-Encoding"))
}

// codexCompressionCaptureUpstream records the last request it receives.
type codexCompressionCaptureUpstream struct {
	header http.Header
	body   []byte
	length int64
}

func (u *codexCompressionCaptureUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.header = req.Header.Clone()
	u.length = req.ContentLength
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	u.body = body
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
}

func (u *codexCompressionCaptureUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxyURL, accountID, accountConcurrency)
}

func TestDoOpenAIUpstreamSendsCompressedCodexPassthroughBody(t *testing.T) {
	gin.SetMode(gin.TestMode)
	account := codexCompressionEnabledAccount()
	account.Credentials = map[string]any{"chatgpt_account_id": "account-compression"}
	body := codexCompressionTestBody()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))

	upstream := &codexCompressionCaptureUpstream{}
	svc := &OpenAIGatewayService{httpUpstream: upstream}

	req, err := svc.buildUpstreamRequestOpenAIPassthrough(context.Background(), c, account, body, "oauth-token")
	require.NoError(t, err)
	// The builder leaves the body untouched; compression happens on send.
	require.Empty(t, req.Header.Get("Content-Encoding"))

	resp, err := svc.doOpenAIUpstream(req, "", account)
	require.NoError(t, err)
	_ = resp.Body.Close()

	require.Equal(t, "zstd", upstream.header.Get("Content-Encoding"))
	require.Equal(t, int64(len(upstream.body)), upstream.length)
	require.Equal(t, body, decodeZstd(t, upstream.body))
}

func TestDoOpenAIUpstreamKeepsCodexBodyWhenAccountSwitchOff(t *testing.T) {
	account := newCodexCompressionAccount(AccountTypeOAuth, nil)
	body := codexCompressionTestBody()
	upstream := &codexCompressionCaptureUpstream{}
	svc := &OpenAIGatewayService{httpUpstream: upstream}

	resp, err := svc.doOpenAIUpstream(newCodexUpstreamTestRequest(t, chatgptCodexURL, body), "", account)
	require.NoError(t, err)
	_ = resp.Body.Close()

	require.Empty(t, upstream.header.Get("Content-Encoding"))
	require.Equal(t, body, upstream.body)
}

// 真客户端默认压缩 /responses 请求体（features/src/lib.rs:1221-1224 enable_request_compression Stable +
// default_enabled；core/src/client.rs:1534-1541；http-client/src/request.rs:192-222 encode_all level 3）。
// libzstd 流式 level 3 的帧头：magic 28 b5 2f fd、FHD 00（无内容长度、无校验和、非 single segment）、
// 窗口描述 58（2MB）。期望值写成独立字面量，不引用生产常量。
var wantCodexZstdFrameHead = []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x58}

const codexTestResponsesURL = "https://chatgpt.com/backend-api/codex/responses"

func TestCodexDeviceWireProfileResponsesRequestBodyZstd(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		name := "map"
		if passthrough {
			name = "raw"
		}
		t.Run(name, func(t *testing.T) {
			body := wireProfileTestBody(t)
			c := newConvTestContext(t, body)
			account := wireProfileTestAccount(true)
			account.Extra["openai_passthrough"] = passthrough
			svc, up := wireProfileTestService()
			_, _ = svc.Forward(context.Background(), c, account, body)
			require.NotNil(t, up.lastReq)
			require.Equal(t, "zstd", up.lastReq.Header.Get("Content-Encoding"))
			require.Equal(t, "application/json", up.lastReq.Header.Get("content-type"))
			require.Greater(t, len(up.lastRawBody), len(wantCodexZstdFrameHead))
			require.Equal(t, wantCodexZstdFrameHead, up.lastRawBody[:len(wantCodexZstdFrameHead)],
				"帧头必须与 libzstd 流式 level 3 默认形态一致（无 FCS、无校验和、2MB 窗口）")
			require.Equal(t, int64(len(up.lastRawBody)), up.lastReq.ContentLength, "Content-Length 是压缩后的长度")
			require.False(t, bytes.HasPrefix(bytes.TrimSpace(up.lastRawBody), []byte("{")), "明文不得直接上线")
			require.True(t, gjson.ValidBytes(up.lastBody), "解压后是明文 JSON")
			require.NotEmpty(t, gjson.GetBytes(up.lastBody, "model").String())
			require.Equal(t, up.lastReq.Header.Get("session-id"), gjson.GetBytes(up.lastBody, "prompt_cache_key").String(),
				"解压后的体与出站头仍同源")
		})
	}
}

func TestCodexDeviceWireProfileCompactRequestBodyPlain(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		name := "map"
		if passthrough {
			name = "raw"
		}
		t.Run(name, func(t *testing.T) {
			body := wireProfileTestBody(t)
			c := newConvTestContext(t, body)
			c.Request.URL.Path = "/v1/responses/compact"
			account := wireProfileTestAccount(true)
			account.Extra["openai_passthrough"] = passthrough
			svc, up := wireProfileTestService()
			_, _ = svc.Forward(context.Background(), c, account, body)
			require.NotNil(t, up.lastReq)
			require.True(t, strings.HasSuffix(up.lastReq.URL.Path, "/responses/compact"))
			require.Empty(t, up.lastReq.Header.Get("Content-Encoding"), "compact 不压（endpoint/compact.rs 无 compression）")
			require.True(t, bytes.HasPrefix(bytes.TrimSpace(up.lastRawBody), []byte("{")))
			require.Equal(t, up.lastRawBody, up.lastBody)
		})
	}
}

func TestCodexRequestBodyCompressionOnlyWhenWireProfileEnabled(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		name := "map"
		if passthrough {
			name = "raw"
		}
		t.Run(name, func(t *testing.T) {
			body := wireProfileTestBody(t)
			c := newConvTestContext(t, body)
			account := wireProfileTestAccount(false)
			account.Extra["openai_passthrough"] = passthrough
			svc, up := wireProfileTestService()
			_, _ = svc.Forward(context.Background(), c, account, body)
			require.NotNil(t, up.lastReq)
			require.Empty(t, up.lastReq.Header.Get("Content-Encoding"), "非双开逐字节不变：不压")
			require.True(t, bytes.HasPrefix(bytes.TrimSpace(up.lastRawBody), []byte("{")))
			require.Equal(t, up.lastRawBody, up.lastBody)
		})
	}
}

func TestCompressCodexRequestBodyRoundTripAndScope(t *testing.T) {
	c := newConvTestContext(t, []byte(`{}`))
	account := wireProfileTestAccount(true)
	body := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":[{"type":"input_text","text":"hello hello hello hello"}]}],"client_metadata":{"session_id":"s"}}`)

	first, encoding, err := compressCodexRequestBody(c, account, codexTestResponsesURL, body)
	require.NoError(t, err)
	require.Equal(t, "zstd", encoding)
	require.Equal(t, wantCodexZstdFrameHead, first[:len(wantCodexZstdFrameHead)])
	dec, err := zstd.NewReader(bytes.NewReader(first))
	require.NoError(t, err)
	plain, err := io.ReadAll(dec)
	dec.Close()
	require.NoError(t, err)
	require.Equal(t, body, plain, "解压后逐字节等于明文")

	// 各种大小（klauspost 会按大小切换 single segment / 内容长度字段 / 窗口描述）帧头都必须被统一，且可解压。
	for _, size := range []int{100, 5000, 70000, 300000} {
		large := []byte(`{"model":"gpt-5.4","input":"` + strings.Repeat("abc ", size/4) + `"}`)
		frame, encoding, err := compressCodexRequestBody(c, account, codexTestResponsesURL, large)
		require.NoError(t, err, size)
		require.Equal(t, "zstd", encoding, size)
		require.Equal(t, wantCodexZstdFrameHead, frame[:len(wantCodexZstdFrameHead)], "size %d", size)
		dec, err := zstd.NewReader(bytes.NewReader(frame))
		require.NoError(t, err, size)
		plain, err := io.ReadAll(dec)
		dec.Close()
		require.NoError(t, err, size)
		require.Equal(t, large, plain, "size %d", size)
	}

	// 每次构造独立压缩（重试 / failover 各自一份），且结果确定。
	second, _, err := compressCodexRequestBody(c, account, codexTestResponsesURL, body)
	require.NoError(t, err)
	require.Equal(t, first, second)

	for _, target := range []string{
		"https://chatgpt.com/backend-api/codex/responses/compact",
		"https://chatgpt.com/backend-api/codex/alpha/search",
		"https://chatgpt.com/backend-api/codex/models",
	} {
		out, encoding, err := compressCodexRequestBody(c, account, target, body)
		require.NoError(t, err, target)
		require.Empty(t, encoding, target)
		require.Equal(t, body, out, target)
	}
	out, encoding, err := compressCodexRequestBody(c, wireProfileTestAccount(false), codexTestResponsesURL, body)
	require.NoError(t, err)
	require.Empty(t, encoding, "非双开不压")
	require.Equal(t, body, out)
}

// 双开 + PAT（at-…）账号的 /alpha/search 走 hosted web_search 的 /responses 兜底
// （openai_alpha_search.go forwardAlphaSearchViaResponsesWebSearch）。真客户端的 PersonalAccessToken
// 同样 uses_codex_backend（protocol/src/auth.rs:54-61），这条 /responses 也压；同一账号不得压缩与明文混发。
func TestCodexDeviceWireProfilePATAlphaSearchFallbackBodyZstd(t *testing.T) {
	for name, enabled := range map[string]bool{"wire_profile_off": false, "wire_profile_on": true} {
		t.Run(name, func(t *testing.T) {
			body := []byte(`{"id":"search-session","model":"gpt-5.4","commands":{"search_query":[{"q":"OpenAI news"}]}}`)
			c := newConvTestContext(t, body)
			c.Request.URL.Path = "/v1/alpha/search"
			account := wireProfileTestAccount(enabled)
			account.Credentials["auth_mode"] = OpenAIAuthModePersonalAccessToken
			account.Credentials["access_token"] = "at-offline-token"
			svc, up := wireProfileTestService()
			up.resp = &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(alphaSearchResponsesSSE("offline result"))),
			}
			_, err := svc.ForwardAlphaSearch(context.Background(), c, account, body)
			require.NoError(t, err)
			require.NotNil(t, up.lastReq)
			require.Equal(t, codexTestResponsesURL, up.lastReq.URL.String())
			require.Equal(t, "web_search", gjson.GetBytes(up.lastBody, "tools.0.type").String())
			if !enabled {
				require.Empty(t, up.lastReq.Header.Get("Content-Encoding"))
				require.Equal(t, up.lastRawBody, up.lastBody)
				return
			}
			require.Equal(t, "zstd", up.lastReq.Header.Get("Content-Encoding"))
			require.Equal(t, wantCodexZstdFrameHead, up.lastRawBody[:len(wantCodexZstdFrameHead)])
			require.Equal(t, int64(len(up.lastRawBody)), up.lastReq.ContentLength)
			require.False(t, bytes.HasPrefix(bytes.TrimSpace(up.lastRawBody), []byte("{")))
		})
	}
}

// 空体不压：klauspost 对空输入返回零字节，帧头改写会报错把请求变成 500；真 /responses 不存在空体，原样透传即可。
func TestCompressCodexRequestBodyEmptyBodyStaysPlain(t *testing.T) {
	c := newConvTestContext(t, nil)
	account := wireProfileTestAccount(true)
	wire, encoding, err := compressCodexRequestBody(c, account, codexTestResponsesURL, nil)
	require.NoError(t, err)
	require.Empty(t, encoding)
	require.Empty(t, wire)
}

// 帧头描述符里字典 ID / 校验和 / 保留位 / 未用位任一置位都不是 libzstd 默认形态，改写前必须拒绝而不是静默抹掉。
func TestNormalizeCodexZstdFrameHeaderRejectsFlagBits(t *testing.T) {
	for name, fhd := range map[string]byte{"dict_id": 0x01, "checksum": 1 << 2, "reserved": 1 << 3, "unused": 1 << 4} {
		t.Run(name, func(t *testing.T) {
			frame := []byte{0x28, 0xb5, 0x2f, 0xfd, fhd, 0x58, 0x01, 0x00, 0x00}
			_, err := normalizeCodexZstdFrameHeader(frame)
			require.Error(t, err)
		})
	}
}

func TestNormalizeOwnedCodexZstdFrameMatchesCopyWithoutChangingInputContract(t *testing.T) {
	body := forkPerformanceBody(1 << 20)
	enc, ok := codexRequestZstdEncoders.Get().(*zstd.Encoder)
	require.True(t, ok)
	defer codexRequestZstdEncoders.Put(enc)
	frame := enc.EncodeAll(body, nil)
	before := bytes.Clone(frame)
	want, err := normalizeCodexZstdFrameHeader(frame)
	require.NoError(t, err)
	require.Equal(t, before, frame, "non-owned normalization must not mutate its input")
	got, err := normalizeOwnedCodexZstdFrameHeader(frame)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Same(t, &frame[0], &got[0])
	again, err := normalizeCodexZstdFrameHeader(got)
	require.NoError(t, err)
	require.Same(t, &got[0], &again[0])
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()
	decoded, err := decoder.DecodeAll(got, nil)
	require.NoError(t, err)
	require.Equal(t, body, decoded)
	for _, malformed := range [][]byte{nil, {0x28, 0xb5, 0x2f, 0xfd, 0x80}, {0x28, 0xb5, 0x2f, 0xfd, 0x04, 0x58}} {
		before := bytes.Clone(malformed)
		_, err := normalizeOwnedCodexZstdFrameHeader(malformed)
		require.Error(t, err)
		require.Equal(t, before, malformed, "validate before mutating")
	}
	for _, header := range [][]byte{
		{0x00, 0x50}, {0x20, 0x10}, {0x40, 0x58, 0x00, 0x01}, {0x60, 0x00, 0x01},
		{0x80, 0x58, 1, 0, 0, 0}, {0xc0, 0x58, 1, 0, 0, 0, 0, 0, 0, 0},
	} {
		frame := append(bytes.Clone(codexZstdFrameMagic), header...)
		frame = append(frame, 1, 2, 3, 4, 5)
		want, err := normalizeCodexZstdFrameHeader(frame)
		require.NoError(t, err)
		got, err := normalizeOwnedCodexZstdFrameHeader(frame)
		require.NoError(t, err)
		require.Equal(t, want, got, "all supported header length variants keep exact block bytes")
	}
}
