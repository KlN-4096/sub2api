package routes

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func mediaPost(t *testing.T, h *videoRouteHarness, key, body string, code int) string {
	t.Helper()
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-video-"+key)
	req.Header.Set("Content-Type", "application/json")
	h.router.ServeHTTP(w, req)
	require.Equal(t, code, w.Code, w.Body.String())
	require.Zero(t, h.openAIGateway.VideoStore().WorkingUsed())
	require.Zero(t, h.openAIGateway.VideoStore().ActiveReads())
	return w.Body.String()
}

func TestGatewayMediaAudioFileAndReadIsolation(t *testing.T) {
	a := newOAuthVideoTestAccount(920, 1, nil)
	a.Extra = map[string]any{service.CodexVideoReadBridgeExtraKey: true}
	h := newVideoRouteHarness(t, false, service.PlatformOpenAI, []service.Account{a})
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, buildMultipartMP4Request(t, "/v1/files", "sk-video-alice", bytes.Replace(routeTestMP4Bytes(), []byte("vide"), []byte("soun"), 1)))
	require.Equal(t, 200, w.Code)
	id := gjson.Get(w.Body.String(), "id").String()
	body := `{"model":"gpt-6.3-astra","stream":true,"input":[{"role":"user","content":[{"type":"input_audio","file_id":"` + id + `"},{"type":"input_text","text":"Listen"}]}]}`
	mediaPost(t, h, "bob", body, 404)
	mediaPost(t, h, "alice", strings.Replace(body, "gpt-6.3-astra", "gpt-5.4", 1), 400)
	mediaPost(t, h, "alice", `{"model":"gpt-6.3-astra","tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"server","file_id":"`+id+`"}]}]}`, 400)
	require.Empty(t, h.upstream.snapshot())
	answer := mediaPost(t, h, "alice", body, 200)
	require.Contains(t, answer, "event: response.completed")
	require.Contains(t, answer, "plain response")
	require.NotContains(t, answer, "base64")
	requests := h.upstream.snapshot()
	require.Len(t, requests, 1)
	require.Equal(t, int64(920), requests[0].accountID)
	require.Contains(t, string(requests[0].body), "data:audio/mp4;base64,")
	require.NotContains(t, string(requests[0].body), id)
}

func TestGatewayMediaClientVideoStatelessRoundTrip(t *testing.T) {
	a := newOAuthVideoTestAccount(921, 1, nil)
	h := newVideoRouteHarness(t, true, service.PlatformOpenAI, []service.Account{a})
	h.upstream.customReply = func(_ int64, req *http.Request, body []byte) *http.Response {
		require.Equal(t, "/backend-api/codex/responses", req.URL.Path)
		require.NotContains(t, string(body), "input_video_reference")
		require.True(t, gjson.GetBytes(body, "stream").Bool())
		var output string
		switch gjson.GetBytes(body, "tool_choice.name").String() {
		case "client_video_metadata":
			output = `{"id":"rs_1","type":"reasoning","summary":[],"encrypted_content":"enc_media"},{"type":"function_call","name":"client_video_metadata","call_id":"call_meta","arguments":"{\"video_id\":\"clip\"}"}`
		case "client_video_read":
			// The fork may prepend its cacheable developer message.
			require.Equal(t, "enc_media", gjson.GetBytes(body, `input.#(type=="reasoning").encrypted_content`).String())
			require.Equal(t, "call_meta", gjson.GetBytes(body, `input.#(type=="function_call_output").call_id`).String())
			require.Contains(t, string(body), "duration_seconds")
			output = `{"type":"function_call","name":"client_video_read","call_id":"call_read","arguments":"{\"video_id\":\"clip\",\"start\":0,\"end\":2,\"fps\":1}"}`
		default:
			require.Contains(t, string(body), "data:audio/wav;base64,YQ==")
			require.Contains(t, string(body), "data:image/png;base64,"+routeVideoFrameBase64)
			require.Equal(t, `["call_meta","call_read"]`, gjson.GetBytes(body, `input.#(type=="function_call_output")#.call_id`).Raw)
			output = `{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"I heard it."}]}`
		}
		response := `{"id":"resp_1","model":"gpt-6.3-astra","object":"response","status":"completed","output":[` + output + `],"usage":{"input_tokens":10,"output_tokens":7,"total_tokens":17}}`
		sse := "event: response.completed\ndata: " + `{"type":"response.completed","response":` + response + "}\n\n"
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}
	}
	const start = `{"model":"gpt-6.3-astra","tools":[{"type":"video_read","execution":"client"}],"store":false,"include":["reasoning.encrypted_content"],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"},{"type":"input_text","text":"What happens?"}]}`
	meta := mediaPost(t, h, "alice", start+`]}`, 200)
	require.Equal(t, "video_metadata_call", gjson.Get(meta, "output.1.type").String())
	withMeta := start + `,` + gjson.Get(meta, "output.0").Raw + `,` + gjson.Get(meta, "output.1").Raw + `,{"type":"video_metadata_call_output","execution":"client","call_id":"call_meta","output":{"duration_seconds":2,"width":320,"height":180,"source_fps":12,"has_audio":true}}`
	read := mediaPost(t, h, "alice", withMeta+`]}`, 200)
	require.Equal(t, "video_read_call", gjson.Get(read, "output.0.type").String())
	require.Equal(t, "call_read", gjson.Get(read, "output.0.call_id").String())
	require.Equal(t, "audio", gjson.Get(read, "output.0.modalities.1").String())
	require.NotContains(t, read, "client_video")
	withRead := withMeta + `,` + gjson.Get(read, "output.0").Raw + `,{"type":"video_read_call_output","call_id":"call_read","execution":"client","status":"completed","output":{"frames":[{"timestamp_seconds":0,"image_url":"data:image/png;base64,` + routeVideoFrameBase64 + `"}],"audio":{"start_seconds":0,"audio_url":"data:audio/wav;base64,YQ=="}}}],"stream":true}`
	answer := mediaPost(t, h, "alice", withRead, 200)
	require.Contains(t, answer, `"delta":"I heard it."`)
	require.Contains(t, answer, `"total_tokens":17`)
	require.NotContains(t, answer, "base64")
	require.Len(t, h.upstream.snapshot(), 3)
}

func TestGatewayMediaRoutingAndPassiveTools(t *testing.T) {
	const passive = `{"model":"gpt-6.3-astra","tools":[{"type":"video_read","execution":"client"},{"type":"web_search"}],"input":[{"role":"user","content":[{"type":"input_text","text":"hello"}]}]}`
	h := newVideoRouteHarness(t, true, service.PlatformOpenAI, []service.Account{newOAuthVideoTestAccount(922, 1, nil)})
	mediaPost(t, h, "alice", passive, 200)
	body := string(h.upstream.snapshot()[0].body)
	require.NotContains(t, body, "video_read")
	require.Contains(t, body, "web_search")
	const withVideo = `{"model":"alias","tools":[{"type":"video_read","execution":"client"},{"type":"namespace","name":"image_gen","tools":[]},{"type":"web_search"},{"type":"function","name":"python","parameters":{"type":"object"}}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"},{"type":"input_text","text":"read"}]}]}`
	h = newVideoRouteHarness(t, true, service.PlatformOpenAI, []service.Account{
		newOAuthVideoTestAccount(923, 1, map[string]any{"alias": "gpt-5.4"}),
		newOAuthVideoTestAccount(924, 2, map[string]any{"alias": "gpt-6.3-astra"}),
	})
	h.upstream.customReply = func(id int64, _ *http.Request, body []byte) *http.Response {
		require.Equal(t, int64(924), id)
		require.NotContains(t, string(body), "image_gen")
		require.Contains(t, string(body), "web_search")
		require.Contains(t, string(body), "python_tool")
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"resp_tools","model":"gpt-6.3-astra","status":"completed","output":[{"type":"function_call","call_id":"call_1","name":"python_tool","arguments":"{}"}]}`))}
	}
	result := mediaPost(t, h, "alice", withVideo, 200)
	require.Equal(t, "python", gjson.Get(result, "output.0.name").String())
	require.Equal(t, "alias", gjson.Get(result, "model").String())
}

func TestGatewayMediaFailoverAndProxyBinding(t *testing.T) {
	const body = `{"model":"gpt-6.3-astra","tools":[{"type":"video_read","execution":"client"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"},{"type":"input_text","text":"read"}]}]}`
	a := newOAuthVideoTestAccount(925, 1, nil)
	b := newOAuthVideoTestAccount(926, 2, nil)
	h := newVideoRouteHarness(t, true, service.PlatformOpenAI, []service.Account{a, b})
	h.upstream.customReply = func(_ int64, _ *http.Request, _ []byte) *http.Response {
		if len(h.upstream.snapshot()) == 1 {
			return &http.Response{StatusCode: 502, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"temporary upstream error"}}`))}
		}
		return nil
	}
	mediaPost(t, h, "alice", body, 200)
	calls := h.upstream.snapshot()
	require.Len(t, calls, 2)
	require.NotEqual(t, calls[0].accountID, calls[1].accountID)
	id := int64(99)
	a.ProxyID = &id
	h = newVideoRouteHarness(t, true, service.PlatformOpenAI, []service.Account{a})
	mediaPost(t, h, "alice", body, 502)
	require.Empty(t, h.upstream.snapshot())
}
