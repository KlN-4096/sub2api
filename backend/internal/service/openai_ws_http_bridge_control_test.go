package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type bridgeControlTest struct {
	t    *testing.T
	conn *coderws.Conn
	done chan error
	up   *httpUpstreamRecorder
}

func startBridgeControlTest(t *testing.T, bodies ...io.ReadCloser) *bridgeControlTest {
	t.Helper()
	return startBridgeAccountTest(t, AccountTypeAPIKey, bodies...)
}

func startBridgeAccountTest(t *testing.T, accountType string, bodies ...io.ReadCloser) *bridgeControlTest {
	t.Helper()
	up := &httpUpstreamRecorder{}
	for _, body := range bodies {
		up.responses = append(up.responses, &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: body})
	}
	return startBridgeRecorderTest(t, accountType, up)
}

func startBridgeRecorderTest(t *testing.T, accountType string, up *httpUpstreamRecorder) *bridgeControlTest {
	t.Helper()
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
	cfg.Gateway.OpenAIWS.IngressModeDefault = OpenAIWSIngressModeHTTPBridge
	svc := &OpenAIGatewayService{cfg: cfg, httpUpstream: up, cache: &stubGatewayCache{}, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg)}
	account := &Account{ID: 77, Platform: PlatformOpenAI, Type: accountType, Status: StatusActive, Concurrency: 1, Schedulable: true}
	srv, done := startWSIngressTestServerWithPump(t, svc, account, accountType == AccountTypeOAuth)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return &bridgeControlTest{t, conn, done, up}
}

func (b *bridgeControlTest) send(msg string) {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.t.Context(), 2*time.Second)
	defer cancel()
	require.NoError(b.t, b.conn.Write(ctx, coderws.MessageText, []byte(msg)))
}

func (b *bridgeControlTest) read(kind string) gjson.Result {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.t.Context(), 2*time.Second)
	defer cancel()
	_, p, err := b.conn.Read(ctx)
	require.NoError(b.t, err)
	require.Equal(b.t, kind, gjson.GetBytes(p, "type").String())
	return gjson.ParseBytes(p)
}

func (b *bridgeControlTest) finish() {
	b.t.Helper()
	require.NoError(b.t, b.conn.Close(coderws.StatusNormalClosure, "done"))
	select {
	case err := <-b.done:
		require.NoError(b.t, err)
	case <-time.After(2 * time.Second):
		b.t.Fatal("bridge failed to exit")
	}
}

func controlCompletion(id string) io.ReadCloser {
	return io.NopCloser(strings.NewReader(fmt.Sprintf("data: {\"type\":\"response.completed\",\"response\":{\"id\":%q,\"output\":[]}}\n\n", id)))
}

func TestOpenAIWSHTTPBridgeControlInterrupt(t *testing.T) {
	blocked := &httpBridgeIsolationBody{ctx: t.Context(), closed: make(chan struct{}), prefix: bytes.NewReader([]byte(
		`data: {"type":"response.created","response":{"id":"resp_active"}}` + "\n\n" +
			`data: {"type":"response.output_item.done","item":{"type":"message","id":"msg_done","role":"assistant","status":"completed","content":[{"type":"output_text","text":"keep me"}]}}` + "\n\n" +
			`data: {"type":"response.output_text.delta","delta":"discard me"}` + "\n\n"))}
	t.Cleanup(func() { _ = blocked.Close() })
	b := startBridgeControlTest(t, blocked, controlCompletion("resp_next"))
	b.send(`{"type":"response.create","model":"gpt-5","input":[{"role":"user","content":"seed"}]}`)
	b.read("response.created")
	b.read("response.output_item.done")
	b.read("response.output_text.delta")
	b.send(`{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_stale"}`)
	require.Equal(t, "resp_stale", b.read("response.interrupt.failed").Get("response_id").String())
	b.send(`{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_active"}`)
	require.Equal(t, "resp_active", b.read("response.interrupt.accepted").Get("response_id").String())
	end := b.read("response.incomplete")
	require.Equal(t, "interrupted", end.Get("response.incomplete_details.reason").String())
	require.Equal(t, "resp_active", end.Get("response.id").String())
	require.Equal(t, "[]", end.Get("response.output").Raw)
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_active","input":[{"role":"user","content":"next"}]}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 2)
	require.Contains(t, string(b.up.bodies[1]), "seed")
	require.Equal(t, 1, strings.Count(string(b.up.bodies[1]), "keep me"))
	require.NotContains(t, string(b.up.bodies[1]), "discard me")
	require.Contains(t, string(b.up.bodies[1]), "next")
	select {
	case <-blocked.closed:
	default:
		t.Fatal("upstream not closed")
	}
}

func TestOpenAIWSHTTPBridgeControlToolLoop(t *testing.T) {
	const turns = 8
	var bodies []io.ReadCloser
	for i := range turns {
		progress := fmt.Sprintf(`{"type":"message","role":"assistant","phase":"commentary","id":"msg_%d","content":[{"type":"output_text","text":"progress-%d"}]}`, i, i)
		call := fmt.Sprintf(`{"type":"function_call","id":"fc_%d","call_id":"call_%d","name":"lookup","arguments":"{}","status":"completed"}`, i, i)
		sse := fmt.Sprintf("data: {\"type\":\"response.output_item.done\",\"item\":%s}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":%s}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_%d\",\"output\":[%s,%s]}}\n\n", progress, call, i, progress, call)
		bodies = append(bodies, io.NopCloser(strings.NewReader(sse)))
	}
	b := startBridgeAccountTest(t, AccountTypeOAuth, bodies...)
	for i := range turns {
		if i == 0 {
			b.send(`{"type":"response.create","model":"gpt-5","input":[{"type":"message","role":"user","content":"seed"}]}`)
		} else {
			b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_%d","input":[{"type":"function_call_output","call_id":"call_%d","output":"result-%d"}]}`, i-1, i-1, i-1))
		}
		b.read("response.output_item.done")
		b.read("response.output_item.done")
		b.read("response.completed")
	}
	b.finish()
	require.Len(t, b.up.bodies, turns)
	for i, body := range b.up.bodies {
		items := gjson.GetBytes(body, "input").Array()
		require.Len(t, items, 1+3*i)
		for j := 0; j < i; j++ {
			require.Equal(t, fmt.Sprintf("progress-%d", j), items[3*j+1].Get("content.0.text").String())
			require.Equal(t, "commentary", items[3*j+1].Get("phase").String())
			require.Equal(t, fmt.Sprintf("call_%d", j), items[3*j+2].Get("call_id").String())
			require.Equal(t, fmt.Sprintf("result-%d", j), items[3*j+3].Get("output").String())
		}
	}
}

func TestOpenAIWSHTTPBridgeControlConcurrentFinish(t *testing.T) {
	for i := 0; i < 12; i++ {
		release := make(chan struct{})
		body := &httpBridgeIsolationBody{
			ctx: t.Context(), closed: make(chan struct{}), release: release,
			prefix: bytes.NewReader([]byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_a\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n")),
			suffix: bytes.NewReader([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_a\",\"output\":[]}}\n\n")),
		}
		b := startBridgeControlTest(t, body, controlCompletion("resp_b"))
		b.send(`{"type":"response.create","model":"gpt-5","input":"first"}`)
		b.read("response.created")
		b.read("response.output_text.delta")
		b.send(`{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_a"}`)
		close(release)
		var kinds []string
		for range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			_, data, err := b.conn.Read(ctx)
			cancel()
			require.NoError(t, err)
			kinds = append(kinds, gjson.GetBytes(data, "type").String())
		}
		require.Contains(t, [][]string{
			{"response.completed", "response.interrupt.accepted"},
			{"response.interrupt.accepted", "response.incomplete"},
		}, kinds)
		b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_a","input":"next"}`)
		require.Equal(t, "resp_b", b.read("response.completed").Get("response.id").String())
		b.finish()
		require.Len(t, b.up.bodies, 2)
	}
}

// Model the Codex continuation contract: the next frame omits the previous
// request AND its completed outputs. The same item arrives in two SSE events.
func TestOpenAIWSHTTPBridgeControlIncrementalSession(t *testing.T) {
	const turns = 48
	var bodies []io.ReadCloser
	for i := 0; i < turns; i++ {
		item := fmt.Sprintf(`{"type":"message","role":"assistant","id":"msg_%d","status":"completed","content":[{"type":"output_text","text":"answer-%03d"}]}`, i, i)
		sse := fmt.Sprintf("data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_%d\"}}\n\n"+
			"data: {\"type\":\"response.output_item.done\",\"item\":%s}\n\n"+
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_%d\",\"output\":[%s]}}\n\n", i, item, i, item)
		bodies = append(bodies, io.NopCloser(strings.NewReader(sse)))
	}
	b := startBridgeControlTest(t, bodies...)
	clientBytes := 0
	for i := 0; i < turns; i++ {
		parent := ""
		if i > 0 {
			parent = fmt.Sprintf(`,"previous_response_id":"resp_%d"`, i-1)
		}
		frame := fmt.Sprintf(`{"type":"response.create","model":"gpt-5"%s,"input":[{"type":"message","role":"user","content":"question-%03d"}]}`, parent, i)
		clientBytes += len(frame)
		b.send(frame)
		b.read("response.created")
		b.read("response.output_item.done")
		require.Equal(t, fmt.Sprintf("resp_%d", i), b.read("response.completed").Get("response.id").String())
	}
	b.finish()
	require.Len(t, b.up.bodies, turns)
	postBytes := 0
	for i, body := range b.up.bodies {
		postBytes += len(body)
		items := gjson.GetBytes(body, "input").Array()
		require.Len(t, items, 2*i+1, "turn %d: duplicated or dropped history", i)
		for j := 0; j <= i; j++ {
			require.Equal(t, fmt.Sprintf("question-%03d", j), items[2*j].Get("content").String())
			if j < i {
				require.Equal(t, fmt.Sprintf("answer-%03d", j), items[2*j+1].Get("content.0.text").String())
			}
		}
	}
	t.Logf("one socket: %d turns, client=%d bytes, upstream=%d bytes before compression", turns, clientBytes, postBytes)
}

func TestOpenAIWSHTTPBridgeControlLateInterrupt(t *testing.T) {
	b := startBridgeControlTest(t, controlCompletion("resp_finished"), controlCompletion("resp_next"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_finished"}`)
	b.read("response.interrupt.accepted")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_finished","input":[]}`)
	b.read("response.completed")
	b.finish()
	require.Contains(t, string(b.up.bodies[1]), "seed")
}

func TestOpenAIWSHTTPBridgeControlQueuedCreateThenInterrupt(t *testing.T) {
	blocked := &httpBridgeIsolationBody{ctx: t.Context(), closed: make(chan struct{}), prefix: bytes.NewReader([]byte(
		"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_active\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"unfinished\"}\n\n"))}
	defer func() { _ = blocked.Close() }()
	b := startBridgeAccountTest(t, AccountTypeOAuth, blocked, controlCompletion("resp_next"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"seed"}`)
	b.read("response.created")
	b.read("response.output_text.delta")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_active","input":"queued"}`)
	b.send(`{"type":"response.interrupt","response_id":"resp_active","mode":"discard_partial_items"}`)
	b.read("response.interrupt.accepted")
	b.read("response.incomplete")
	require.Equal(t, "resp_next", b.read("response.completed").Get("response.id").String())
	b.finish()
	require.Len(t, b.up.bodies, 2)
	require.Contains(t, string(b.up.bodies[1]), "queued")
	require.NotContains(t, string(b.up.bodies[1]), "unfinished")
}

func TestOpenAIWSHTTPBridgeControlFailedDeltaPreservesParent(t *testing.T) {
	failure := io.NopCloser(strings.NewReader(`data: {"type":"response.failed","response":{"id":"resp_bad","error":{"type":"invalid_request_error","code":"invalid_value","message":"invalid input"}}}` + "\n\n"))
	b := startBridgeAccountTest(t, AccountTypeOAuth, controlCompletion("resp_good"), failure, controlCompletion("resp_retry"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"keep-seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_good","input":"bad-input"}`)
	b.read("response.failed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_good","input":"corrected"}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 3)
	require.Contains(t, string(b.up.bodies[2]), "keep-seed")
	require.NotContains(t, string(b.up.bodies[2]), "bad-input")
}

func TestOpenAIWSHTTPBridgeControlHTTPRejectionPreservesParent(t *testing.T) {
	up := &httpUpstreamRecorder{responses: []*http.Response{
		{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: controlCompletion("resp_good")},
		{StatusCode: 400, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"type":"invalid_request_error","code":"invalid_value","message":"invalid input"}}`))},
		{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: controlCompletion("resp_retry")},
	}}
	b := startBridgeRecorderTest(t, AccountTypeOAuth, up)
	b.send(`{"type":"response.create","model":"gpt-5","input":"seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_good","input":"bad"}`)
	require.Equal(t, int64(400), b.read("error").Get("status").Int())
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_good","input":"retry"}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, up.bodies, 3)
	require.Contains(t, string(up.bodies[2]), "seed")
	require.NotContains(t, string(up.bodies[2]), `"bad"`)
}

func TestOpenAIWSHTTPBridgeControlStringAndNullDelta(t *testing.T) {
	b := startBridgeAccountTest(t, AccountTypeOAuth, controlCompletion("resp_one"), controlCompletion("resp_two"), controlCompletion("resp_three"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_one","input":"delta"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_two","input":null}`)
	b.read("response.completed")
	b.finish()
	for _, body := range b.up.bodies[1:] {
		items := gjson.GetBytes(body, "input").Array()
		require.Len(t, items, 2)
		for i, want := range []string{"seed", "delta"} {
			require.Equal(t, "user", items[i].Get("role").String(), "a string is not a valid Responses input array element")
			require.Equal(t, want, items[i].Get("content").String())
		}
	}
}

func TestOpenAIWSHTTPBridgeControlOrphanToolDoesNotAdvance(t *testing.T) {
	b := startBridgeAccountTest(t, AccountTypeOAuth, controlCompletion("resp_one"), controlCompletion("resp_next"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_one","input":[{"type":"function_call_output","call_id":"no_such_call","output":"orphan"}]}`)
	require.Equal(t, "missing_tool_call", b.read("error").Get("error.code").String())
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_one","input":"corrected"}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 2)
	require.Contains(t, string(b.up.bodies[1]), "seed")
	require.NotContains(t, string(b.up.bodies[1]), "orphan")
}

func TestOpenAIWSHTTPBridgeControlBatchedPrewarm(t *testing.T) {
	b := startBridgeAccountTest(t, AccountTypeOAuth, controlCompletion("resp_real"))
	var parent string
	for i := range 8 {
		b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5"%s,"generate":false,"input":[{"role":"user","content":"chunk-%d"}]}`, parent, i))
		id := b.read("response.created").Get("response.id").String()
		require.Equal(t, id, b.read("response.completed").Get("response.id").String())
		parent = fmt.Sprintf(`,"previous_response_id":%q`, id)
	}
	b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5"%s,"input":[]}`, parent))
	require.Equal(t, "resp_real", b.read("response.completed").Get("response.id").String())
	b.finish()
	require.Len(t, b.up.bodies, 1)
	items := gjson.GetBytes(b.up.bodies[0], "input").Array()
	require.Len(t, items, 8)
	for i, item := range items {
		require.Equal(t, fmt.Sprintf("chunk-%d", i), item.Get("content").String())
	}
}

func TestOpenAIWSHTTPBridgeControlPrewarm(t *testing.T) {
	b := startBridgeControlTest(t, controlCompletion("resp_real"))
	b.send(`{"type":"response.create","model":"gpt-5","generate":false,"input":[]}`)
	id := b.read("response.created").Get("response.id").String()
	require.NotEmpty(t, id)
	require.Equal(t, id, b.read("response.completed").Get("response.id").String())
	b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5","previous_response_id":%q,"input":"real"}`, id))
	require.Equal(t, "resp_real", b.read("response.completed").Get("response.id").String())
	b.finish()
	require.Len(t, b.up.bodies, 1)
	require.Contains(t, string(b.up.bodies[0]), "real")
	require.NotContains(t, string(b.up.bodies[0]), id)
}

func TestOpenAIWSHTTPBridgeControlEmptyThenFull(t *testing.T) {
	b := startBridgeControlTest(t, controlCompletion("resp_real"))
	b.send(`{"type":"response.create","model":"gpt-5","input":[]}`)
	require.Equal(t, "missing_input", b.read("error").Get("error.code").String())
	b.send(`{"type":"response.create","model":"gpt-5","input":"real"}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 1)
	require.Contains(t, string(b.up.bodies[0]), "real")
}

func TestOpenAIWSHTTPBridgeControlRejectedTurnPreservesParent(t *testing.T) {
	b := startBridgeControlTest(t, controlCompletion("resp_good"), controlCompletion("resp_retry"))
	b.send(`{"type":"response.create","model":"gpt-5","input":"keep-seed"}`)
	b.read("response.completed")
	b.send(`{"type":"response.create","model":"gpt-5","input":[]}`)
	b.read("error")
	b.send(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp_good","input":"delta"}`)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 2)
	require.Contains(t, string(b.up.bodies[1]), "keep-seed")
}

func TestOpenAIWSHTTPBridgeControlLargeDeltaAfterInterrupt(t *testing.T) {
	// The initial request is larger than the legacy 16 MiB threshold. Keep the
	// fixture on loopback, with no external endpoint or real credentials.
	const size = 20 << 20
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	blocked := &httpBridgeIsolationBody{ctx: ctx, closed: make(chan struct{}), prefix: bytes.NewReader([]byte(
		"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_large\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"unfinished\"}\n\n"))}
	defer func() { _ = blocked.Close() }()
	b := startBridgeAccountTest(t, AccountTypeOAuth, blocked, controlCompletion("resp_resumed"))
	conn, up := b.conn, b.up
	seed := `{"type":"response.create","model":"gpt-5","input":[{"type":"message","role":"user","content":"` + strings.Repeat("a", size) + `"}]}`
	require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(seed)))
	_, frame, err := conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "response.created", gjson.GetBytes(frame, "type").String())
	b.read("response.output_text.delta")
	interrupt := `{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_large"}`
	started := time.Now()
	b.send(interrupt)
	b.read("response.interrupt.accepted")
	b.read("response.incomplete")
	latency := time.Since(started)
	delta := `{"type":"response.create","model":"gpt-5","previous_response_id":"resp_large","input":[{"type":"message","role":"user","content":"continue"}]}`
	b.send(delta)
	_, frame, err = conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "resp_resumed", gjson.GetBytes(frame, "response.id").String())
	b.finish()
	require.Len(t, up.bodies, 2)
	input := gjson.GetBytes(up.bodies[1], "input").Array()
	require.Len(t, input, 2)
	require.Len(t, input[0].Get("content").String(), size)
	require.Equal(t, "continue", input[1].Get("content").String())
	t.Logf("20MiB session: initial=%d interrupt=%d delta=%d upstream_json=%d local_interrupt=%s", len(seed), len(interrupt), len(delta), len(up.bodies[1]), latency)
}

func TestOpenAIWSHTTPBridgeControlDeltaBytes(t *testing.T) {
	first := `data: {"type":"response.completed","response":{"id":"resp_first","output":[{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"first answer"}]}]}}`
	b := startBridgeControlTest(t, io.NopCloser(strings.NewReader(first+"\n\n")), controlCompletion("resp_next"))
	seed := strings.Repeat("a", 20000)
	warm := fmt.Sprintf(`{"type":"response.create","model":"gpt-5","generate":false,"input":[{"role":"user","content":%q}]}`, seed)
	b.send(warm)
	id := b.read("response.created").Get("response.id").String()
	b.read("response.completed")
	b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5","previous_response_id":%q,"input":[]}`, id))
	b.read("response.completed")
	delta := `{"type":"response.create","model":"gpt-5","previous_response_id":"resp_first","input":[{"role":"user","content":"followup"}]}`
	b.send(delta)
	b.read("response.completed")
	b.finish()
	require.Len(t, b.up.bodies, 2)
	for _, body := range b.up.bodies {
		require.Equal(t, 1, strings.Count(string(body), seed))
		require.False(t, gjson.GetBytes(body, "previous_response_id").Exists())
	}
	require.Contains(t, string(b.up.bodies[1]), "first answer")
	require.Contains(t, string(b.up.bodies[1]), "followup")
	t.Logf("client warmup=%d delta=%d upstream replay=%d (uncompressed JSON)", len(warm), len(delta), len(b.up.bodies[1]))
}

// Keep the entire run on one real socket. A self-contained request periodically
// starts a new history so the recorder doesn't retain a quadratic test fixture.
func TestWSBridgeEndurance(t *testing.T) {
	const turns, window = 2000, 40
	bodies := make([]io.ReadCloser, turns)
	for i := range turns {
		if i%2 == 0 {
			bodies[i] = &httpBridgeIsolationBody{ctx: t.Context(), closed: make(chan struct{}), prefix: bytes.NewReader([]byte(fmt.Sprintf(
				"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_%d\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n", i)))}
		} else {
			bodies[i] = io.NopCloser(strings.NewReader(fmt.Sprintf(
				"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_%d\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_%d\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"answer-%d\"}]}}\n\n", i, i, i)))
		}
	}
	b := startBridgeAccountTest(t, AccountTypeOAuth, bodies...)
	for i := range turns {
		parent := ""
		if i%window != 0 {
			parent = fmt.Sprintf(`,"previous_response_id":"resp_%d"`, i-1)
		}
		b.send(fmt.Sprintf(`{"type":"response.create","model":"gpt-5"%s,"input":[{"role":"user","content":"q-%d"}]}`, parent, i))
		id := fmt.Sprintf("resp_%d", i)
		require.Equal(t, id, b.read("response.created").Get("response.id").String())
		if i%2 == 0 {
			b.read("response.output_text.delta")
			b.send(fmt.Sprintf(`{"type":"response.interrupt","mode":"discard_partial_items","response_id":%q}`, id))
			require.Equal(t, id, b.read("response.interrupt.accepted").Get("response_id").String())
			require.Equal(t, id, b.read("response.incomplete").Get("response.id").String())
		} else {
			require.Equal(t, id, b.read("response.completed").Get("response.id").String())
		}
	}
	b.finish()
	require.Len(t, b.up.bodies, turns)
	for i, body := range b.up.bodies {
		items := gjson.GetBytes(body, "input").Array()
		n := i % window
		require.Len(t, items, 1+n+n/2, "turn %d", i)
		require.Equal(t, fmt.Sprintf("q-%d", i-n), items[0].Get("content").String())
		require.Equal(t, fmt.Sprintf("q-%d", i), items[len(items)-1].Get("content").String())
		require.NotContains(t, string(body), `"partial"`)
		if n > 0 && i%2 == 0 {
			require.Equal(t, fmt.Sprintf("answer-%d", i-1), items[len(items)-2].Get("content").String())
		}
	}
	t.Logf("one socket: %d turns, %d interrupts, %d HTTP requests", turns, turns/2, len(b.up.bodies))
}
