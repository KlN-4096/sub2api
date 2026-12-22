package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var errOpenAISSEWSLostCursor = errors.New("upstream rejected the websocket continuation")

// Translate only the transport. The HTTP pipeline still owns staging, client
// keepalives, tool/name restoration, usage parsing and error classification.
// The scanner can be asynchronous: Close interrupts Read, while the request
// owner decides whether to commit the cursor AFTER the SSE handler returns.
type openAISSEWSStream struct {
	ctx          context.Context
	cancel       context.CancelFunc
	lease        *openAIWSConnLease
	timeout      time.Duration
	noteMetadata func([]byte)

	mu       sync.Mutex
	pending  [][]byte
	buf      bytes.Buffer
	next     openAISSEWSCursor
	response string
	delta    bool
	started  bool
	terminal bool
	complete bool
}

func newOpenAISSEWSStream(ctx context.Context, lease *openAIWSConnLease, timeout time.Duration, frame openAISSEWSFrame) *openAISSEWSStream {
	readCtx, cancel := context.WithCancel(ctx)
	return &openAISSEWSStream{
		ctx: readCtx, cancel: cancel, lease: lease, timeout: timeout,
		next: frame.next, delta: frame.reason == "delta",
	}
}

func (b *openAISSEWSStream) Close() error {
	b.cancel()
	return nil
}

func (b *openAISSEWSStream) finish(err error) (reusable bool) {
	b.cancel()
	b.mu.Lock()
	defer b.mu.Unlock()
	// A failed read after a create (including EOF before any answer) does
	// not prove the request was rejected. Do not let HTTP reset/failover
	// retries duplicate it, or replay a tool call buffered before first text.
	var failover *UpstreamFailoverError
	if errors.As(err, &failover) && (!b.terminal || b.started || b.complete || len(b.pending) != 0) {
		failover.RetryableOnSameAccount = false
		failover.SameAccountRetryOnly = false
		failover.ConnectionResetBeforeOutput = false
		failover.NextAccountAction = NextAccountStop
	}
	if err != nil || !b.complete || b.buf.Len() != 0 || len(b.pending) != 0 {
		return false
	}
	if b.next.responseID != "" {
		cursor := b.next
		b.lease.conn.sseBridgeCursor = &cursor
	}
	return true
}

func (b *openAISSEWSStream) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() > 0 {
		return b.buf.Read(p)
	}
	if b.terminal {
		return 0, io.EOF
	}
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	var data []byte
	if len(b.pending) > 0 {
		data, b.pending = b.pending[0], b.pending[1:]
	} else {
		message, err := b.lease.ReadMessageWithContextTimeout(b.ctx, b.timeout)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, fmt.Errorf("read upstream websocket: %w", err)
		}
		data = bytes.TrimSpace(message)
		if !json.Valid(data) {
			docs, ok := splitOpenAIConcatenatedJSONDocuments(data)
			if !ok {
				return 0, errors.New("invalid upstream websocket event JSON")
			}
			data, b.pending = docs[0], docs[1:]
		}
	}
	event := gjson.GetBytes(data, "type").Str
	if event == "" || strings.ContainsAny(event, "\r\n\x00") {
		return 0, errors.New("invalid upstream websocket event type")
	}
	if id := gjson.GetBytes(data, "response.id").Str; id != "" {
		if b.response != "" && b.response != id {
			return 0, errors.New("upstream websocket response changed during a turn")
		}
		b.response = id
	}
	b.terminal = openAIStreamEventTypeIsTerminal(event)
	if !openAIStreamEventIsMetadata(event) && !b.terminal {
		b.started = true
	}
	if !b.started {
		b.started = openAISSEWSWorkReported(data)
	}
	if event == "response.metadata" && b.noteMetadata != nil {
		b.noteMetadata(data)
	}
	if event == "error" || event == "response.failed" {
		code := openAIStreamFailedEventErrorCode(data)
		if code == "" && event == "error" {
			code = gjson.GetBytes(data, "code").Str
		}
		if code == "previous_response_not_found" {
			if b.delta && !b.started && len(b.pending) == 0 {
				return 0, errOpenAISSEWSLostCursor
			}
			// A missing cursor on a full create is not another invitation
			// to retry. Let the normal SSE handler deliver the failure.
			b.started = true
		}
	}
	b.next.observeOutput(event, data)
	if event == "response.completed" || event == "response.done" {
		status := gjson.GetBytes(data, "response.status").Str
		b.complete = (status == "" || status == "completed") && !openAIResponsesCompletedHasError(data)
	}
	// previous_response_id was generated locally. An HTTP client that sent a
	// complete history must not start echoing a socket-local parent ID.
	if b.delta && bytes.Contains(data, []byte(`"previous_response_id"`)) {
		for _, path := range []string{"response.previous_response_id", "previous_response_id"} {
			if gjson.GetBytes(data, path).Type == gjson.String {
				var err error
				data, err = sjson.SetBytes(data, path, nil)
				if err != nil {
					return 0, err
				}
			}
		}
	}
	_, _ = b.buf.WriteString("event: ")
	_, _ = b.buf.WriteString(event)
	_, _ = b.buf.WriteString("\ndata: ")
	if bytes.ContainsAny(data, "\r\n") {
		if err := json.Compact(&b.buf, data); err != nil {
			return 0, err
		}
	} else {
		_, _ = b.buf.Write(data)
	}
	_, _ = b.buf.WriteString("\n\n")
	return b.buf.Read(p)
}

// An explicit rejection is replayable only when it carries no product or
// billing signal, including partial or vendor-specific usage.
func openAISSEWSWorkReported(data []byte) bool {
	root := parseRawJSONView(data)
	for _, obj := range []gjson.Result{root, root.Get("response")} {
		if obj.Get("output.#").Int() > 0 || obj.Get("tool_usage").IsObject() {
			return true
		}
		if usage := obj.Get("usage"); usage.IsObject() && gjsonObjectHasMembers(usage) {
			return true
		}
	}
	return false
}

func (b *openAISSEWSStream) responseForSSE() *http.Response {
	// Handshake headers (including Set-Cookie, Sec-WebSocket-* and a
	// connection-scoped request ID) are not HTTP turn response headers.
	headers := http.Header{"Content-Type": {"text/event-stream"}}
	upstream := b.lease.HandshakeHeaders()
	stageOpenAICodexTurnState(&headers, upstream)
	stageOpenAICodexSafetyBufferingHeaders(&headers, upstream)
	return &http.Response{StatusCode: http.StatusOK, Header: headers, Body: b}
}
