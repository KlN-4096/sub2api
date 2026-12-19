package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/requestmodel"
	coderws "github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

// One outstanding read, started only after output commits the attempt. A
// pending read belongs to the socket, never to a cancellable HTTP turn.
type bridgeClientControl struct {
	conn          *coderws.Conn
	read          func(context.Context, time.Duration) (coderws.MessageType, []byte, error)
	readInterrupt func(context.Context) ([]byte, error)
	pending       chan openAIWSClientReadResult
	writeTimeout  time.Duration
}

func bridgeInterrupt(frame []byte) (id string, valid, interrupt bool) {
	if gjson.Get(openAIWSPayloadStringView(frame), "type").String() != "response.interrupt" {
		return "", false, false
	}
	if !json.Valid(frame) {
		return "", false, true
	}
	if _, conflict := requestmodel.ConflictingField("application/json", frame); conflict {
		return "", false, true
	}
	target := gjson.GetBytes(frame, "response_id")
	if target.Type != gjson.String || target.Str == "" {
		return "", false, true
	}
	mode := gjson.GetBytes(frame, "mode")
	return target.Str, !mode.Exists() || mode.Str == "discard_partial_items", true
}

var errBridgeInterrupt = errors.New("client interrupted HTTP bridge response")
var errBridgeRequestRejected = errors.New("HTTP bridge request rejected")

const bridgeMissingInputEvent = `{"type":"error","sequence_number":0,"status":400,"error":{"type":"invalid_request_error","code":"missing_input","message":"Missing input; send full input or a resolvable previous_response_id"}}`
const bridgeMissingToolEvent = `{"type":"error","sequence_number":0,"status":400,"error":{"type":"invalid_request_error","code":"missing_tool_call","message":"No matching tool call in bridge history. Resend full input with matching tool calls."}}`
const bridgeBusyEvent = `{"type":"error","sequence_number":0,"status":429,"headers":{"retry-after":"1"},"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Concurrent request limit reached. Retry this turn later."}}`

// A scalar input is shorthand for a user message, not a valid array item.
// A null delta, like an omitted input, contributes nothing to a known parent.
func bridgeInputItems(payload []byte, openAI bool) ([]json.RawMessage, bool, error) {
	if openAI {
		v := gjson.Get(openAIWSPayloadStringView(payload), "input")
		switch v.Type {
		case gjson.Null:
			return nil, false, nil
		case gjson.String:
			if strings.TrimSpace(v.Str) == "" {
				return nil, false, nil
			}
			item := json.RawMessage(`{"type":"message","role":"user","content":` + v.Raw + `}`)
			return []json.RawMessage{item}, true, nil
		}
	}
	return openAIWSExtractNormalizedInputSequence(payload)
}

func (b *bridgeClientControl) next(ctx context.Context, idle time.Duration, lastID string, allowInterrupt bool, read func() ([]byte, error), write func([]byte) error) ([]byte, error) {
	for {
		var frame []byte
		var err error
		if b.pending != nil {
			frame, err = b.take(ctx, idle)
			if b.readInterrupt != nil && errors.Is(err, context.Canceled) && ctx.Err() == nil {
				// The previous HTTP response finished without an interrupt.
				continue
			}
		} else {
			frame, err = read()
		}
		if err != nil || !allowInterrupt {
			return frame, err
		}
		target, valid, interrupt := bridgeInterrupt(frame)
		if !interrupt {
			return frame, nil
		}
		// Completion won the race. Never emit another terminal frame.
		if err := write(bridgeInterruptAck(target, valid && target == lastID)); err != nil {
			return nil, err
		}
	}
}

func bridgeHasInput(payload []byte) bool {
	body := openAIWSPayloadStringView(payload)
	for _, field := range []string{"input", "prompt", "conversation"} {
		v := gjson.Get(body, field)
		if v.Type == gjson.String && strings.TrimSpace(v.Str) != "" {
			return true
		}
		if v.IsObject() || (v.IsArray() && v.Get("0").Exists()) {
			return true
		}
	}
	return false
}

func (b *bridgeClientControl) watch(ctx, streamCtx context.Context, id string, cancel context.CancelCauseFunc) {
	if b.pending != nil || id == "" {
		return
	}
	ch := make(chan openAIWSClientReadResult, 1)
	b.pending = ch
	go func() {
		for {
			var f openAIWSClientReadResult
			if b.readInterrupt != nil {
				f.payload, f.err = b.readInterrupt(streamCtx)
			} else if b.read != nil {
				f.messageType, f.payload, f.err = b.read(ctx, 0)
			} else {
				f.messageType, f.payload, f.err = b.conn.Read(context.Background())
			}
			if f.err != nil {
				ch <- f
				return
			}
			target, ok, interrupt := bridgeInterrupt(f.payload)
			if !interrupt || (ok && target == id) {
				if interrupt {
					cancel(errBridgeInterrupt)
				}
				ch <- f
				return
			}
			// A stale command must not prevent a subsequent valid interrupt.
			// Only write the control frame here; never access mutable Gin state.
			writeCtx, stop := context.WithTimeout(ctx, b.writeTimeout)
			err := b.conn.Write(writeCtx, coderws.MessageText, bridgeInterruptAck(target, false))
			stop()
			if err != nil {
				ch <- openAIWSClientReadResult{err: fmt.Errorf("reject bridge interrupt: %w", err)}
				return
			}
		}
	}()
}

func (b *bridgeClientControl) take(ctx context.Context, idle time.Duration) ([]byte, error) {
	var timeout <-chan time.Time
	if idle > 0 {
		timer := time.NewTimer(idle)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case f := <-b.pending:
		b.pending = nil
		return f.payload, f.err
	case <-timeout:
		return nil, b.close(coderws.StatusNormalClosure, "websocket idle timeout", context.DeadlineExceeded)
	case <-ctx.Done():
		cause := context.Cause(ctx)
		if errors.Is(cause, ErrOpenAIWSIngressLeaseLost) {
			return nil, b.close(coderws.StatusTryAgainLater, "websocket ingress capacity lease lost; please reconnect", cause)
		}
		return nil, b.close(coderws.StatusGoingAway, "websocket request canceled", cause)
	}
}

func (b *bridgeClientControl) close(status coderws.StatusCode, reason string, cause error) error {
	_ = b.conn.Close(status, reason)
	_ = b.conn.CloseNow()
	return NewOpenAIWSClientCloseError(status, reason, cause)
}

func bridgeInterruptAck(id string, accepted bool) []byte {
	kind := "response.interrupt.failed"
	if accepted {
		kind = "response.interrupt.accepted"
	}
	body, _ := json.Marshal(map[string]any{"type": kind, "response_id": id})
	return body
}

func bridgeLocalEvent(id, model, status string, createdAt, seq int64) []byte {
	response := map[string]any{"id": id, "model": model, "object": "response", "created_at": createdAt, "status": status, "output": []any{}}
	kind := "response." + status
	if status == "in_progress" {
		kind = "response.created"
	}
	if status == "incomplete" {
		response["incomplete_details"] = map[string]string{"reason": "interrupted"}
	}
	body, _ := json.Marshal(map[string]any{"type": kind, "sequence_number": seq, "response": response})
	return body
}

func bridgePrewarm(model string, write func([]byte) error) (*OpenAIForwardResult, error) {
	id := "resp_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	now := time.Now().Unix()
	for i, status := range []string{"in_progress", "completed"} {
		if err := write(bridgeLocalEvent(id, model, status, now, int64(i))); err != nil {
			return nil, err
		}
	}
	return &OpenAIForwardResult{RequestID: id, Model: model, OpenAIWSMode: true, UpstreamTerminalEvent: "response.completed"}, nil
}
