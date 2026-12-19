package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	coderws "github.com/coder/websocket"
)

// A WS request context is not cancelled merely because a hijacked connection
// closes. Keep one reader alive during ticket preparation to observe disconnects
// and answer control pings. Large requests and small control frames have
// separate budgets so an interrupt never needs another full-sized buffer.
const (
	wsControlFrameLimit = 4096
	wsControlQueueSize  = 4
	wsMaxMissedPongs    = 3
	wsPongTimeout       = 5 * time.Second
)

type GatewayPoolWSWaitClient struct {
	ctx      context.Context
	cancel   context.CancelFunc
	conn     *coderws.Conn
	frames   chan openAIWSClientReadResult
	controls chan openAIWSClientReadResult
	activity atomic.Uint64
	readDone chan struct{}
	pingDone chan struct{}
}

func StartGatewayPoolWSWaitClient(ctx context.Context, conn *coderws.Conn) *GatewayPoolWSWaitClient {
	return startWSWaitClient(ctx, conn, gatewayPoolWaitKeepaliveInterval, wsPongTimeout)
}

func startWSWaitClient(ctx context.Context, conn *coderws.Conn, interval, timeout time.Duration) *GatewayPoolWSWaitClient {
	ctx, cancel := context.WithCancel(ctx)
	client := &GatewayPoolWSWaitClient{
		ctx: ctx, cancel: cancel, conn: conn,
		frames:   make(chan openAIWSClientReadResult, 1),
		controls: make(chan openAIWSClientReadResult, wsControlQueueSize),
		readDone: make(chan struct{}),
		pingDone: make(chan struct{}),
	}
	go client.read()
	go client.ping(interval, timeout)
	return client
}

func (client *GatewayPoolWSWaitClient) Context() context.Context { return client.ctx }

// ReadInterrupt never consumes a pipelined create. Unlike Read it is scoped
// to the active response; cancellation leaves the underlying reader alive.
func (client *GatewayPoolWSWaitClient) ReadInterrupt(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-client.ctx.Done():
		return nil, client.ctx.Err()
	case f := <-client.controls:
		return f.payload, nil
	}
}

func (client *GatewayPoolWSWaitClient) read() {
	defer close(client.readDone)
	defer client.cancel()
	for {
		// Cancelling coder/websocket's read context would tear down the
		// transport before the lease/idle close frame can be delivered.
		// Close owns the transport and always joins this reader.
		kind, payload, err := client.conn.Read(context.Background())
		if err != nil {
			return
		}
		client.activity.Add(1)
		queue := client.frames
		if len(payload) <= wsControlFrameLimit {
			if _, _, interrupt := bridgeInterrupt(payload); interrupt {
				queue = client.controls
			}
		}
		select {
		case queue <- openAIWSClientReadResult{messageType: kind, payload: payload}:
		default:
			logOpenAIWSModeInfo("ingress_ws_client_queue_full control=%v bytes=%d", queue == client.controls, len(payload))
			_ = client.conn.Close(coderws.StatusTryAgainLater, "client frame queue full; wait for the previous turn")
			return
		}
	}
}

func (client *GatewayPoolWSWaitClient) ping(interval, timeout time.Duration) {
	defer close(client.pingDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var missed int
	var seen uint64
	for {
		select {
		case <-client.ctx.Done():
			return
		case <-ticker.C:
			if n := client.activity.Load(); n != seen {
				seen, missed = n, 0
				continue
			}
			ctx, cancel := context.WithTimeout(client.ctx, timeout)
			err := client.conn.Ping(ctx)
			cancel()
			if err == nil || client.activity.Load() != seen {
				missed = 0
				continue
			}
			if client.ctx.Err() != nil {
				return
			}
			missed++
			if errors.Is(err, context.DeadlineExceeded) && missed < wsMaxMissedPongs {
				continue
			}
			logOpenAIWSModeInfo("ingress_ws_client_ping_failed missed=%d", missed)
			_ = client.conn.Close(coderws.StatusGoingAway, "websocket heartbeat lost")
			client.cancel()
			return
		}
	}
}

func (client *GatewayPoolWSWaitClient) Read(ctx context.Context, timeout time.Duration) (coderws.MessageType, []byte, error) {
	if ctx.Err() != nil {
		return 0, nil, ctx.Err()
	}
	if client.ctx.Err() != nil {
		return 0, nil, client.ctx.Err()
	}
	select {
	case frame := <-client.controls:
		return frame.messageType, frame.payload, frame.err
	default:
	}
	var timer *time.Timer
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timeoutCh = timer.C
		defer timer.Stop()
	}
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case <-client.ctx.Done():
		return 0, nil, client.ctx.Err()
	case <-timeoutCh:
		return 0, nil, NewOpenAIWSClientCloseError(coderws.StatusNormalClosure, "websocket idle timeout", context.DeadlineExceeded)
	case frame := <-client.controls:
		return frame.messageType, frame.payload, frame.err
	case frame := <-client.frames:
		return frame.messageType, frame.payload, frame.err
	}
}

func (client *GatewayPoolWSWaitClient) Close() {
	if errors.Is(context.Cause(client.ctx), ErrOpenAIWSIngressLeaseLost) {
		_ = client.conn.Close(coderws.StatusTryAgainLater, "websocket ingress capacity lease lost; please reconnect")
	}
	client.cancel()
	_ = client.conn.CloseNow()
	<-client.readDone
	<-client.pingDone
}

// A pool rest found while a later bridge turn waits in BeforeTurn replays only
// that turn on the next credential, like a bridge failure. BeforeTurn keeps its
// upstream position before the turn's replay input is built, so build the same
// current-turn payload here from the turn's own inputs.
func gatewayPoolWSTurnRestFailure(err error, turn int, payload []byte, previousResponseID string,
	identitySource []byte, originalModel string, history []json.RawMessage, historyExists bool) error {
	var failure *UpstreamFailoverError
	if turn <= 1 || !errors.As(err, &failure) || failure.Reason != OpenAIGatewayPoolReason {
		return err
	}
	coverage := AnalyzeToolCallOutputContextCoverageBytes(payload)
	needsReplay := previousResponseID != "" || (coverage.HasFunctionCallOutput && !coverage.ContextCoversAllCallIDs)
	items, itemsExist, extractErr := bridgeInputItems(payload, true)
	if extractErr != nil {
		return fmt.Errorf("build websocket http bridge replay input: %w", extractErr)
	}
	input, inputExists := buildOpenAIWSReplayInputSequenceFromItems(history, historyExists, items, itemsExist, needsReplay)
	retryPayload, retrySafe, retryErr := buildOpenAIWSCurrentTurnRetryPayload(identitySource, input, inputExists, originalModel)
	if retryErr != nil {
		return fmt.Errorf("build websocket current-turn failover payload: %w", retryErr)
	}
	if !retrySafe {
		retryPayload = nil
	}
	return newOpenAIWSCurrentTurnFailoverError(err, retryPayload)
}
