package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

func TestGatewayPoolWSWaitControlBurst(t *testing.T) {
	ready := make(chan *GatewayPoolWSWaitClient, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		client := StartGatewayPoolWSWaitClient(r.Context(), conn)
		defer client.Close()
		ready <- client
		<-client.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	client := <-ready
	go func() { _, _, _ = conn.Read(ctx) }()
	create := `{"type":"response.create","input":"queued"}`
	interrupt := `{"type":"response.interrupt","response_id":"resp_current","mode":"discard_partial_items"}`
	for _, f := range []string{create, interrupt} {
		require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(f)))
	}
	require.NoError(t, conn.Ping(ctx), "saturated application queue must not hide control frames")
	for _, want := range []string{interrupt, create} {
		_, got, err := client.Read(ctx, time.Second)
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
}

func TestGatewayPoolWSWaitDetectsDisconnectBeforeUpstreamResponse(t *testing.T) {
	waiting := make(chan *GatewayPoolWSWaitClient, 1)
	finished := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		client := StartGatewayPoolWSWaitClient(r.Context(), conn)
		waiting <- client
		<-client.Context().Done()
		client.Close()
		close(finished)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	client := <-waiting
	require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte("next-turn")))
	kind, payload, err := client.Read(ctx, time.Second)
	require.NoError(t, err)
	require.Equal(t, coderws.MessageText, kind)
	require.Equal(t, "next-turn", string(payload))
	// The dedicated read pump also handles client control pings while no
	// inference response and no next application frame are available.
	readDone := make(chan struct{})
	go func() { _, _, _ = conn.Read(ctx); close(readDone) }()
	require.NoError(t, conn.Ping(ctx))
	require.NoError(t, conn.CloseNow())
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("disconnect left ticket preparation alive")
	}
	<-readDone
}

func TestGatewayPoolWSWaitLeaseLoss(t *testing.T) {
	ready := make(chan context.CancelCauseFunc, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		ctx, cancel := context.WithCancelCause(r.Context())
		client := StartGatewayPoolWSWaitClient(ctx, conn)
		defer client.Close()
		ready <- cancel
		<-client.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	(<-ready)(ErrOpenAIWSIngressLeaseLost)
	_, _, err = conn.Read(ctx)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "lease loss must be visible: %v", err)
}

func TestGatewayPoolWSWaitHeartbeat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		client := startWSWaitClient(r.Context(), conn, 80*time.Millisecond, 60*time.Millisecond)
		defer client.Close()
		<-client.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var pings atomic.Int32
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), &coderws.DialOptions{
		// Two lost replies, one success, then a silent peer. A single missed
		// pong or a cumulative counter would cut the healthy session short.
		OnPingReceived: func(context.Context, []byte) bool { return pings.Add(1) == 3 },
	})
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	_, _, err = conn.Read(ctx)
	require.Equal(t, coderws.StatusGoingAway, coderws.CloseStatus(err), "expected a heartbeat close: %v", err)
	require.Equal(t, int32(3+wsMaxMissedPongs), pings.Load())
}
