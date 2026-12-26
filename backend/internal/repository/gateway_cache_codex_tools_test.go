package repository

import (
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestCodexToolTurnCacheAcrossWorkers(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	writer, ok := NewGatewayCache(client).(service.CodexToolTurnCache)
	require.True(t, ok)
	reader, ok := NewGatewayCache(client).(service.CodexToolTurnCache)
	require.True(t, ok)
	ctx := t.Context()
	require.NoError(t, writer.StoreCodexToolTurn(ctx, "turn", "1:member", time.Minute))
	get := func() string {
		v, err := reader.GetCodexToolTurn(ctx, "turn")
		require.NoError(t, err)
		return v
	}
	require.Equal(t, "1:member", get())
	require.NoError(t, writer.StoreCodexToolTurn(ctx, "turn", "2:other", time.Minute))
	require.Equal(t, "2:other", get())
	server.FastForward(time.Minute)
	require.Empty(t, get())
}
