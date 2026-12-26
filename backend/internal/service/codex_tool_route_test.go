package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCodexToolIngressTurn(t *testing.T) {
	const header = `{"thread_id":"client-A","turn_id":"turn-2","request_kind":"turn","root_turn_id":"parent"}`
	want := CodexToolTurn{"client-A", "turn-2"}
	require.Equal(t, want, CodexToolIngressTurn([]byte(`{}`), header))
	require.Equal(t, want, CodexToolIngressTurn([]byte(`{"client_metadata":{"x-codex-turn-metadata":"{\"thread_id\":\"client-A\",\"turn_id\":\"turn-2\"}"}}`), ""))
	require.Equal(t, want, CodexToolIngressTurn([]byte(`{"client_metadata":{"thread_id":"client-A","turn_id":"turn-2"}}`), ""))
	require.Zero(t, CodexToolIngressTurn([]byte(`{"client_metadata":{"thread_id":"client-B"}}`), header))
	require.Zero(t, CodexToolIngressTurn([]byte(`{"client_metadata":{"thread_id":"client-A","turn_id":"next"}}`), header))
	require.Zero(t, CodexToolIngressTurn([]byte(`{"prompt_cache_key":"client-A","client_metadata":{"root_turn_id":"parent"}}`), ""))
	require.Zero(t, CodexToolIngressTurn([]byte(`{}`), `{"thread_id":"client-A","turn_id":"x","request_kind":"compact"}`))
	require.Zero(t, CodexToolIngressTurn([]byte(`{}`), `{"thread_id":"bad:thread","turn_id":"x"}`))
	require.Zero(t, CodexToolIngressTurn([]byte(`{"type":"response.create","generate":false,"client_metadata":{"thread_id":"first","turn_id":"one"}}`), ""))
	require.Zero(t, CodexToolIngressTurn([]byte(`{"type":"response.create","generate":false}`), header))
}
