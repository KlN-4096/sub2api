package routes

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	testSoundTask = "audiogen_1234567890abcdef1234567890abcdef"
	testSoundURL  = "https://sdmnt01.oaiusercontent.com/files/12345678-1234-1234-1234-123456789abc/raw?sig=PRIVATE"
	testSoundArgs = `{"caption":{"description":"one tap"},"seconds":1}`
)

func testSoundWAV() []byte {
	wav := append([]byte("RIFF....WAVEfmt \x10\x00\x00\x00\x01\x00\x02\x00\x80\xbb\x00\x00\x00\xee\x02\x00\x04\x00\x10\x00data...."), make([]byte, 192000)...)
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	binary.LittleEndian.PutUint32(wav[40:], uint32(len(wav)-44))
	return wav
}

func testSoundReceipt() string {
	return fmt.Sprintf(`{"isError":false,"structuredContent":null,"content":[
		{"type":"resource_link","name":"sound-1s-123456abcdef.wav","mimeType":"audio/wav","size":192044,"uri":"sediment://file_PRIVATE","_meta":{"openai/downloadUrl":%q}},
		{"type":"resource_link","name":"sound-1s-123456abcdef.dat","mimeType":"application/octet-stream","size":13985,"uri":"sediment://file_PRIVATE2","_meta":{"openai/downloadUrl":"https://example.org/PRIVATE"}},
		{"type":"text","text":"PRIVATE notification"},{"type":"text","text":"Task ID: %s"}]}`, testSoundURL, testSoundTask)
}

func TestCodexToolsSoundLinkedReceipt(t *testing.T) {
	h, db := toolHarness(t)
	const alice, bob = "sk-video-alice", "sk-video-bob"
	grantTools(t, h, "sound_generate_audio", "sound_get_audio_result")
	original := h.upstream.customReply
	wav := testSoundWAV()
	var writes, reads, downloads int
	h.upstream.customReply = func(accountID int64, r *http.Request, body []byte) *http.Response {
		if r.Method == http.MethodGet {
			downloads++
			require.Equal(t, testSoundURL, r.URL.String())
			require.True(t, service.HTTPUpstreamPublicHostsOnly(r.Context()))
			require.True(t, service.HTTPUpstreamRedirectsDisabled(r.Context()))
			for _, key := range []string{"Authorization", "Cookie", "ChatGPT-Account-ID", "Mcp-Session-Id"} {
				require.Empty(t, r.Header.Get(key))
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"audio/wav"}},
				ContentLength: int64(len(wav)), Body: io.NopCloser(bytes.NewReader(wav))}
		}
		id := gjson.GetBytes(body, "id").Raw
		switch gjson.GetBytes(body, "method").String() {
		case "tools/list":
			return toolRPCResponse(id, strings.Replace(mockToolCatalog, `{"tools":[`, `{"tools":[
				{"name":"sound.get_audio_result","inputSchema":{"type":"object","properties":{"task_id":{}},"required":["task_id"]},"_meta":{"_codex_apps":{"resource_uri":"/sound/get"}}},`, 1))
		case "tools/call":
			switch gjson.GetBytes(body, "params.name").String() {
			case "sound.generate_audio":
				writes++
			case "sound.get_audio_result":
				reads++
				require.JSONEq(t, `{"task_id":"`+testSoundTask+`"}`, gjson.GetBytes(body, "params.arguments").Raw)
			default:
				t.Error("unexpected tool call")
			}
			return toolRPCResponse(id, testSoundReceipt())
		}
		return original(accountID, r, body)
	}
	first := callRPC(t, h, alice, "sound_generate_audio", testSoundArgs)
	require.False(t, first.Get("isError").Bool(), first.Get("content.0.text").String())
	require.Equal(t, "ok", db.calls[0].Status)
	id := first.Get("structuredContent.task_id").String()
	require.Regexp(t, `^snd_[0-9a-f]{32}$`, id)
	check := func(r gjson.Result) {
		t.Helper()
		require.Equal(t, id, r.Get("structuredContent.task_id").String())
		require.Equal(t, "completed", r.Get("structuredContent.status").String())
		require.Equal(t, "audio", r.Get("content.1.type").String())
		require.Equal(t, "audio/wav", r.Get("content.1.mimeType").String())
		require.Equal(t, base64.StdEncoding.EncodeToString(wav), r.Get("content.1.data").String())
		require.False(t, r.Get("content.2").Exists())
		require.NotContains(t, r.Raw, "sediment:")
		require.NotContains(t, r.Raw, testSoundTask)
	}
	check(first)
	list := callRPC(t, h, alice, "list_my_resources", `{}`)
	require.Contains(t, list.Raw, id)
	require.NotContains(t, list.Raw, testSoundTask)
	require.NotContains(t, callRPC(t, h, bob, "list_my_resources", `{}`).Raw, id)
	args := `{"task_id":"` + id + `","part":0}`
	require.True(t, callRPC(t, h, bob, "sound_get_audio_result", args).Get("isError").Bool())
	require.True(t, callRPC(t, h, alice, "sound_get_audio_result", `{"task_id":"`+testSoundTask+`"}`).Get("isError").Bool())
	require.Zero(t, reads)
	check(callRPC(t, h, alice, "sound_get_audio_result", args))
	wav[len(wav)-1]++
	changed := callRPC(t, h, alice, "sound_get_audio_result", args)
	require.True(t, changed.Get("isError").Bool())
	require.False(t, changed.Get("content.1").Exists())
	require.Equal(t, 1, writes)
	require.Equal(t, 2, reads)
	require.Equal(t, 3, downloads)
	require.Zero(t, h.openAIGateway.VideoStore().WorkingUsed())
}

func TestCodexToolsSoundRevocation(t *testing.T) {
	for _, during := range []string{"generation", "download"} {
		t.Run(during, func(t *testing.T) {
			h, db := toolHarness(t)
			grantTools(t, h, "sound_generate_audio")
			original := h.upstream.customReply
			var writes, downloads int
			h.upstream.customReply = func(id int64, r *http.Request, body []byte) *http.Response {
				revoke := func() {
					require.NoError(t, db.SetCodexToolGrants(r.Context(), []service.CodexToolGrant{{AccountID: id}}))
				}
				if r.Method == http.MethodGet {
					downloads++
					revoke()
					wav := testSoundWAV()
					return &http.Response{StatusCode: 200, ContentLength: int64(len(wav)), Body: io.NopCloser(bytes.NewReader(wav))}
				}
				if gjson.GetBytes(body, "method").String() == "tools/call" {
					writes++
					if during == "generation" {
						revoke()
					}
					return toolRPCResponse(gjson.GetBytes(body, "id").Raw, testSoundReceipt())
				}
				return original(id, r, body)
			}
			res := callRPC(t, h, "sk-video-alice", "sound_generate_audio", testSoundArgs)
			require.True(t, res.Get("isError").Bool())
			require.False(t, res.Get("content.1").Exists())
			require.Empty(t, db.resources)
			require.Equal(t, 1, writes)
			require.Equal(t, during == "download", downloads == 1)
			require.Zero(t, h.openAIGateway.VideoStore().WorkingUsed())
		})
	}
}
