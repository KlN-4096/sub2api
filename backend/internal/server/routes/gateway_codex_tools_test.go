package routes

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const toolList = `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`

// These fixtures deliberately include a private catalog entry, private result
// fields and text that must not be forwarded even for an authorized user.
const mockToolCatalog = `{"tools":[
	{"name":"sites.create_site","inputSchema":{"type":"object","properties":{"title":{},"slug":{},"description":{},"publish_on_push":{}},"required":["title","slug"]},"_meta":{"_codex_apps":{"resource_uri":"/sites/create","contains_mcp_source":true},"link_id":"PRIVATE"}},
	{"name":"sites.get_site","inputSchema":{"type":"object","properties":{"project_id":{},"include_mcp_connection":{}},"required":["project_id"]},"_meta":{"_codex_apps":{"resource_uri":"/sites/get"}}},
	{"name":"sites.list_sites","inputSchema":{"type":"object"},"_meta":{"_codex_apps":{"resource_uri":"/sites/list"}}},
	{"name":"chatgpt_space.create_page","inputSchema":{"type":"object","properties":{"title":{},"space_id":{},"initial_blocks":{},"idempotency_key":{}},"required":["title"]},"_meta":{"_codex_apps":{"resource_uri":"/space/create"}}},
	{"name":"chatgpt_space.get_space","inputSchema":{"type":"object","properties":{"space_id":{},"other":{}},"required":["space_id","other"]},"_meta":{"_codex_apps":{"resource_uri":"/space/get"}}},
	{"name":"video_understanding.video_view","inputSchema":{"type":"object","properties":{"source_ref":{},"start":{},"end":{},"fps":{},"modalities":{},"resolution":{},"cursor":{}},"required":["source_ref"]},"_meta":{"_codex_apps":{"resource_uri":"/video/view"}}}
]}`

const siteReply = `{"structuredContent":{"id":"site-1","slug":"demo","title":"A","source_repository_credential":"PRIVATE","siwc_bypass_bearer_token":"PRIVATE","description":{"value":"PRIVATE"}},"content":[{"type":"text","text":"PRIVATE"}],"_meta":{"private":"PRIVATE"}}`

type codexToolMemory struct {
	mu        sync.Mutex
	grants    map[int64]service.CodexToolGrant
	resources map[string]service.CodexToolGrant
	calls     []service.CodexToolCall
	failStart bool
}

func (db *codexToolMemory) CodexToolGrant(_ context.Context, keyID int64) (*service.CodexToolGrant, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	g, ok := db.grants[keyID]
	if !ok {
		return nil, nil
	}
	return &g, nil
}

func (db *codexToolMemory) SetCodexToolGrant(_ context.Context, g service.CodexToolGrant) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if len(g.Tools) == 0 {
		delete(db.grants, g.KeyID)
	} else {
		db.grants[g.KeyID] = g
	}
	return nil
}

func (db *codexToolMemory) OwnsCodexToolResource(_ context.Context, g service.CodexToolGrant, kind, id string) (bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	owner := db.resources[kind+":"+id]
	return owner.UserID == g.UserID && owner.AccountID == g.AccountID && owner.MemberHash == g.MemberHash, nil
}

func (db *codexToolMemory) ListCodexToolResources(_ context.Context, g service.CodexToolGrant, kinds []string) ([]service.CodexToolResource, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := []service.CodexToolResource{}
	for key, owner := range db.resources {
		kind, id, _ := strings.Cut(key, ":")
		if owner.UserID == g.UserID && owner.AccountID == g.AccountID && owner.MemberHash == g.MemberHash && slices.Contains(kinds, kind) {
			out = append(out, service.CodexToolResource{Kind: kind, ID: id})
		}
	}
	return out, nil
}

func (db *codexToolMemory) StartCodexToolCall(_ context.Context, g service.CodexToolGrant, name string) (int64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.failStart || db.grants[g.KeyID].Revision != g.Revision {
		return 0, service.ErrCodexToolDenied
	}
	db.calls = append(db.calls, service.CodexToolCall{UserID: g.UserID, AccountID: g.AccountID, Tool: name, Status: "started"})
	return int64(len(db.calls)), nil
}

func (db *codexToolMemory) FinishCodexToolCall(_ context.Context, g service.CodexToolGrant, id int64, status string, resource *service.CodexToolResource) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if resource != nil {
		key := resource.Kind + ":" + resource.ID
		if _, exists := db.resources[key]; exists {
			db.calls[id-1].Status = "unverified"
			return service.ErrCodexToolDenied
		}
		db.resources[key] = g
	}
	db.calls[id-1].Status = status
	return nil
}

func (db *codexToolMemory) RecentCodexToolCalls(_ context.Context, _ int64) ([]service.CodexToolCall, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return slices.Clone(db.calls), nil
}

func (r *videoRouteAPIKeyRepo) GetByID(_ context.Context, id int64) (*service.APIKey, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range r.keys {
		if k.ID == id {
			return k, nil
		}
	}
	return nil, service.ErrAPIKeyNotFound
}

func toolHarness(t *testing.T) (*videoRouteHarness, *codexToolMemory) {
	t.Helper()
	a := newOAuthVideoTestAccount(920, 1, nil)
	a.Credentials["chatgpt_user_id"] = "member"
	db := &codexToolMemory{grants: map[int64]service.CodexToolGrant{}, resources: map[string]service.CodexToolGrant{}}
	h := newVideoRouteHarness(t, false, service.PlatformOpenAI, []service.Account{a}, videoRouteOptions{tools: db})
	h.upstream.customReply = func(accountID int64, req *http.Request, body []byte) *http.Response {
		if req.URL.Path != "/backend-api/ps/mcp" || req.Method != http.MethodPost {
			return nil
		}
		if accountID != 920 || req.Header.Get("Authorization") != "Bearer oauth-tok-920" ||
			req.Header.Get("ChatGPT-Account-ID") != "acct_920" || req.Header.Get("Cookie") != "" {
			t.Error("incorrect upstream credentials")
		}
		if strings.Contains(string(body), "CLIENT_PRIVATE") {
			t.Error("forwarded client metadata")
		}
		var result string
		switch gjson.GetBytes(body, "method").String() {
		case "tools/list":
			result = mockToolCatalog
		case "tools/call":
			switch gjson.GetBytes(body, "params.name").String() {
			case "sites.create_site", "sites.get_site":
				result = siteReply
			case "chatgpt_space.create_page":
				result = `{"content":[],"structuredContent":{"metadata":{"page_id":"page_123","creator_account_user_id":"PRIVATE"}}}`
			case "video_understanding.video_view":
				result = `{"content":[{"type":"text","text":"{\"duration_seconds\":2.4,\"source_ref\":\"PRIVATE\"}"},{"type":"image","data":"YWJj","mimeType":"image/png","_meta":{"url":"PRIVATE"}},{"type":"audio","data":"YWJj","mimeType":"audio/wav"}]}`
			default:
				t.Error("unexpected upstream tool")
			}
		default:
			return nil
		}
		return toolRPCResponse(gjson.GetBytes(body, "id").Raw, result)
	}
	return h, db
}

func toolRPCResponse(id, result string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":` + id + `,"result":` + result + `}`))}
}

func grantTools(t *testing.T, h *videoRouteHarness, key string, names ...string) {
	t.Helper()
	require.NoError(t, h.openAIGateway.SetCodexToolGrant(t.Context(), h.apiKeyRepo.keys[key], 920, names))
}

func callRPC(t *testing.T, h *videoRouteHarness, key, name, args string) gjson.Result {
	t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":%q,"arguments":%s,"_meta":{"_codex_apps":{"resource_uri":"CLIENT_PRIVATE"}}}}`, name, args)
	w := codexToolRequest(h, key, body)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "PRIVATE")
	require.NotContains(t, w.Body.String(), "oauth-tok")
	result := gjson.Get(w.Body.String(), "result")
	require.True(t, result.IsObject(), w.Body.String())
	return result
}

func codexToolRequest(h *videoRouteHarness, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, req)
	return w
}

func TestCodexToolsRequireExplicitGrant(t *testing.T) {
	a := newOAuthVideoTestAccount(920, 1, nil)
	a.Credentials["chatgpt_user_id"] = "member"
	h := newVideoRouteHarness(t, false, service.PlatformOpenAI, []service.Account{a})
	require.Equal(t, http.StatusUnauthorized, codexToolRequest(h, "", toolList).Code)
	require.Equal(t, http.StatusForbidden, codexToolRequest(h, "sk-video-alice", toolList).Code)
	require.Empty(t, h.upstream.snapshot())
}

func TestCodexToolsIsolateResourcesByGatewayUser(t *testing.T) {
	h, db := toolHarness(t)
	const alice, bob = "sk-video-alice", "sk-video-bob"
	for _, key := range []string{alice, bob} {
		grantTools(t, h, key, "sites_create_site", "sites_get_site", "chatgpt_space_create_page", "chatgpt_space_get_space")
	}
	list := codexToolRequest(h, alice, toolList)
	require.Equal(t, 200, list.Code, list.Body.String())
	require.NotContains(t, list.Body.String(), "PRIVATE")
	require.NotContains(t, list.Body.String(), "sites_list_sites")
	require.NotContains(t, list.Body.String(), "publish_on_push")
	require.NotContains(t, list.Body.String(), "chatgpt_space_get_space", "unknown required argument")
	require.NotContains(t, list.Body.String(), "video_view", "ungranted")
	require.Contains(t, list.Body.String(), "sites_get_site")
	require.Contains(t, list.Body.String(), "list_my_resources")
	const create, get = `{"title":"A","slug":"demo"}`, `{"project_id":"site-1"}`
	site := callRPC(t, h, alice, "sites_create_site", create)
	require.Equal(t, "site-1", site.Get("structuredContent.project_id").String(), site.Raw)
	require.False(t, site.Get("structuredContent.description").Exists())
	require.Equal(t, "A", callRPC(t, h, alice, "sites_get_site", get).Get("structuredContent.title").String())
	calls := h.upstream.snapshot()
	var lists, writes int
	for _, call := range calls {
		switch gjson.GetBytes(call.body, "method").String() {
		case "tools/list":
			lists++
		case "tools/call":
			if gjson.GetBytes(call.body, "params.name").String() == "sites.create_site" {
				writes++
				require.Equal(t, "/sites/create", gjson.GetBytes(call.body, "params._meta._codex_apps.resource_uri").String())
			}
		}
	}
	require.Equal(t, 1, lists)
	require.Equal(t, 1, writes)
	require.Contains(t, callRPC(t, h, alice, "list_my_resources", `{}`).Raw, "site-1")
	require.NotContains(t, callRPC(t, h, bob, "list_my_resources", `{}`).Raw, "site-1")
	for _, bad := range []struct{ name, args string }{
		{"sites_get_site", get}, {"sites_get_site", `{"project_id":"historic"}`},
		{"sites_list_sites", `{}`}, {"sites.create_site", create},
		{"sites_create_site", `{"title":"A","slug":"demo","publish_on_push":true}`},
		{"chatgpt_space_create_page", `{"space_id":"site-1","title":"A"}`},
		{"chatgpt_space_create_page", `{"idempotency_key":"foreign","title":"A"}`},
		{"video_understanding_video_view", `{"source_ref":"sediment://file_1"}`},
	} {
		require.True(t, callRPC(t, h, bob, bad.name, bad.args).Get("isError").Bool(), bad.name)
	}
	require.Len(t, h.upstream.snapshot(), len(calls), "no probes or upstream actions on denied calls")
	require.True(t, callRPC(t, h, bob, "sites_create_site", create).Get("isError").Bool(), "duplicate ID cannot transfer ownership")
	require.Equal(t, int64(901), db.resources["site:site-1"].UserID)
	page := callRPC(t, h, alice, "chatgpt_space_create_page", `{"title":"A","initial_blocks":["hello"]}`)
	require.Equal(t, "page_123", page.Get("structuredContent.page_id").String())
	another := *h.apiKeyRepo.keys[alice]
	another.ID, another.Key = 803, "sk-video-other"
	h.apiKeyRepo.keys[another.Key] = &another
	require.Equal(t, 403, codexToolRequest(h, another.Key, toolList).Code)
	grantTools(t, h, another.Key, "sites_get_site")
	require.Equal(t, "A", callRPC(t, h, another.Key, "sites_get_site", get).Get("structuredContent.title").String())
	require.NotContains(t, callRPC(t, h, another.Key, "list_my_resources", `{}`).Raw, "page_123")
	db.failStart = true
	before := len(h.upstream.snapshot())
	require.True(t, callRPC(t, h, alice, "sites_create_site", create).Get("isError").Bool())
	require.Len(t, h.upstream.snapshot(), before)
	require.Zero(t, h.openAIGateway.VideoStore().WorkingUsed())
	require.Zero(t, h.openAIGateway.VideoStore().ActiveReads())
}

func TestCodexToolsInvalidRequestsAndRevocation(t *testing.T) {
	h, _ := toolHarness(t)
	const key = "sk-video-alice"
	k := h.apiKeyRepo.keys[key]
	for _, name := range []string{"pets_list_pets", "automations_create", "sites_list_sites", "*", "list_my_resources", "daybreak_defense_factory_open_defense_factory"} {
		require.ErrorIs(t, h.openAIGateway.SetCodexToolGrant(t.Context(), k, 920, []string{name}), service.ErrCodexToolDenied)
	}
	grantTools(t, h, key, "sites_get_site")
	for _, body := range []string{
		"[" + toolList + "]",
		`{"jsonrpc":"2.0","method":"tools/call","params":{"name":"sites_get_site"}}`,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sites_get_site","arguments":{"project_id":"a","project\u005fid":"b"}}}`,
		`{"jsonrpc":"2.0","id":1,"method":"resources/read"}`,
	} {
		require.Equal(t, 400, codexToolRequest(h, key, body).Code, body)
	}
	require.Empty(t, h.upstream.snapshot())
	require.Equal(t, 200, codexToolRequest(h, key, toolList).Code)
	before := len(h.upstream.snapshot())
	a := &h.accountRepo.accounts[0]
	a.Credentials["chatgpt_user_id"] = "other"
	require.Equal(t, 403, codexToolRequest(h, key, toolList).Code)
	a.Credentials["chatgpt_user_id"] = "member"
	a.GroupIDs, a.AccountGroups = nil, nil
	require.Equal(t, 403, codexToolRequest(h, key, toolList).Code)
	a.GroupIDs = []int64{7100}
	k.Status = "disabled"
	require.NotEqual(t, 200, codexToolRequest(h, key, toolList).Code)
	k.Status = service.StatusActive
	require.NoError(t, h.openAIGateway.SetCodexToolGrant(t.Context(), k, 0, []string{}))
	require.Equal(t, 403, codexToolRequest(h, key, toolList).Code)
	require.Len(t, h.upstream.snapshot(), before)
}

func TestCodexToolsGatewayVideo(t *testing.T) {
	h, _ := toolHarness(t)
	const alice, bob = "sk-video-alice", "sk-video-bob"
	const name = "video_understanding_video_view"
	grantTools(t, h, alice, name)
	grantTools(t, h, bob, name)
	const path = "/v1/mcp/files"
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, buildMultipartMP4Request(t, path, alice, routeTestMP4Bytes()))
	require.Equal(t, 200, w.Code, w.Body.String())
	id := gjson.Get(w.Body.String(), "id").String()
	require.NotEmpty(t, id)
	args := fmt.Sprintf(`{"file_id":%q,"modalities":["frames","audio"]}`, id)
	require.True(t, callRPC(t, h, bob, name, args).Get("isError").Bool())
	require.True(t, callRPC(t, h, alice, name, `{"source_ref":"sediment://file_1"}`).Get("isError").Bool())
	require.True(t, callRPC(t, h, alice, name, `{"file_id":"file_fake","cursor":"abc"}`).Get("isError").Bool())
	require.Empty(t, h.upstream.snapshot(), "unowned video cannot trigger discovery or upload")
	for range 2 {
		result := callRPC(t, h, alice, name, args)
		require.Equal(t, 2.4, result.Get("structuredContent.duration_seconds").Float(), result.Raw)
		require.Equal(t, "image", result.Get("content.1.type").String())
		require.Equal(t, "audio", result.Get("content.2.type").String())
		require.NotContains(t, result.Raw, "sediment")
	}
	var uploads int
	for _, call := range h.upstream.snapshot() {
		if strings.HasSuffix(call.url, "/backend-api/files") {
			uploads++
		}
		if gjson.GetBytes(call.body, "method").String() == "tools/call" {
			require.Equal(t, "sediment://file_remote_920", gjson.GetBytes(call.body, "params.arguments.source_ref").String())
		}
	}
	require.Equal(t, 1, uploads)
	remove := func(key string) int {
		req := httptest.NewRequest(http.MethodDelete, path+"/"+id, nil)
		req.Header.Set("Authorization", "Bearer "+key)
		res := httptest.NewRecorder()
		h.router.ServeHTTP(res, req)
		return res.Code
	}
	require.Equal(t, 404, remove(bob))
	require.Equal(t, 200, remove(alice))
	require.True(t, callRPC(t, h, alice, name, args).Get("isError").Bool())
}

func TestCodexToolsRevokedWhileDiscovering(t *testing.T) {
	h, db := toolHarness(t)
	const key = "sk-video-alice"
	grantTools(t, h, key, "sites_create_site")
	reply := h.upstream.customReply
	h.upstream.customReply = func(account int64, r *http.Request, b []byte) *http.Response {
		if gjson.GetBytes(b, "method").String() == "tools/list" {
			_ = db.SetCodexToolGrant(r.Context(), service.CodexToolGrant{KeyID: 801})
		}
		return reply(account, r, b)
	}
	result := callRPC(t, h, key, "sites_create_site", `{"title":"A","slug":"demo"}`)
	require.True(t, result.Get("isError").Bool())
	require.Len(t, h.upstream.snapshot(), 1)
	require.Empty(t, db.resources)
	require.Equal(t, "denied", db.calls[0].Status)
}

func TestCodexToolsVideoModalitiesAndPaging(t *testing.T) {
	h, _ := toolHarness(t)
	const key, name = "sk-video-alice", "video_understanding_video_view"
	grantTools(t, h, key, name)
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, buildMultipartMP4Request(t, "/v1/mcp/files", key, routeTestMP4Bytes()))
	require.Equal(t, 200, w.Code)
	id := gjson.Get(w.Body.String(), "id").String()
	original := h.upstream.customReply
	h.upstream.customReply = func(account int64, r *http.Request, b []byte) *http.Response {
		if gjson.GetBytes(b, "method").String() != "tools/call" {
			return original(account, r, b)
		}
		args := gjson.GetBytes(b, "params.arguments")
		require.True(t, args.Get("modalities").IsArray())
		stamp, next := 0, `\"PRIVATE\"`
		if args.Get("cursor").Exists() {
			require.Equal(t, "PRIVATE", args.Get("cursor").String())
			stamp, next = 1, `null`
		}
		return toolRPCResponse(gjson.GetBytes(b, "id").Raw, fmt.Sprintf(`{"content":[
			{"type":"text","text":"{\"duration_seconds\":2.4,\"next_cursor\":%s}"},
			{"type":"text","text":"Frame at %d.0s:"},{"type":"image","data":"YWJj","mimeType":"image/png"},
			{"type":"text","text":"Audio [0.0s, 2.4s)"},{"type":"audio","data":"YWJj","mimeType":"audio/wav"}
		]}`, next, stamp))
	}
	base := fmt.Sprintf(`{"file_id":%q`, id)
	for _, tc := range []struct{ fields, want, status string }{
		{"", "image", "not_requested"},
		{`,"modalities":[]`, "", "not_requested"},
		{`,"modalities":["frames"]`, "image", "not_requested"},
		{`,"modalities":["audio"]`, "audio", "present"},
	} {
		first := callRPC(t, h, key, name, base+tc.fields+`}`)
		require.Equal(t, tc.status, first.Get("structuredContent.audio_status").String(), first.Raw)
		require.Equal(t, tc.want, first.Get("content.1.type").String())
		require.False(t, first.Get("content.2").Exists())
		cursor := first.Get("structuredContent.next_cursor").String()
		require.Regexp(t, `^pg_[0-9a-f]{32}$`, cursor)
		page := base + tc.fields + fmt.Sprintf(`,"cursor":%q`, cursor)
		before := len(h.upstream.snapshot())
		require.True(t, callRPC(t, h, key, name, page+`,"start":1}`).Get("isError").Bool())
		require.Len(t, h.upstream.snapshot(), before)
		last := callRPC(t, h, key, name, page+`}`)
		require.False(t, last.Get("isError").Bool(), last.Raw)
		require.False(t, last.Get("structuredContent.next_cursor").Exists())
		if tc.want == "audio" {
			require.Equal(t, `[[0,2.4]]`, first.Get("structuredContent.audio_ranges_seconds").Raw)
			require.Equal(t, "already_sent", last.Get("structuredContent.audio_status").String())
			require.Equal(t, int64(1), last.Get("structuredContent.omitted_duplicate_audio").Int())
			require.False(t, last.Get("content.1").Exists())
		} else {
			require.Equal(t, tc.want, last.Get("content.1.type").String())
			require.False(t, last.Get("structuredContent.audio_ranges_seconds").Exists())
			if tc.want == "image" {
				require.Equal(t, `[1]`, last.Get("structuredContent.frame_timestamps_seconds").Raw)
			}
		}
		before = len(h.upstream.snapshot())
		require.True(t, callRPC(t, h, key, name, page+`}`).Get("isError").Bool())
		require.Len(t, h.upstream.snapshot(), before)
	}
}

func TestCodexToolsVideoRevokedBeforeUpload(t *testing.T) {
	h, db := toolHarness(t)
	const key = "sk-video-alice"
	grantTools(t, h, key, "video_understanding_video_view")
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, buildMultipartMP4Request(t, "/v1/mcp/files", key, routeTestMP4Bytes()))
	require.Equal(t, 200, w.Code)
	id := gjson.Get(w.Body.String(), "id").String()
	reply := h.upstream.customReply
	h.upstream.customReply = func(account int64, r *http.Request, b []byte) *http.Response {
		if gjson.GetBytes(b, "method").String() == "tools/list" {
			_ = db.SetCodexToolGrant(r.Context(), service.CodexToolGrant{KeyID: 801})
		}
		return reply(account, r, b)
	}
	result := callRPC(t, h, key, "video_understanding_video_view", fmt.Sprintf(`{"file_id":%q}`, id))
	require.True(t, result.Get("isError").Bool())
	require.Len(t, h.upstream.snapshot(), 1, "catalog only, no media upload")
	require.Equal(t, "denied", db.calls[0].Status)
}

func TestCodexToolsAdminGrant(t *testing.T) {
	h, _ := toolHarness(t)
	h.handlers.Admin = &handler.AdminHandlers{}
	var steppedUp int
	registerAdminAPIKeyRoutes(h.router.Group("/admin", func(c *gin.Context) {
		c.Set("auth_method", c.GetHeader("Test-Method"))
	}), h.handlers, func(c *gin.Context) {
		steppedUp++
		c.Next()
	})
	do := func(auth, method, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/admin/api-keys/801/codex-tools", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Test-Method", auth)
		h.router.ServeHTTP(w, r)
		require.NotContains(t, w.Body.String(), "sk-video")
		require.NotContains(t, w.Body.String(), "oauth-tok")
		require.NotContains(t, w.Body.String(), "member_hash")
		return w
	}
	const valid = `{"account_id":920,"tools":["sites_get_site"]}`
	require.Equal(t, 403, do("admin_api_key", "PUT", valid).Code)
	require.Equal(t, 403, do("admin_api_key", "GET", "").Code)
	require.Equal(t, 400, do("jwt", "PUT", `{"account_id":921,"tools":["sites_get_site"]}`).Code)
	require.Equal(t, 400, do("jwt", "PUT", `{}`).Code)
	require.Equal(t, 200, do("jwt", "PUT", valid).Code)
	require.Equal(t, 4, steppedUp)
	settings := do("jwt", "GET", "").Body.String()
	require.Equal(t, int64(920), gjson.Get(settings, "data.account_id").Int(), settings)
	require.Equal(t, "sites_get_site", gjson.Get(settings, "data.tools.0").String())
	require.Equal(t, 200, do("jwt", "PUT", `{"account_id":0,"tools":[]}`).Code)
	require.Equal(t, 403, codexToolRequest(h, "sk-video-alice", toolList).Code)
	require.Empty(t, h.upstream.snapshot())
}

func TestCodexToolsStreamableClient(t *testing.T) {
	h, db := toolHarness(t)
	const key = "sk-video-alice"
	grantTools(t, h, key, "sites_create_site")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		req.Header.Set("Authorization", "Bearer "+key)
		h.router.ServeHTTP(w, req)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: srv.URL + "/v1/mcp"}, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	items, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	require.Len(t, items.Tools, 2)
	reply, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "sites_create_site", Arguments: map[string]any{"title": "private prompt", "slug": "demo"}})
	require.NoError(t, err)
	require.False(t, reply.IsError)
	require.NotNil(t, reply.StructuredContent)
	raw, err := json.Marshal(db.calls)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private prompt")
	require.Contains(t, string(raw), `"status":"ok"`)
	require.NoError(t, h.openAIGateway.SetCodexToolGrant(ctx, h.apiKeyRepo.keys[key], 0, nil))
	_, err = session.ListTools(ctx, nil)
	require.Error(t, err)
}
