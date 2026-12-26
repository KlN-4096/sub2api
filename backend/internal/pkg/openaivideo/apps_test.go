package openaivideo

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/stretchr/testify/require"
)

func TestAppToolCatalogBoundaries(t *testing.T) {
	allow := map[string]bool{"sites.create_site": true, "chatgpt_space.patch_page": true}
	const site = `{"name":"sites.create_site","inputSchema":{"type":"object","properties":{"title":{},"slug":{}},"required":["title","slug"]},"_meta":{"_codex_apps":{"resource_uri":"/site/create","contains_mcp_source":true}}}`
	const patch = `{"name":"chatgpt_space.patch_page","annotations":{"destructiveHint":true,"readOnlyHint":false},"inputSchema":{"type":"object","properties":{"page_id":{}}},"_meta":{"_codex_apps":{"resource_uri":"/space/patch"}}}`
	tr := &fakeTransport{handle: func(req recordedRequest, n int) *http.Response {
		if n == 0 {
			return response(400, "application/json", `{"error":"session required"}`)
		}
		if req.Method == http.MethodDelete {
			return response(204, "", "")
		}
		switch ojson.Get(req.Body, "method").String() {
		case "initialize":
			return response(200, "application/json", `{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":"2025-06-18"}}`, "Mcp-Session-Id", "test-session")
		case "notifications/initialized":
			return response(202, "", "")
		case "tools/list":
			require.Equal(t, "test-session", req.Header.Get("Mcp-Session-Id"))
			if !ojson.Get(req.Body, "params.cursor").Exists() {
				return response(200, "application/json", `{"jsonrpc":"2.0","id":100,"result":{"tools":[`+site+`,{"name":"pets.list_pets"}],"nextCursor":"two"}}`)
			}
			require.Equal(t, "two", ojson.Get(req.Body, "params.cursor").String())
			return response(200, "application/json", `{"jsonrpc":"2.0","id":101,"result":{"tools":[`+site+`,`+patch+`]}}`)
		}
		return nil
	}}
	tools, err := newRemote(tr).AppTools(t.Context(), allow)
	require.NoError(t, err)
	require.Len(t, tools, 1, "ambiguous duplicate and non-allowlisted names excluded")
	require.True(t, tools["chatgpt_space.patch_page"].Destructive)
	require.Equal(t, "/space/patch", tools["chatgpt_space.patch_page"].ResourceURI)
	require.Equal(t, http.MethodDelete, tr.all()[5].Method)

	loop := &fakeTransport{handle: func(req recordedRequest, n int) *http.Response {
		return response(200, "application/json", fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{"tools":[%s],"nextCursor":"loop"}}`, 100+n, site))
	}}
	incomplete, err := newRemote(loop).AppTools(t.Context(), allow)
	require.ErrorIs(t, err, errIncompleteToolCatalog)
	require.Nil(t, incomplete)
	require.Len(t, loop.all(), 2)
}

func TestAppToolWriteNeverRetried(t *testing.T) {
	tr := &fakeTransport{handle: mcpHandler(t, func() *http.Response {
		return response(503, "application/json", `{"error":"unavailable"}`)
	})}
	_, err := newRemote(tr).CallApp(t.Context(), AppTool{Name: "sites.create_site", ResourceURI: "/site/create"}, map[string]any{"title": "new"})
	require.Error(t, err)
	require.Len(t, tr.all(), 4)
	request := tr.all()[2]
	require.Equal(t, "Bearer test-token", request.Header.Get("Authorization"))
	require.Equal(t, "tools/call", ojson.Get(request.Body, "method").String())
	require.True(t, ojson.Get(request.Body, "params._meta._codex_apps.call_id").Exists())
	require.Equal(t, http.MethodDelete, tr.all()[3].Method)
}

func TestAppVideoCursorScopeAndSingleUse(t *testing.T) {
	s := NewStore()
	defer s.Stop()
	owner, _ := AppMediaOwner(12, 15, "member")
	foreign, _ := AppMediaOwner(13, 15, "member")
	commit := func() string {
		video := mp4Fixtures(t)["faststart"]
		require.Equal(t, reserveOK, s.reserve(owner, int64(len(video))))
		id, _, ok := s.commit(owner, video, mediaType{}, "test.mp4", int64(len(video)))
		require.True(t, ok)
		return id
	}
	scope := AppPageScope{FileID: commit(), KeyID: 7, Revision: "rev", Selection: "frames"}
	token := s.SaveAppPage(owner, scope, AppPageState{Cursor: "raw"})
	require.Regexp(t, `^pg_[0-9a-f]{32}$`, token)
	require.Empty(t, s.TakeAppPage(foreign, scope, token))
	for _, change := range []func(*AppPageScope){
		func(x *AppPageScope) { x.FileID = commit() }, func(x *AppPageScope) { x.KeyID++ },
		func(x *AppPageScope) { x.Revision = "new" }, func(x *AppPageScope) { x.Selection = "audio" },
	} {
		wrong := scope
		change(&wrong)
		require.Empty(t, s.TakeAppPage(owner, wrong, token))
	}
	results := make(chan string, 8)
	for range cap(results) {
		go func() { results <- s.TakeAppPage(owner, scope, token).Cursor }()
	}
	var wins int
	for range cap(results) {
		if <-results == "raw" {
			wins++
		}
	}
	require.Equal(t, 1, wins)
	require.Empty(t, s.SaveAppPage(owner, scope, AppPageState{Cursor: string(make([]byte, maxAppCursorBytes+1))}))
	first := s.SaveAppPage(owner, scope, AppPageState{Cursor: "first"})
	var last string
	for range maxAppPagesPerFile {
		last = s.SaveAppPage(owner, scope, AppPageState{Cursor: "new"})
	}
	require.Empty(t, s.TakeAppPage(owner, scope, first))
	s.mu.Lock()
	s.files[scope.FileID].expires = time.Time{}
	s.mu.Unlock()
	require.Empty(t, s.TakeAppPage(owner, scope, last))
	require.Empty(t, s.SaveAppPage(owner, scope, AppPageState{Cursor: "expired"}))
}

func TestAppVideoOwnerAndSingleUpload(t *testing.T) {
	s := NewStore()
	defer s.Stop()
	owner, ok := AppMediaOwner(12, 15, "member")
	require.True(t, ok)
	ordinary, _ := DeriveOwnerHash(12, 15, "member")
	require.False(t, owner.matches(ordinary))
	require.Equal(t, owner.userHash, ordinary.userHash)
	video := mp4Fixtures(t)["faststart"]
	require.Equal(t, reserveOK, s.reserve(owner, int64(len(video))))
	id, _, ok := s.commit(owner, video, mediaType{}, "test.mp4", int64(len(video)))
	require.True(t, ok)
	started := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	tr := &fakeTransport{handle: func(req recordedRequest, _ int) *http.Response {
		switch req.URL {
		case filesURL:
			once.Do(func() { close(started) })
			<-done
			return response(200, "application/json", `{"file_id":"file_abc","upload_url":"`+signedUploadURL+`"}`)
		case signedUploadURL:
			return response(201, "", "")
		case filesURL + "/file_abc/uploaded":
			return response(200, "application/json", `{"status":"success","download_url":"https://files.oaiusercontent.com/file_abc"}`)
		}
		return nil
	}}
	remote := newRemote(tr)
	foreign, _ := AppMediaOwner(13, 15, "member")
	_, err := s.AppVideo(t.Context(), foreign, id, remote)
	require.Error(t, err)
	require.Empty(t, tr.all())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			ref, err := s.AppVideo(t.Context(), owner, id, remote)
			if err != nil || ref != "sediment://file_abc" {
				t.Errorf("unexpected video receipt %q: %v", ref, err)
			}
		})
	}
	<-started
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, waitErr := s.AppVideo(cancelled, owner, id, remote)
	close(done)
	wg.Wait()
	require.ErrorIs(t, waitErr, context.Canceled)
	require.Len(t, tr.all(), 3)
	require.Equal(t, "codex", ojson.Get(tr.all()[0].Body, "use_case").String())
}
