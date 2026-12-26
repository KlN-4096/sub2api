package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sync/singleflight"
)

const (
	codexCatalogLifetime = 2 * time.Minute
	codexCatalogLimit    = 16
)

type codexAppCatalog struct {
	tools   map[string]openaivideo.AppTool
	expires time.Time
}

// Cache only routing/schema metadata, not grants, tokens, MCP sessions,
// requests or results. Every request looks up the actual grant again.
type codexAppCatalogCache struct {
	mu      sync.Mutex
	entries map[string]codexAppCatalog
	flight  singleflight.Group
}

func (t *CodexTools) catalog(ctx context.Context, remote openaivideo.Remote) (map[string]openaivideo.AppTool, error) {
	cache := &t.gateway.codexAppCatalogs
	key := fmt.Sprintf("%d:%s", t.grant.AccountID, t.grant.MemberHash)
	get := func() map[string]openaivideo.AppTool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if item := cache.entries[key]; time.Now().Before(item.expires) {
			return item.tools
		}
		return nil
	}
	if tools := get(); tools != nil {
		return tools, nil
	}
	result, err, _ := cache.flight.Do(key, func() (any, error) {
		if tools := get(); tools != nil {
			return tools, nil
		}
		allow := make(map[string]bool, len(codexToolPolicies))
		for _, p := range codexToolPolicies {
			allow[p.upstream] = true
		}
		tools, err := remote.AppTools(ctx, allow)
		if err != nil {
			return nil, ErrCodexToolUnavailable
		}
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.entries == nil {
			cache.entries = make(map[string]codexAppCatalog)
		}
		if len(cache.entries) >= codexCatalogLimit {
			for k := range cache.entries {
				delete(cache.entries, k)
				break
			}
		}
		cache.entries[key] = codexAppCatalog{tools: tools, expires: time.Now().Add(codexCatalogLifetime)}
		return tools, nil
	})
	if err != nil {
		return nil, err
	}
	tools, ok := result.(map[string]openaivideo.AppTool)
	if !ok {
		return nil, ErrCodexToolUnavailable
	}
	return tools, nil
}

func (t *CodexTools) MediaOwner() (openaivideo.OwnerHash, bool) {
	if !slices.Contains(t.grant.Tools, videoViewTool) {
		return openaivideo.OwnerHash{}, false
	}
	// Separate namespace from Responses files, bound to the gateway user
	// and the exact upstream member selected for this request.
	return openaivideo.AppMediaOwner(t.grant.UserID, t.grant.AccountID, t.grant.MemberHash)
}

func (t *CodexTools) Acquire(ctx context.Context) (func(), error) {
	s := t.gateway.concurrencyService
	if s == nil {
		return nil, ErrCodexToolUnavailable
	}
	user, err := s.AcquireUserSlot(ctx, t.key.UserID, t.key.User.Concurrency)
	if err != nil || !user.Acquired {
		return nil, ErrCodexToolBusy
	}
	if t.account == nil {
		// Follow-mode discovery is local and must not occupy an arbitrary account.
		return user.ReleaseFunc, nil
	}
	account, err := s.AcquireAccountSlot(ctx, t.account.ID, t.account.Concurrency)
	if err != nil || !account.Acquired {
		user.ReleaseFunc()
		return nil, ErrCodexToolBusy
	}
	return func() {
		account.ReleaseFunc()
		user.ReleaseFunc()
	}, nil
}

func (t *CodexTools) List(ctx context.Context) (*mcp.ListToolsResult, error) {
	var catalog map[string]openaivideo.AppTool
	if t.account != nil {
		remote, err := t.remote(ctx)
		if err != nil {
			return nil, err
		}
		catalog, err = t.catalog(ctx, remote)
		if err != nil {
			return nil, err
		}
		if !t.grantCurrent(ctx) {
			return nil, ErrCodexToolDenied
		}
	}
	out := &mcp.ListToolsResult{Tools: []*mcp.Tool{}}
	resources := false
	for _, name := range t.grant.Tools {
		if p, ok := codexToolPolicies[name]; ok && (t.account == nil || p.available(catalog[p.upstream])) {
			out.Tools = append(out.Tools, p.tool)
			resources = resources || p.kind != ""
		}
	}
	if resources {
		out.Tools = append(out.Tools, codexResourceList)
	}
	return out, nil
}

func toolFailure(message string) *mcp.CallToolResult {
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: message}}}
}

func (t *CodexTools) grantCurrent(ctx context.Context) bool {
	current, err := t.gateway.AuthorizeCodexTools(ctx, t.key, t.turn, false)
	return err == nil && current.grant.AccountID == t.grant.AccountID &&
		current.grant.Revision == t.grant.Revision && current.grant.PinRevision == t.grant.PinRevision
}

// Call records even rejected requests using a fixed tool label, never a
// caller-controlled string. Finish the audit even if the client disconnects.
func (t *CodexTools) Call(ctx context.Context, name string, raw json.RawMessage) (out *mcp.CallToolResult) {
	if t.account == nil {
		return toolFailure("No upstream was selected for this turn.")
	}
	p, known := codexToolPolicies[name]
	local := name == myResourcesTool
	if !known && !local {
		name = "unsupported"
	}
	id, err := t.repo.StartCodexToolCall(ctx, t.grant, name)
	if err != nil {
		return toolFailure("Cannot verify current permission or record the request. No tool was called.")
	}
	status := "denied"
	var created *CodexToolResource
	defer func() {
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := t.repo.FinishCodexToolCall(finishCtx, t.grant, id, status, created); err != nil {
			out = toolFailure("Could not verify the result. Do not automatically retry a write.")
		}
	}()
	if !local && (!known || !slices.Contains(t.grant.Tools, name)) {
		return toolFailure("Tool not enabled for the selected upstream.")
	}
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	var args toolObject
	if json.Unmarshal(raw, &args) != nil || args == nil {
		return toolFailure("Expected an arguments object.")
	}
	if local {
		kinds := t.resourceKinds()
		if len(args) != 0 || len(kinds) == 0 {
			return toolFailure("Resource listing is not available.")
		}
		items, err := t.repo.ListCodexToolResources(ctx, t.grant, kinds)
		if err != nil {
			status = "unavailable"
			return toolFailure("Gateway resource registry unavailable.")
		}
		status = "ok"
		return toolData(toolObject{"resources": items})
	}
	if p.validator.Validate(args) != nil || !validToolArgs(p, args) {
		return toolFailure("Arguments do not match the allowed schema. Use tools/list to check supported fields.")
	}
	var videoOwner openaivideo.OwnerHash
	var fileID string
	var page *codexVideoPage
	if name == videoViewTool {
		var ok bool
		videoOwner, ok = t.MediaOwner()
		store := t.gateway.VideoStore()
		fileID, _ = args["file_id"].(string)
		if !ok || !store.HasFile(videoOwner, true, fileID) {
			return toolFailure("Unknown or expired staged video.")
		}
		if _, present := args["modalities"]; !present {
			args["modalities"] = []any{"frames"}
		}
		token, _ := args["cursor"].(string)
		delete(args, "cursor")
		selection, _ := json.Marshal(args) // decoded JSON, closed schema, sorted keys
		scope := openaivideo.AppPageScope{FileID: fileID, KeyID: t.grant.KeyID, Revision: t.grant.Revision + ":" + t.grant.PinRevision, Selection: string(selection)}
		page = &codexVideoPage{save: func(next openaivideo.AppPageState) string {
			return store.SaveAppPage(videoOwner, scope, next)
		}}
		if token != "" {
			page.state = store.TakeAppPage(videoOwner, scope, token)
			if page.state.Cursor == "" {
				return toolFailure("Invalid or expired cursor. Keep the same video, key and selection. Do not retry a consumed cursor.")
			}
			args["cursor"] = page.state.Cursor
		}
	}
	var sound *codexSoundCall
	if p.kind == "audio_task" {
		sound = &codexSoundCall{}
	}
	for field, kind := range map[string]string{
		"space_id": "space", "page_id": "page", "project_id": "site", "task_id": "audio_task", "voice_id": "voice",
	} {
		if rid, ok := args[field].(string); ok {
			owned, err := t.repo.OwnedCodexToolResource(ctx, t.grant, kind, rid)
			if err != nil || owned == nil {
				return toolFailure("Resource not found in your gateway registry.")
			}
			if field == "task_id" && !sound.prepareRead(args, owned) {
				return toolFailure("Invalid gateway Sound receipt.")
			}
		}
	}
	status = "unavailable"
	remote, err := t.remote(ctx)
	if err != nil {
		return toolFailure("Bound account unavailable.")
	}
	catalog, err := t.catalog(ctx, remote)
	tool := catalog[p.upstream]
	if err != nil || !p.available(tool) {
		return toolFailure("Tool unavailable on the bound account or incompatible schema.")
	}
	// Grant changes during catalog discovery must take effect before any
	// resource access, including uploading the first byte of a video.
	if !t.grantCurrent(ctx) {
		status = "denied"
		return toolFailure("Tool authorization changed. No tool was called.")
	}
	if name == videoViewTool {
		ref, err := t.gateway.VideoStore().AppVideo(ctx, videoOwner, fileID, remote)
		if err != nil {
			return toolFailure("Could not prepare the staged video.")
		}
		delete(args, "file_id")
		args["source_ref"] = ref
		if !t.grantCurrent(ctx) {
			status = "denied"
			return toolFailure("Tool authorization changed during upload. The video was not inspected.")
		}
	}
	if p.upstream == "chatgpt_space.create_page" {
		// Never accept a recovery key chosen by a different tenant.
		args["idempotency_key"] = uuid.NewString()
	}
	status = "upstream_error"
	reply, err := remote.CallApp(ctx, tool, args)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			status = "cancelled"
		}
		return toolFailure("Upstream tool failed. Do not automatically retry a write.")
	}
	if lease := openaivideo.WorkingLeaseFromContext(ctx); lease != nil {
		if err := lease.SetTransformBytes(int64(len(reply)) * 2); err != nil {
			return toolFailure("Tool result exceeds the gateway memory budget.")
		}
	}
	status = "unverified"
	if sound != nil {
		sound.fetch = func(link openaivideo.SoundLink) (*openaivideo.SoundClip, error) {
			owner, ok := openaivideo.AppMediaOwner(t.grant.UserID, t.grant.AccountID, t.grant.MemberHash)
			if !ok || !t.grantCurrent(ctx) {
				return nil, ErrCodexToolDenied
			}
			return remote.SoundWAV(WithHTTPUpstreamPublicHostsOnly(ctx), owner, link, sound.part)
		}
	}
	result, resource := p.project(args, reply, page, sound)
	if result == nil {
		return toolFailure("No verifiable tool result. Do not automatically retry a write.")
	}
	if result.IsError {
		status = "upstream_error"
		return result
	}
	if sound != nil && !t.grantCurrent(ctx) {
		status = "denied"
		return toolFailure("Tool authorization changed. Do not automatically retry a write.")
	}
	created, status = resource, "ok"
	return result
}

func validToolArgs(p codexToolPolicy, args toolObject) bool {
	if p.tool.Name == videoViewTool {
		start, _ := args["start"].(float64)
		if end, ok := args["end"].(float64); ok && (end <= start || end-start > 10800) {
			return false
		}
	}
	if p.kind == "page" {
		// Page text is not an alternative route to upstream file operations.
		var safe func(any) bool
		safe = func(v any) bool {
			switch x := v.(type) {
			case string:
				x = strings.ToLower(x)
				for _, marker := range []string{"library-file:", "sediment:", "file_", "file-", "file:", "attachment:", "![", "<img", "<iframe"} {
					if strings.Contains(x, marker) {
						return false
					}
				}
			case []any:
				for _, item := range x {
					if !safe(item) {
						return false
					}
				}
			case toolObject:
				for _, item := range x {
					if !safe(item) {
						return false
					}
				}
			}
			return true
		}
		return safe(args)
	}
	return true
}
