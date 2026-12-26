package openaivideo

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// AppTool holds only the dispatch fields of an explicitly selected tool.
// The account's full catalog (including installation metadata) stays private.
type AppTool struct {
	Name        string
	ResourceURI string
	ContainsMCP bool
	Destructive bool
	ReadOnly    *bool
	Properties  map[string]bool
	Required    []string
}

// An app upload lives no longer than its staged file. Its owner hash must
// include the gateway user AND the bound account/member. Never let the
// client choose, see, or reuse an upstream file pointer.
type appVideoRef struct {
	ready chan struct{}
	ref   string
	err   error
}

// Upstream cursors may contain account-private file references. Keep them
// only in the staged file's memory, scoped to one grant and exact selection.
type AppPageScope struct {
	FileID, Revision, Selection string
	KeyID                       int64
}

type appPage struct {
	scope AppPageScope
	token string
	state AppPageState
}

// Keep only bounded digests of time-labelled audio, never copies of audio.
type AppPageState struct {
	Cursor    string
	SentAudio [][sha256.Size]byte
}

const (
	maxAppPagesPerFile  = 16
	maxAppCursorBytes   = 4096
	MaxAppAudioReceipts = 64
)

func (s *Store) SaveAppPage(owner OwnerHash, scope AppPageScope, state AppPageState) string {
	if s == nil || scope.KeyID <= 0 || scope.Revision == "" || scope.Selection == "" ||
		len(state.Cursor) == 0 || len(state.Cursor) > maxAppCursorBytes || len(state.SentAudio) > MaxAppAudioReceipts {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.liveFileLocked(owner, scope.FileID)
	if entry == nil {
		return ""
	}
	token := "pg_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if len(entry.appPages) >= maxAppPagesPerFile {
		entry.appPages = slices.Delete(entry.appPages, 0, 1)
	}
	entry.appPages = append(entry.appPages, appPage{scope, token, state})
	return token
}

// TakeAppPage consumes a matching page before dispatch. Never replay an
// upstream request after a lost response or let two readers race a cursor.
func (s *Store) TakeAppPage(owner OwnerHash, scope AppPageScope, token string) AppPageState {
	if s == nil || token == "" {
		return AppPageState{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.liveFileLocked(owner, scope.FileID)
	if entry != nil {
		for i, page := range entry.appPages {
			if page.token == token && page.scope == scope {
				entry.appPages = slices.Delete(entry.appPages, i, i+1)
				return page.state
			}
		}
	}
	return AppPageState{}
}

func AppMediaOwner(userID, accountID int64, memberHash string) (OwnerHash, bool) {
	return deriveMediaOwner("codex-app-video-v1", userID, accountID, memberHash)
}

func (s *Store) UploadAppVideo(c *gin.Context, owner OwnerHash) {
	s.upload(c, owner, true, true)
}

func (s *Store) AppVideo(ctx context.Context, owner OwnerHash, id string, remote Remote) (string, error) {
	entry, release, ok := s.acquireMedia(owner, true, id)
	if !ok {
		return "", errors.New("unknown staged file")
	}
	defer release()
	if entry.media.audioMIME != "" {
		return "", errors.New("expected a staged video")
	}
	s.mu.Lock()
	if prev := entry.appVideo; prev != nil {
		s.mu.Unlock()
		select {
		case <-prev.ready:
			return prev.ref, prev.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	upload := &appVideoRef{ready: make(chan struct{})}
	entry.appVideo = upload
	s.mu.Unlock()
	upload.ref, upload.err = remote.Upload(ctx, entry.data, "")
	s.mu.Lock()
	if upload.err != nil {
		entry.appVideo = nil
	}
	close(upload.ready)
	s.mu.Unlock()
	return upload.ref, upload.err
}

// AppTools uses the same fixed endpoint, protocol negotiation and response
// bounds as video_view. Only a rejected read-only probe may be retried.
func (r Remote) AppTools(ctx context.Context, allow map[string]bool) (map[string]AppTool, error) {
	if err := r.checkReady(); err != nil {
		return nil, err
	}
	probeCtx, cancel := withStageTimeout(ctx, createTimeout)
	defer cancel()
	list := func(init bool) (map[string]AppTool, error) {
		s := &mcpSession{
			remote: r, protocol: mcpProtocolVersion, isToolsList: true,
			workingLease:  WorkingLeaseFromContext(ctx),
			headerTimeout: r.effectiveHeaderTimeout(), idleReadTimout: r.effectiveIdleReadTimeout(),
		}
		defer s.close(ctx)
		if s.workingLease != nil {
			defer s.workingLease.ClearReadBytes()
		}
		if init {
			if err := s.initialize(probeCtx); err != nil {
				return nil, err
			}
		}
		tools := make(map[string]AppTool)
		seen := make(map[string]bool)
		_, err := s.walkTools(probeCtx, func(raw ojson.Result) bool {
			name := raw.Get("name").String()
			if !allow[name] {
				return false
			}
			name = strings.Clone(name)
			if seen[name] {
				delete(tools, name)
				return false
			}
			seen[name] = true
			app := raw.Get("_meta._codex_apps")
			uri := app.Get("resource_uri").String()
			if uri == "" || len(uri) > 1024 || strings.ContainsAny(uri, "\r\n") {
				return false
			}
			var schema struct {
				Type       string                     `json:"type"`
				Properties map[string]json.RawMessage `json:"properties"`
				Required   []string                   `json:"required"`
			}
			if json.Unmarshal(rawJSONBytesNoCopy(raw.Get("inputSchema").Raw), &schema) != nil ||
				schema.Type != "object" || len(schema.Properties) > 64 || len(schema.Required) > 64 {
				return false
			}
			tool := AppTool{
				Name: name, ResourceURI: strings.Clone(uri), ContainsMCP: app.Get("contains_mcp_source").Bool(),
				Destructive: raw.Get("annotations.destructiveHint").Bool(),
				Required:    schema.Required, Properties: make(map[string]bool, len(schema.Properties)),
			}
			if hint := raw.Get("annotations.readOnlyHint"); hint.Exists() {
				value := hint.Bool()
				tool.ReadOnly = &value
			}
			for k := range schema.Properties {
				tool.Properties[k] = true
			}
			tools[name] = tool
			return false
		})
		if err != nil {
			return nil, err
		}
		return tools, nil
	}
	tools, err := list(false)
	if err != nil && shouldRetryToolsListWithInitialize(err) {
		return list(true)
	}
	return tools, err
}

// CallApp never forwards a client-supplied MCP envelope, session or _meta.
// A tool call can mutate upstream state; never replay it on failure.
func (r Remote) CallApp(ctx context.Context, tool AppTool, args map[string]any) ([]byte, error) {
	if err := r.checkReady(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name": tool.Name, "arguments": args,
			"_meta": map[string]any{"_codex_apps": map[string]any{
				"resource_uri": tool.ResourceURI, "contains_mcp_source": tool.ContainsMCP,
				"call_id": "call_" + uuid.NewString(),
			}},
		},
	})
	if err != nil {
		return nil, err
	}
	s := &mcpSession{
		remote: r, workingLease: WorkingLeaseFromContext(ctx),
		headerTimeout: r.effectiveHeaderTimeout(), idleReadTimout: r.effectiveIdleReadTimeout(),
	}
	defer s.close(ctx)
	if err := s.initialize(ctx); err != nil {
		return nil, err
	}
	return s.request(ctx, body, "1")
}
