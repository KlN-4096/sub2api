package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/google/uuid"
)

var (
	ErrCodexToolDenied      = errors.New("access to Codex tools not granted")
	ErrCodexToolUnavailable = errors.New("unable to access Codex tools")
	ErrCodexToolBusy        = errors.New("no capacity for Codex tools")
	ErrCodexToolTurnMissing = errors.New("no matching Codex conversation turn")
)

// Only the member, revision and tool selection are persisted per account.
// Caller fields are populated from the authenticated request, never the client.
type CodexToolGrant struct {
	KeyID, UserID, GroupID, AccountID int64
	MemberHash, Revision, PinRevision string
	Tools                             []string
}

type CodexToolResource struct {
	Kind      string    `json:"kind"`
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at,omitempty"`

	// Private lookup hint and proof for a completed Sound file. Never send
	// either field to MCP clients, including through list_my_resources.
	SoundTaskID string `json:"-"`
	SoundSHA256 []byte `json:"-"`
}

type CodexToolCall struct {
	KeyID     int64     `json:"key_id"`
	UserID    int64     `json:"user_id"`
	AccountID int64     `json:"account_id"`
	Tool      string    `json:"tool"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type CodexToolRepository interface {
	CodexToolGrants(context.Context, []int64) (map[int64]CodexToolGrant, error)
	SetCodexToolGrants(context.Context, []CodexToolGrant) error
	CodexToolRoute(context.Context, int64) (CodexToolRoute, error)
	SetCodexToolRoute(context.Context, int64, CodexToolRoute) error
	OwnedCodexToolResource(context.Context, CodexToolGrant, string, string) (*CodexToolResource, error)
	ListCodexToolResources(context.Context, CodexToolGrant, []string) ([]CodexToolResource, error)
	StartCodexToolCall(context.Context, CodexToolGrant, string) (int64, error)
	FinishCodexToolCall(context.Context, CodexToolGrant, int64, string, *CodexToolResource) error
	RecentCodexToolCalls(context.Context, int64) ([]CodexToolCall, error)
}

type CodexToolAccount struct {
	ID         int64    `json:"id"`
	Name       string   `json:"name"`
	Eligible   bool     `json:"eligible"`
	Configured bool     `json:"configured"`
	Stale      bool     `json:"stale"`
	Tools      []string `json:"tools"`
}

type CodexToolSettings struct {
	Accounts  []CodexToolAccount `json:"accounts"`
	Available []string           `json:"available"`
	Recent    []CodexToolCall    `json:"recent"`
}

func (s *OpenAIGatewayService) codexToolRepo() CodexToolRepository {
	repo, _ := s.accountRepo.(CodexToolRepository)
	return repo
}

func validToolKey(k *APIKey) bool {
	return k != nil && k.ID > 0 && k.UserID > 0 && k.User != nil && k.User.ID == k.UserID &&
		k.GroupID != nil && *k.GroupID > 0 && k.Group != nil && k.Group.ID == *k.GroupID &&
		k.Group.Platform == PlatformOpenAI && k.Group.IsActive() && k.User.IsActive() && k.IsActive()
}

func codexToolMember(a *Account) string {
	if a == nil || !a.IsActive() || !a.Schedulable || !a.IsOpenAIOAuth() || a.IsShadow() ||
		a.IsOpenAIAgentIdentity() || a.IsOpenAIPersonalAccessToken() || a.UsesGatewayPool() ||
		a.UsesOpenAIRawRelay() || a.IsCodexCLIOnlyEnabled() ||
		strings.TrimSpace(a.GetOpenAIAccessToken()) == "" || strings.TrimSpace(a.GetChatGPTAccountID()) == "" {
		return ""
	}
	member, err := gatewayPoolMemberIdentity(a)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(member)))
}

func (s *OpenAIGatewayService) eligibleToolMember(a *Account) string {
	if member := codexToolMember(a); member != "" && !s.IsOpenAIOAuthRoutedToPlugin(a) {
		return member
	}
	return ""
}

func (s *OpenAIGatewayService) toolMember(k *APIKey, a *Account) string {
	if !validToolKey(k) || a == nil || a.ID <= 0 || !a.matchesSchedulingGroup(k.GroupID) ||
		(k.Group.RequirePrivacySet && !a.IsPrivacySet()) {
		return ""
	}
	return s.eligibleToolMember(a)
}

func availableCodexTools() []string {
	return slices.Sorted(maps.Keys(codexToolPolicies))
}

// DefaultCodexToolGrant is only used at creation. Persist a snapshot of the
// allowlist: later releases, edits and reauthorizations must not add grants.
func DefaultCodexToolGrant(a *Account) (CodexToolGrant, bool) {
	member := codexToolMember(a)
	if member == "" {
		return CodexToolGrant{}, false
	}
	return CodexToolGrant{MemberHash: member, Revision: uuid.NewString(), Tools: availableCodexTools()}, true
}

const maxCodexToolBatch = 500

func (s *OpenAIGatewayService) codexToolAccounts(ctx context.Context, ids []int64) ([]*Account, error) {
	if len(ids) == 0 || len(ids) > maxCodexToolBatch {
		return nil, ErrCodexToolDenied
	}
	if s.codexToolRepo() == nil {
		return nil, ErrCodexToolUnavailable
	}
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id <= 0 || seen[id] {
			return nil, ErrCodexToolDenied
		}
		seen[id] = true
	}
	accounts, err := s.accountRepo.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if len(accounts) != len(ids) {
		return nil, ErrCodexToolDenied
	}
	return accounts, nil
}

func (s *OpenAIGatewayService) CodexToolSettings(ctx context.Context, ids []int64) (*CodexToolSettings, error) {
	accounts, err := s.codexToolAccounts(ctx, ids)
	if err != nil {
		return nil, err
	}
	repo := s.codexToolRepo()
	grants, err := repo.CodexToolGrants(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := &CodexToolSettings{Available: availableCodexTools(), Recent: []CodexToolCall{}}
	for _, a := range accounts {
		member := s.eligibleToolMember(a)
		g, configured := grants[a.ID]
		row := CodexToolAccount{ID: a.ID, Name: a.Name, Eligible: member != "", Configured: configured,
			Stale: configured && len(g.Tools) > 0 && member != g.MemberHash, Tools: []string{}}
		if row.Eligible {
			if !configured {
				row.Tools = out.Available // preselection, not an authorization
			} else if !row.Stale {
				row.Tools = append(row.Tools, g.Tools...)
			}
		}
		out.Accounts = append(out.Accounts, row)
	}
	if len(ids) == 1 {
		out.Recent, err = repo.RecentCodexToolCalls(ctx, ids[0])
	}
	return out, err
}

func (g CodexToolGrant) matches(k *APIKey, a *Account, member string) bool {
	return member != "" && g.MemberHash == member && g.UserID == k.UserID && g.KeyID == k.ID &&
		g.GroupID == *k.GroupID && a.ID == g.AccountID && g.Revision != "" && len(g.Tools) > 0
}

func (s *OpenAIGatewayService) SetCodexToolGrants(ctx context.Context, ids []int64, names []string) error {
	if names == nil || len(names) > len(codexToolPolicies) {
		return ErrCodexToolDenied
	}
	for _, name := range names {
		if _, ok := codexToolPolicies[name]; !ok {
			return ErrCodexToolDenied
		}
	}
	accounts, err := s.codexToolAccounts(ctx, ids)
	if err != nil {
		return err
	}
	names = slices.Clone(names)
	slices.Sort(names)
	names = slices.Compact(names)
	grants := make([]CodexToolGrant, 0, len(accounts))
	for _, a := range accounts {
		member := s.eligibleToolMember(a)
		// An explicit empty selection always revokes, including inactive rows.
		if member == "" && len(names) > 0 {
			return ErrCodexToolDenied
		}
		grants = append(grants, CodexToolGrant{AccountID: a.ID, MemberHash: member, Revision: uuid.NewString(), Tools: names})
	}
	return s.codexToolRepo().SetCodexToolGrants(ctx, grants)
}

// CodexTools is request-scoped, never shared between MCP sessions or keys.
type CodexTools struct {
	gateway *OpenAIGatewayService
	repo    CodexToolRepository
	grant   CodexToolGrant
	key     *APIKey
	account *Account
	turn    CodexToolTurn
}

func (t *CodexTools) remote(ctx context.Context) (openaivideo.Remote, error) {
	s, a := t.gateway, t.account
	token, _, err := s.GetAccessToken(ctx, a)
	token = strings.TrimSpace(token)
	if err != nil || token == "" {
		return openaivideo.Remote{}, ErrCodexToolUnavailable
	}
	// A refresh or a stale provider cache can return a different, possibly
	// opaque bearer. Do not attach the old row's member metadata to it.
	if token != strings.TrimSpace(a.GetOpenAIAccessToken()) {
		a, err = s.accountRepo.GetByID(ctx, t.grant.AccountID)
		if err != nil || a == nil || !a.IsSchedulable() || strings.TrimSpace(a.GetOpenAIAccessToken()) != token ||
			!t.grant.matches(t.key, a, s.toolMember(t.key, a)) {
			return openaivideo.Remote{}, ErrCodexToolDenied
		}
	}
	proxyURL, err := resolveConfiguredProxyURL(ctx, nil, a.ProxyID, a.Proxy)
	if err != nil {
		return openaivideo.Remote{}, ErrCodexToolUnavailable
	}
	idle := resolveOpenAIVideoStreamIdleTimeout(s.cfg)
	return openaivideo.Remote{
		Token: token, AccountID: strings.TrimSpace(a.GetChatGPTAccountID()),
		UserAgent: CodexCanonicalUserAgent(), FedRAMP: a.IsChatGPTAccountFedRAMP(),
		HeaderTimeout: idle, IdleReadTimeout: idle,
		Do: func(req *http.Request) (*http.Response, error) {
			return s.doOpenAIVideoDirectHTTP(req, proxyURL, a, false)
		},
	}, nil
}
