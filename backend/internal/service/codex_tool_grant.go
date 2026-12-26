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
)

// The grant belongs to a key, but ownership belongs to the gateway user.
// Never serialize an internal grant as an admin or MCP response.
type CodexToolGrant struct {
	KeyID, UserID, GroupID, AccountID int64
	MemberHash, Revision              string
	Tools                             []string
}

type CodexToolResource struct {
	Kind      string    `json:"kind"`
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at,omitempty"`
}

type CodexToolCall struct {
	UserID    int64     `json:"user_id"`
	AccountID int64     `json:"account_id"`
	Tool      string    `json:"tool"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type CodexToolRepository interface {
	CodexToolGrant(context.Context, int64) (*CodexToolGrant, error)
	SetCodexToolGrant(context.Context, CodexToolGrant) error
	OwnsCodexToolResource(context.Context, CodexToolGrant, string, string) (bool, error)
	ListCodexToolResources(context.Context, CodexToolGrant, []string) ([]CodexToolResource, error)
	StartCodexToolCall(context.Context, CodexToolGrant, string) (int64, error)
	FinishCodexToolCall(context.Context, CodexToolGrant, int64, string, *CodexToolResource) error
	RecentCodexToolCalls(context.Context, int64) ([]CodexToolCall, error)
}

type CodexToolAccount struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type CodexToolSettings struct {
	Accounts  []CodexToolAccount `json:"accounts"`
	Available []string           `json:"available"`
	AccountID int64              `json:"account_id"`
	Tools     []string           `json:"tools"`
	Stale     bool               `json:"stale"`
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

func (s *OpenAIGatewayService) toolMember(k *APIKey, a *Account) string {
	if !validToolKey(k) || a == nil || a.ID <= 0 || !a.IsActive() || !a.Schedulable ||
		!a.matchesSchedulingGroup(k.GroupID) || !a.IsOpenAIOAuth() || a.IsShadow() ||
		a.IsOpenAIAgentIdentity() || a.IsOpenAIPersonalAccessToken() || a.UsesGatewayPool() ||
		a.UsesOpenAIRawRelay() || s.IsOpenAIOAuthRoutedToPlugin(a) || a.IsCodexCLIOnlyEnabled() ||
		(k.Group.RequirePrivacySet && !a.IsPrivacySet()) || strings.TrimSpace(a.GetChatGPTAccountID()) == "" {
		return ""
	}
	member, err := gatewayPoolMemberIdentity(a)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(member)))
}

func (s *OpenAIGatewayService) CodexToolSettings(ctx context.Context, k *APIKey) (*CodexToolSettings, error) {
	repo := s.codexToolRepo()
	if repo == nil || k == nil {
		return nil, ErrCodexToolUnavailable
	}
	g, err := repo.CodexToolGrant(ctx, k.ID)
	if err != nil {
		return nil, err
	}
	out := &CodexToolSettings{
		Accounts: []CodexToolAccount{}, Tools: []string{}, Stale: g != nil,
		Available: slices.Sorted(maps.Keys(codexToolPolicies)),
	}
	out.Recent, err = repo.RecentCodexToolCalls(ctx, k.ID)
	if err != nil || !validToolKey(k) {
		return out, err
	}
	accounts, err := s.accountRepo.ListModelAvailabilityCandidates(ctx, k.GroupID, []string{PlatformOpenAI}, false)
	if err != nil {
		return nil, err
	}
	for i := range accounts {
		a := &accounts[i]
		member := s.toolMember(k, a)
		if member == "" {
			continue
		}
		out.Accounts = append(out.Accounts, CodexToolAccount{ID: a.ID, Name: a.Name})
		if g != nil && g.matches(k, a, member) {
			out.AccountID, out.Tools, out.Stale = a.ID, g.Tools, false
		}
	}
	return out, nil
}

func (g CodexToolGrant) matches(k *APIKey, a *Account, member string) bool {
	return member != "" && g.MemberHash == member && g.UserID == k.UserID && g.KeyID == k.ID &&
		g.GroupID == *k.GroupID && a.ID == g.AccountID && g.Revision != "" && len(g.Tools) > 0
}

func (s *OpenAIGatewayService) SetCodexToolGrant(ctx context.Context, k *APIKey, accountID int64, names []string) error {
	repo := s.codexToolRepo()
	if repo == nil || k == nil || k.ID <= 0 {
		return ErrCodexToolUnavailable
	}
	if len(names) == 0 && accountID == 0 {
		// Revocation must still work after key/group/account deactivation.
		return repo.SetCodexToolGrant(ctx, CodexToolGrant{KeyID: k.ID})
	}
	if !validToolKey(k) || accountID <= 0 || len(names) == 0 || len(names) > len(codexToolPolicies) {
		return ErrCodexToolDenied
	}
	for _, name := range names {
		if _, ok := codexToolPolicies[name]; !ok {
			return ErrCodexToolDenied
		}
	}
	a, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil {
		return ErrCodexToolDenied
	}
	member := s.toolMember(k, a)
	if member == "" {
		return ErrCodexToolDenied
	}
	names = slices.Clone(names)
	slices.Sort(names)
	return repo.SetCodexToolGrant(ctx, CodexToolGrant{
		KeyID: k.ID, UserID: k.UserID, GroupID: *k.GroupID, AccountID: a.ID,
		MemberHash: member, Revision: uuid.NewString(), Tools: slices.Compact(names),
	})
}

// CodexTools is request-scoped, never shared between MCP sessions or keys.
type CodexTools struct {
	gateway *OpenAIGatewayService
	repo    CodexToolRepository
	grant   CodexToolGrant
	key     *APIKey
	account *Account
}

func (s *OpenAIGatewayService) AuthorizeCodexTools(ctx context.Context, k *APIKey) (*CodexTools, error) {
	repo := s.codexToolRepo()
	if !validToolKey(k) || repo == nil {
		return nil, ErrCodexToolDenied
	}
	g, err := repo.CodexToolGrant(ctx, k.ID)
	if err != nil {
		return nil, ErrCodexToolUnavailable
	}
	if g == nil || g.UserID != k.UserID || g.GroupID != *k.GroupID {
		return nil, ErrCodexToolDenied
	}
	a, err := s.accountRepo.GetByID(ctx, g.AccountID)
	if err != nil || a == nil || !g.matches(k, a, s.toolMember(k, a)) {
		return nil, ErrCodexToolDenied
	}
	if !a.IsSchedulable() {
		return nil, ErrCodexToolUnavailable
	}
	return &CodexTools{gateway: s, repo: repo, grant: *g, key: k, account: a}, nil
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
