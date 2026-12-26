package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

// CodexToolRoute is read from the current group, not from an API key snapshot.
// A missing pin is follow mode; a stale pin is never treated as a missing one.
type CodexToolRoute struct {
	AccountID      int64
	MemberHash     string
	Revision       string
	RequirePrivacy bool
}

type CodexToolRouteSettings struct {
	AccountID int64                  `json:"account_id"`
	Stale     bool                   `json:"stale"`
	Accounts  []CodexToolRouteOption `json:"accounts"`
}

type CodexToolRouteOption struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// CodexToolTurn identifies one client turn. The same API key may be serving
// unrelated conversations concurrently. Never fall back to its last account.
type CodexToolTurn struct {
	ThreadID string
	TurnID   string
}

func (t CodexToolTurn) valid() bool {
	for _, id := range []string{t.ThreadID, t.TurnID} {
		if len(id) == 0 || len(id) > 128 {
			return false
		}
		for _, c := range id {
			if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
				continue
			}
			return false
		}
	}
	return true
}

func (t CodexToolTurn) cacheKey(k *APIKey) string {
	raw := fmt.Sprintf("%d:%d:%d:%s:%s", k.UserID, k.ID, *k.GroupID, t.ThreadID, t.TurnID)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
}

// Read the original ingress values, before Codex identity namespacing. A WS
// handshake applies only to the first frame, never subsequent response.create.
func CodexToolIngressTurn(body []byte, header string) CodexToolTurn {
	meta := gjson.GetBytes(body, "client_metadata")
	if !meta.Exists() && header == "" {
		return CodexToolTurn{}
	}
	nested := meta.Get("x-codex-turn-metadata").String()
	if nested == "" {
		nested = header
	}
	turn := CodexToolTurn{ThreadID: meta.Get("thread_id").Str, TurnID: meta.Get("turn_id").Str}
	if nested != "" {
		parsed := gjson.Parse(nested)
		if kind := parsed.Get("request_kind").Str; kind != "" && kind != "turn" {
			return CodexToolTurn{}
		}
		for name, dest := range map[string]*string{"thread_id": &turn.ThreadID, "turn_id": &turn.TurnID} {
			if value := parsed.Get(name).Str; value != "" {
				if *dest != "" && *dest != value {
					return CodexToolTurn{}
				}
				*dest = value
			}
		}
	}
	// A generate:false prewarm can be answered entirely inside the gateway.
	// It must not create or replace an inference route.
	if !turn.valid() || gjson.GetBytes(body, "generate").Type == gjson.False {
		return CodexToolTurn{}
	}
	return turn
}

// Shared by gateway workers. Keep only hashed turn identity and the exact
// dispatched member, not the prompt, key, token, or a schedulable alternative.
type CodexToolTurnCache interface {
	StoreCodexToolTurn(ctx context.Context, key, value string, ttl time.Duration) error
	GetCodexToolTurn(ctx context.Context, key string) (string, error)
}

const codexToolTurnTTL = 30 * time.Minute

func (s *OpenAIGatewayService) BindCodexToolTurn(ctx context.Context, key *APIKey, a *Account, turn CodexToolTurn) {
	cache, ok := s.cache.(CodexToolTurnCache)
	if !ok || !turn.valid() || !validToolKey(key) || a == nil {
		return
	}
	// A failover to an incompatible account must invalidate the previous
	// route too. Only a later dispatch in this same turn can replace it.
	value := "unavailable"
	if member := s.toolMember(key, a); member != "" {
		value = fmt.Sprintf("%d:%s", a.ID, member)
	}
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := cache.StoreCodexToolTurn(ctx, turn.cacheKey(key), value, codexToolTurnTTL); err != nil {
		slog.Warn("codex tool turn binding unavailable", "account_id", a.ID)
	}
}

func (s *OpenAIGatewayService) resolveCodexToolTurn(ctx context.Context, k *APIKey, turn CodexToolTurn) (int64, string, error) {
	cache, ok := s.cache.(CodexToolTurnCache)
	if !ok || !turn.valid() {
		return 0, "", ErrCodexToolTurnMissing
	}
	value, err := cache.GetCodexToolTurn(ctx, turn.cacheKey(k))
	if err != nil {
		return 0, "", ErrCodexToolUnavailable
	}
	if value == "" {
		return 0, "", ErrCodexToolTurnMissing
	}
	id, member, _ := strings.Cut(value, ":")
	accountID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || accountID <= 0 || member == "" {
		return 0, "", ErrCodexToolDenied
	}
	return accountID, member, nil
}

func (s *OpenAIGatewayService) codexToolCandidates(ctx context.Context, groupID int64, privacy bool) ([]Account, map[int64]CodexToolGrant, error) {
	accounts, err := s.accountRepo.ListModelAvailabilityCandidates(ctx, &groupID, []string{PlatformOpenAI}, false)
	if err != nil {
		return nil, nil, err
	}
	ids := make([]int64, 0, len(accounts))
	for i := range accounts {
		ids = append(ids, accounts[i].ID)
	}
	grants, err := s.codexToolRepo().CodexToolGrants(ctx, ids)
	if err != nil {
		return nil, nil, err
	}
	eligible := slices.DeleteFunc(accounts, func(a Account) bool {
		g := grants[a.ID]
		return len(g.Tools) == 0 || g.MemberHash == "" || g.MemberHash != s.eligibleToolMember(&a) ||
			!a.matchesSchedulingGroup(&groupID) || privacy && !a.IsPrivacySet()
	})
	return eligible, grants, nil
}

func (s *OpenAIGatewayService) CodexToolRouteSettings(ctx context.Context, groupID int64) (*CodexToolRouteSettings, error) {
	repo := s.codexToolRepo()
	if repo == nil || groupID <= 0 {
		return nil, ErrCodexToolDenied
	}
	route, err := repo.CodexToolRoute(ctx, groupID)
	if err != nil {
		return nil, err
	}
	accounts, grants, err := s.codexToolCandidates(ctx, groupID, route.RequirePrivacy)
	if err != nil {
		return nil, err
	}
	out := &CodexToolRouteSettings{AccountID: route.AccountID, Stale: route.AccountID != 0, Accounts: []CodexToolRouteOption{}}
	for i := range accounts {
		a := &accounts[i]
		out.Accounts = append(out.Accounts, CodexToolRouteOption{ID: a.ID, Name: a.Name})
		if a.ID == route.AccountID && grants[a.ID].MemberHash == route.MemberHash {
			out.Stale = false
		}
	}
	return out, nil
}

func (s *OpenAIGatewayService) SetCodexToolRoute(ctx context.Context, groupID, accountID int64) error {
	repo := s.codexToolRepo()
	if repo == nil || groupID <= 0 || accountID < 0 {
		return ErrCodexToolDenied
	}
	current, err := repo.CodexToolRoute(ctx, groupID)
	if err != nil {
		return err
	}
	if accountID == 0 {
		return repo.SetCodexToolRoute(ctx, groupID, CodexToolRoute{})
	}
	a, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil || a == nil || !a.matchesSchedulingGroup(&groupID) || current.RequirePrivacy && !a.IsPrivacySet() {
		return ErrCodexToolDenied
	}
	member := s.eligibleToolMember(a)
	grants, err := repo.CodexToolGrants(ctx, []int64{accountID})
	if err != nil {
		return err
	}
	if member == "" || member != grants[accountID].MemberHash || len(grants[accountID].Tools) == 0 {
		return ErrCodexToolDenied
	}
	return repo.SetCodexToolRoute(ctx, groupID, CodexToolRoute{
		AccountID: accountID, MemberHash: member, Revision: uuid.NewString(),
	})
}

func (s *OpenAIGatewayService) AuthorizeCodexTools(ctx context.Context, k *APIKey, turn CodexToolTurn, discovery bool) (*CodexTools, error) {
	repo := s.codexToolRepo()
	if !validToolKey(k) || repo == nil {
		return nil, ErrCodexToolDenied
	}
	route, err := repo.CodexToolRoute(ctx, *k.GroupID)
	if err != nil {
		return nil, err
	}
	t := &CodexTools{gateway: s, repo: repo, key: k, turn: turn}
	if route.AccountID == 0 && discovery {
		// MCP starts before the first model request. Advertise the local safe
		// schemas only, without choosing or contacting any upstream. Calls
		// always recheck the actual member, its policy and its live catalog.
		accounts, grants, err := s.codexToolCandidates(ctx, *k.GroupID, route.RequirePrivacy || k.Group.RequirePrivacySet)
		if err != nil {
			return nil, err
		}
		names := make(map[string]bool)
		for i := range accounts {
			for _, name := range grants[accounts[i].ID].Tools {
				names[name] = true
			}
		}
		if len(names) == 0 {
			return nil, ErrCodexToolDenied
		}
		t.grant.Tools = slices.Sorted(maps.Keys(names))
		return t, nil
	}
	accountID, member := route.AccountID, route.MemberHash
	if accountID == 0 {
		accountID, member, err = s.resolveCodexToolTurn(ctx, k, turn)
		if err != nil {
			return nil, err
		}
	}
	grants, err := repo.CodexToolGrants(ctx, []int64{accountID})
	if err != nil {
		return nil, ErrCodexToolUnavailable
	}
	g := grants[accountID]
	g.KeyID, g.UserID, g.GroupID, g.PinRevision = k.ID, k.UserID, *k.GroupID, route.Revision
	if len(g.Tools) == 0 || g.MemberHash != member {
		return nil, ErrCodexToolDenied
	}
	a, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil && !errors.Is(err, ErrAccountNotFound) {
		return nil, ErrCodexToolUnavailable
	}
	if a == nil || !g.matches(k, a, s.toolMember(k, a)) || route.RequirePrivacy && !a.IsPrivacySet() {
		return nil, ErrCodexToolDenied
	}
	if !a.IsSchedulable() {
		return nil, ErrCodexToolUnavailable
	}
	t.account, t.grant = a, g
	return t, nil
}
