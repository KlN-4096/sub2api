//go:build integration

package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestCodexToolReceipts(t *testing.T) {
	ctx, tx := t.Context(), testTx(t)
	repo := newAccountRepositoryWithSQL(nil, tx, nil)
	var group, account int64
	require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO groups(name,platform) VALUES ($1,'openai') RETURNING id`, uuid.NewString()).Scan(&group))
	require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO accounts(name,platform,type) VALUES ('tools','openai','oauth') RETURNING id`).Scan(&account))
	_, err := tx.ExecContext(ctx, `INSERT INTO account_groups(account_id,group_id) VALUES ($1,$2)`, account, group)
	require.NoError(t, err)
	cfg := service.CodexToolGrant{AccountID: account, MemberHash: "member", Revision: uuid.NewString(),
		Tools: []string{"sites_create_site", "sites_get_site"}}
	require.NoError(t, repo.SetCodexToolGrants(ctx, []service.CodexToolGrant{cfg}))
	got, err := repo.CodexToolGrants(ctx, []int64{account})
	require.NoError(t, err)
	require.Equal(t, cfg, got[account])
	route, err := repo.CodexToolRoute(ctx, group)
	require.NoError(t, err)
	require.Zero(t, route.AccountID)
	newGrant := func(user int64) service.CodexToolGrant {
		g := cfg
		g.GroupID, g.UserID = group, user
		if g.UserID == 0 {
			require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO users(email,password_hash) VALUES ($1,'test') RETURNING id`,
				uuid.NewString()+"@example.com").Scan(&g.UserID))
		}
		require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,key,name,group_id) VALUES ($1,$2,'tools',$3) RETURNING id`,
			g.UserID, uuid.NewString(), group).Scan(&g.KeyID))
		return g
	}
	alice, bob := newGrant(0), newGrant(0)
	otherKey := newGrant(alice.UserID)
	create := func(g service.CodexToolGrant) error {
		id, err := repo.StartCodexToolCall(ctx, g, "sites_create_site")
		require.NoError(t, err)
		return repo.FinishCodexToolCall(ctx, g, id, "ok", &service.CodexToolResource{Kind: "site", ID: "test-site"})
	}
	require.NoError(t, create(alice))
	require.ErrorIs(t, create(bob), service.ErrCodexToolDenied)
	for _, g := range []service.CodexToolGrant{alice, otherKey, bob} {
		owned, err := repo.OwnedCodexToolResource(ctx, g, "site", "test-site")
		require.NoError(t, err)
		require.Equal(t, g.UserID == alice.UserID, owned != nil)
		list, err := repo.ListCodexToolResources(ctx, g, []string{"site"})
		require.NoError(t, err)
		require.Equal(t, owned != nil, len(list) == 1)
	}
	calls, err := repo.RecentCodexToolCalls(ctx, account)
	require.NoError(t, err)
	require.Len(t, calls, 2)
	require.Equal(t, bob.KeyID, calls[0].KeyID)
	require.Equal(t, "unverified", calls[0].Status)
	id, err := repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.NoError(t, err)
	require.NoError(t, repo.FinishCodexToolCall(ctx, alice, id, "denied", nil))
	require.Error(t, repo.FinishCodexToolCall(ctx, alice, id, "ok", nil))
	registerSound := func(g service.CodexToolGrant, public, private string, digest []byte) error {
		call, err := repo.StartCodexToolCall(ctx, g, "sound_generate_audio")
		require.NoError(t, err)
		return repo.FinishCodexToolCall(ctx, g, call, "ok", &service.CodexToolResource{
			Kind: "audio_task", ID: public, SoundTaskID: private, SoundSHA256: digest,
		})
	}
	digest := make([]byte, 32)
	require.NoError(t, registerSound(alice, "snd_new", "task-1", digest))
	require.ErrorIs(t, registerSound(bob, "snd_replay", "task-1", digest), service.ErrCodexToolDenied)
	require.ErrorIs(t, registerSound(bob, "task-1", "", nil), service.ErrCodexToolDenied)
	require.NoError(t, registerSound(bob, "legacy", "", nil))
	require.ErrorIs(t, registerSound(alice, "snd_taken", "legacy", digest), service.ErrCodexToolDenied)
	own, err := repo.OwnedCodexToolResource(ctx, otherKey, "audio_task", "snd_new")
	require.NoError(t, err)
	require.NotNil(t, own)
	require.Equal(t, "task-1", own.SoundTaskID)
	require.Equal(t, digest, own.SoundSHA256)
	foreign, err := repo.OwnedCodexToolResource(ctx, bob, "audio_task", "snd_new")
	require.NoError(t, err)
	require.Nil(t, foreign)
	audio, err := repo.ListCodexToolResources(ctx, alice, []string{"audio_task"})
	require.NoError(t, err)
	require.Len(t, audio, 1)
	require.Equal(t, "snd_new", audio[0].ID)
	require.Empty(t, audio[0].SoundTaskID)
	require.Empty(t, audio[0].SoundSHA256)
	route.AccountID, route.MemberHash, route.Revision = account, "member", uuid.NewString()
	require.NoError(t, repo.SetCodexToolRoute(ctx, group, route))
	pin, err := repo.CodexToolRoute(ctx, group)
	require.NoError(t, err)
	require.Equal(t, route, pin)
	_, err = repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.ErrorIs(t, err, service.ErrCodexToolDenied)
	alice.PinRevision = pin.Revision
	_, err = repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.NoError(t, err)
	cfg.Revision, cfg.Tools = uuid.NewString(), []string{}
	require.NoError(t, repo.SetCodexToolGrants(ctx, []service.CodexToolGrant{cfg}))
	got, err = repo.CodexToolGrants(ctx, []int64{account})
	require.NoError(t, err)
	require.Contains(t, got, account)
	require.Empty(t, got[account].Tools)
	_, err = repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.ErrorIs(t, err, service.ErrCodexToolDenied)
	require.ErrorIs(t, repo.SetCodexToolRoute(ctx, group, route), service.ErrCodexToolDenied)
	require.NoError(t, repo.SetCodexToolRoute(ctx, group, service.CodexToolRoute{}))
}

func TestCodexToolNewAccountDefaults(t *testing.T) {
	ctx, tx := t.Context(), testEntTx(t)
	repo := newAccountRepositoryWithSQL(tx.Client(), tx, nil)
	a := service.Account{
		Name: "new direct account", Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth,
		Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"chatgpt_account_id": "acct-1", "chatgpt_user_id": "user-1", "access_token": "fixture"},
	}
	b, other := a, a
	other.Type = service.AccountTypeAPIKey
	require.NoError(t, repo.Create(ctx, &a))
	require.NoError(t, repo.CreateWithAccountGroups(ctx, &b, nil))
	require.NoError(t, repo.Create(ctx, &other))
	ids := []int64{a.ID, b.ID, other.ID}
	initial, err := repo.CodexToolGrants(ctx, ids)
	require.NoError(t, err)
	require.Len(t, initial, 2)
	require.NotContains(t, initial, other.ID)
	require.Len(t, initial[a.ID].Tools, 15)
	require.Equal(t, initial[a.ID].Tools, initial[b.ID].Tools)
	require.NotEqual(t, initial[a.ID].Revision, initial[b.ID].Revision)
	var batch []service.CodexToolGrant
	for _, g := range initial {
		g.Tools, g.Revision = []string{"sites_get_site"}, uuid.NewString()
		batch = append(batch, g)
	}
	require.NoError(t, repo.SetCodexToolGrants(ctx, batch))
	saved, err := repo.CodexToolGrants(ctx, ids)
	require.NoError(t, err)
	for _, g := range batch {
		require.Equal(t, g, saved[g.AccountID])
	}
}
