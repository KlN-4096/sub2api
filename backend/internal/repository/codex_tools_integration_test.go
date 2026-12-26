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
	newGrant := func(user int64) service.CodexToolGrant {
		g := service.CodexToolGrant{GroupID: group, AccountID: account, UserID: user, MemberHash: "member",
			Revision: uuid.NewString(), Tools: []string{"sites_create_site", "sites_get_site"}}
		if g.UserID == 0 {
			require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO users(email,password_hash) VALUES ($1,'test') RETURNING id`,
				uuid.NewString()+"@example.com").Scan(&g.UserID))
		}
		require.NoError(t, tx.QueryRowContext(ctx, `INSERT INTO api_keys(user_id,key,name,group_id) VALUES ($1,$2,'tools',$3) RETURNING id`,
			g.UserID, uuid.NewString(), group).Scan(&g.KeyID))
		require.NoError(t, repo.SetCodexToolGrant(ctx, g))
		got, err := repo.CodexToolGrant(ctx, g.KeyID)
		require.NoError(t, err)
		require.Equal(t, &g, got)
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
		owned, err := repo.OwnsCodexToolResource(ctx, g, "site", "test-site")
		require.NoError(t, err)
		require.Equal(t, g.UserID == alice.UserID, owned)
		list, err := repo.ListCodexToolResources(ctx, g, []string{"site"})
		require.NoError(t, err)
		require.Equal(t, owned, len(list) == 1)
	}
	calls, err := repo.RecentCodexToolCalls(ctx, bob.KeyID)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.Equal(t, "unverified", calls[0].Status)
	id, err := repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.NoError(t, err)
	require.NoError(t, repo.FinishCodexToolCall(ctx, alice, id, "denied", nil))
	require.Error(t, repo.FinishCodexToolCall(ctx, alice, id, "ok", nil))
	old := alice
	alice.Revision = uuid.NewString()
	require.NoError(t, repo.SetCodexToolGrant(ctx, alice))
	_, err = repo.StartCodexToolCall(ctx, old, "sites_get_site")
	require.ErrorIs(t, err, service.ErrCodexToolDenied)
	require.NoError(t, repo.SetCodexToolGrant(ctx, service.CodexToolGrant{KeyID: alice.KeyID}))
	g, err := repo.CodexToolGrant(ctx, alice.KeyID)
	require.NoError(t, err)
	require.Nil(t, g)
	_, err = repo.StartCodexToolCall(ctx, alice, "sites_get_site")
	require.ErrorIs(t, err, service.ErrCodexToolDenied)
}
