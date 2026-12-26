package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

var _ service.CodexToolRepository = (*accountRepository)(nil)

func (r *accountRepository) CodexToolGrant(ctx context.Context, keyID int64) (*service.CodexToolGrant, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT user_id, group_id, account_id, member_hash, tools, revision
		FROM codex_tool_grants WHERE api_key_id=$1`, keyID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return nil, rows.Err()
	}
	g := &service.CodexToolGrant{KeyID: keyID}
	if err := rows.Scan(&g.UserID, &g.GroupID, &g.AccountID, &g.MemberHash, pq.Array(&g.Tools), &g.Revision); err != nil {
		return nil, err
	}
	return g, rows.Close()
}

func (r *accountRepository) SetCodexToolGrant(ctx context.Context, g service.CodexToolGrant) error {
	if len(g.Tools) == 0 {
		_, err := r.sql.ExecContext(ctx, `DELETE FROM codex_tool_grants WHERE api_key_id=$1`, g.KeyID)
		return err
	}
	result, err := r.sql.ExecContext(ctx, `INSERT INTO codex_tool_grants
		(api_key_id, user_id, group_id, account_id, member_hash, tools, revision)
		SELECT k.id, k.user_id, k.group_id, $4, $5, $6, $7 FROM api_keys k
		WHERE k.id=$1 AND k.user_id=$2 AND k.group_id=$3 AND k.deleted_at IS NULL
		AND EXISTS (SELECT 1 FROM account_groups WHERE group_id=k.group_id AND account_id=$4)
		ON CONFLICT (api_key_id) DO UPDATE SET user_id=excluded.user_id, group_id=excluded.group_id,
		account_id=excluded.account_id, member_hash=excluded.member_hash, tools=excluded.tools,
		revision=excluded.revision, updated_at=now()`,
		g.KeyID, g.UserID, g.GroupID, g.AccountID, g.MemberHash, pq.Array(g.Tools), g.Revision)
	if err != nil {
		return err
	}
	return requireCodexToolRow(result)
}

func requireCodexToolRow(result sql.Result) error {
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return service.ErrCodexToolDenied
	}
	return nil
}

func (r *accountRepository) OwnsCodexToolResource(ctx context.Context, g service.CodexToolGrant, kind, id string) (bool, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT 1 FROM codex_tool_resources
		WHERE member_hash=$1 AND kind=$2 AND resource_id=$3 AND user_id=$4 AND account_id=$5`,
		g.MemberHash, kind, id, g.UserID, g.AccountID)
	if err != nil {
		return false, err
	}
	found := rows.Next()
	return found, errors.Join(rows.Err(), rows.Close())
}

func (r *accountRepository) ListCodexToolResources(ctx context.Context, g service.CodexToolGrant, kinds []string) ([]service.CodexToolResource, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT kind, resource_id, created_at FROM codex_tool_resources
		WHERE user_id=$1 AND account_id=$2 AND member_hash=$3 AND kind=ANY($4)
		ORDER BY created_at DESC, resource_id LIMIT 100`, g.UserID, g.AccountID, g.MemberHash, pq.Array(kinds))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []service.CodexToolResource{}
	for rows.Next() {
		var resource service.CodexToolResource
		if err := rows.Scan(&resource.Kind, &resource.ID, &resource.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, resource)
	}
	return out, rows.Err()
}

// A revocation or change of key ownership invalidates even an already
// initialized MCP client. Never start an upstream operation without a receipt.
func (r *accountRepository) StartCodexToolCall(ctx context.Context, g service.CodexToolGrant, name string) (int64, error) {
	rows, err := r.sql.QueryContext(ctx, `INSERT INTO codex_tool_calls
		(user_id, api_key_id, account_id, tool_name, status)
		SELECT g.user_id, g.api_key_id, g.account_id, $3, 'started'
		FROM codex_tool_grants g JOIN api_keys k ON k.id=g.api_key_id
		WHERE g.api_key_id=$1 AND g.revision=$2 AND k.group_id=g.group_id
		  AND k.user_id=g.user_id AND k.deleted_at IS NULL RETURNING id`, g.KeyID, g.Revision, name)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return 0, err
		}
		return 0, service.ErrCodexToolDenied
	}
	var id int64
	if err := rows.Scan(&id); err != nil {
		return 0, err
	}
	return id, rows.Close()
}

func (r *accountRepository) FinishCodexToolCall(ctx context.Context, g service.CodexToolGrant, id int64, status string, resource *service.CodexToolResource) error {
	// Register a resource and mark the receipt in the same statement. An ID
	// collision must never overwrite ownership or release the result.
	var kind, rid string
	if resource != nil {
		kind, rid = resource.Kind, resource.ID
	}
	rows, err := r.sql.QueryContext(ctx, `WITH pending AS (
		SELECT id, user_id, account_id FROM codex_tool_calls
		WHERE id=$1 AND api_key_id=$2 AND user_id=$3 AND account_id=$4 AND status='started' FOR UPDATE
	), registered AS (
		INSERT INTO codex_tool_resources (member_hash, kind, resource_id, user_id, account_id)
		SELECT $5, $6, $7, user_id, account_id FROM pending WHERE $6::text <> '' AND $8::text='ok'
		ON CONFLICT DO NOTHING RETURNING resource_id
	)
	UPDATE codex_tool_calls SET status=CASE
		WHEN $6<>'' AND NOT EXISTS (SELECT 1 FROM registered) THEN 'unverified'
		ELSE $8 END WHERE id IN (SELECT id FROM pending) RETURNING status`,
		id, g.KeyID, g.UserID, g.AccountID, g.MemberHash, kind, rid, status)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return errors.New("missing pending Codex tool receipt")
	}
	var actual string
	if err := rows.Scan(&actual); err != nil {
		return err
	}
	if actual != status {
		return service.ErrCodexToolDenied
	}
	return rows.Close()
}

func (r *accountRepository) RecentCodexToolCalls(ctx context.Context, keyID int64) ([]service.CodexToolCall, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT user_id, account_id, tool_name, status, created_at
		FROM codex_tool_calls WHERE api_key_id=$1 ORDER BY id DESC LIMIT 20`, keyID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []service.CodexToolCall{}
	for rows.Next() {
		var call service.CodexToolCall
		if err := rows.Scan(&call.UserID, &call.AccountID, &call.Tool, &call.Status, &call.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, call)
	}
	return out, rows.Err()
}
