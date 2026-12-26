package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

var _ service.CodexToolRepository = (*accountRepository)(nil)

func (r *accountRepository) CodexToolGrants(ctx context.Context, ids []int64) (map[int64]service.CodexToolGrant, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT account_id, member_hash, tools, revision
		FROM codex_tool_account_settings WHERE account_id=ANY($1)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[int64]service.CodexToolGrant, len(ids))
	for rows.Next() {
		var g service.CodexToolGrant
		if err := rows.Scan(&g.AccountID, &g.MemberHash, pq.Array(&g.Tools), &g.Revision); err != nil {
			return nil, err
		}
		out[g.AccountID] = g
	}
	return out, rows.Err()
}

func (r *accountRepository) SetCodexToolGrants(ctx context.Context, grants []service.CodexToolGrant) error {
	return saveCodexToolGrants(ctx, r.sql, grants)
}

// A batch replaces the same selection on every included account, atomically.
func saveCodexToolGrants(ctx context.Context, db sqlExecutor, grants []service.CodexToolGrant) error {
	if len(grants) == 0 {
		return service.ErrCodexToolDenied
	}
	ids := make([]int64, len(grants))
	members, revisions := make([]string, len(grants)), make([]string, len(grants))
	for i, g := range grants {
		ids[i], members[i], revisions[i] = g.AccountID, g.MemberHash, g.Revision
	}
	_, err := db.ExecContext(ctx, `INSERT INTO codex_tool_account_settings(account_id, member_hash, revision, tools)
		SELECT account_id, member_hash, revision, $4::text[]
		FROM unnest($1::bigint[], $2::text[], $3::uuid[]) AS p(account_id, member_hash, revision)
		ORDER BY account_id
		ON CONFLICT (account_id) DO UPDATE SET member_hash=excluded.member_hash,
		tools=excluded.tools, revision=excluded.revision, updated_at=now()`,
		pq.Array(ids), pq.Array(members), pq.Array(revisions), pq.Array(grants[0].Tools))
	return err
}

func (r *accountRepository) CodexToolRoute(ctx context.Context, groupID int64) (service.CodexToolRoute, error) {
	var route service.CodexToolRoute
	rows, err := r.sql.QueryContext(ctx, `SELECT g.require_privacy_set, COALESCE(p.account_id,0),
		COALESCE(p.member_hash,''), COALESCE(p.revision::text,'')
		FROM groups g LEFT JOIN codex_tool_group_pins p ON p.group_id=g.id
		WHERE g.id=$1 AND g.deleted_at IS NULL AND g.platform='openai' AND g.status='active'`, groupID)
	if err != nil {
		return route, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return route, err
		}
		return route, service.ErrCodexToolDenied
	}
	err = rows.Scan(&route.RequirePrivacy, &route.AccountID, &route.MemberHash, &route.Revision)
	return route, err
}

func (r *accountRepository) SetCodexToolRoute(ctx context.Context, groupID int64, route service.CodexToolRoute) error {
	if route.AccountID == 0 {
		_, err := r.sql.ExecContext(ctx, `DELETE FROM codex_tool_group_pins WHERE group_id=$1`, groupID)
		return err
	}
	result, err := r.sql.ExecContext(ctx, `INSERT INTO codex_tool_group_pins(group_id, account_id, member_hash, revision)
		SELECT ag.group_id, ag.account_id, s.member_hash, $4 FROM account_groups ag
		JOIN codex_tool_account_settings s ON s.account_id=ag.account_id
		WHERE ag.group_id=$1 AND ag.account_id=$2 AND s.member_hash=$3 AND cardinality(s.tools)>0
		ON CONFLICT (group_id) DO UPDATE SET account_id=excluded.account_id,
		member_hash=excluded.member_hash, revision=excluded.revision, updated_at=now()`,
		groupID, route.AccountID, route.MemberHash, route.Revision)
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

func (r *accountRepository) OwnedCodexToolResource(ctx context.Context, g service.CodexToolGrant, kind, id string) (*service.CodexToolResource, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT COALESCE(sound_task_id,''), sound_sha256 FROM codex_tool_resources
		WHERE member_hash=$1 AND kind=$2 AND resource_id=$3 AND user_id=$4 AND account_id=$5`,
		g.MemberHash, kind, id, g.UserID, g.AccountID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return nil, rows.Err()
	}
	resource := &service.CodexToolResource{Kind: kind, ID: id}
	if err := rows.Scan(&resource.SoundTaskID, &resource.SoundSHA256); err != nil {
		return nil, err
	}
	return resource, rows.Close()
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
		SELECT k.user_id, k.id, s.account_id, $7, 'started'
		FROM api_keys k JOIN account_groups ag ON ag.group_id=k.group_id
		JOIN codex_tool_account_settings s ON s.account_id=ag.account_id
		LEFT JOIN codex_tool_group_pins p ON p.group_id=k.group_id
		WHERE k.id=$1 AND k.user_id=$2 AND k.group_id=$3 AND k.deleted_at IS NULL AND k.status='active'
		  AND s.account_id=$4 AND s.member_hash=$5 AND s.revision=$6 AND cardinality(s.tools)>0
		  AND COALESCE(p.revision::text,'')=$8
		  AND (p.group_id IS NULL OR (p.account_id=s.account_id AND p.member_hash=s.member_hash))
		RETURNING id`, g.KeyID, g.UserID, g.GroupID, g.AccountID, g.MemberHash, g.Revision, name, g.PinRevision)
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
	var kind, rid, task string
	var digest []byte
	if resource != nil {
		kind, rid = resource.Kind, resource.ID
		task, digest = resource.SoundTaskID, resource.SoundSHA256
	}
	rows, err := r.sql.QueryContext(ctx, `WITH pending AS (
		SELECT id, user_id, account_id FROM codex_tool_calls
		WHERE id=$1 AND api_key_id=$2 AND user_id=$3 AND account_id=$4 AND status='started' FOR UPDATE
	), registered AS (
		INSERT INTO codex_tool_resources (member_hash, kind, resource_id, user_id, account_id, sound_task_id, sound_sha256)
		SELECT $5, $6, $7, user_id, account_id, NULLIF($9::text,''), $10::bytea
		FROM pending WHERE $6::text <> '' AND $8::text='ok'
		ON CONFLICT DO NOTHING RETURNING resource_id
	)
	UPDATE codex_tool_calls SET status=CASE
		WHEN $6<>'' AND NOT EXISTS (SELECT 1 FROM registered) THEN 'unverified'
		ELSE $8 END WHERE id IN (SELECT id FROM pending) RETURNING status`,
		id, g.KeyID, g.UserID, g.AccountID, g.MemberHash, kind, rid, status, task, digest)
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

func (r *accountRepository) RecentCodexToolCalls(ctx context.Context, accountID int64) ([]service.CodexToolCall, error) {
	rows, err := r.sql.QueryContext(ctx, `SELECT user_id, api_key_id, account_id, tool_name, status, created_at
		FROM codex_tool_calls WHERE account_id=$1 ORDER BY id DESC LIMIT 20`, accountID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []service.CodexToolCall{}
	for rows.Next() {
		var call service.CodexToolCall
		if err := rows.Scan(&call.UserID, &call.KeyID, &call.AccountID, &call.Tool, &call.Status, &call.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, call)
	}
	return out, rows.Err()
}
