-- A model key is NOT a connector grant. Pin approved keys to one live group
-- and one upstream account/member, including across OAuth re-authorizations.
CREATE TABLE IF NOT EXISTS codex_tool_grants (
    api_key_id BIGINT PRIMARY KEY REFERENCES api_keys(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL,
    group_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    member_hash TEXT NOT NULL,
    tools TEXT[] NOT NULL,
    revision UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Deliberately no user_id in the unique key: a second user cannot adopt
-- an existing resource by replaying a creation result, even via another key.
CREATE TABLE IF NOT EXISTS codex_tool_resources (
    member_hash TEXT NOT NULL,
    kind TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    user_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (member_hash, kind, resource_id)
);
CREATE INDEX IF NOT EXISTS codex_tool_resources_owner_idx
    ON codex_tool_resources (user_id, account_id, member_hash, created_at DESC);

-- Never store tool arguments, responses, media, upstream URLs or credentials.
CREATE TABLE IF NOT EXISTS codex_tool_calls (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    api_key_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    tool_name TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS codex_tool_calls_key_idx ON codex_tool_calls (api_key_id, id DESC);
