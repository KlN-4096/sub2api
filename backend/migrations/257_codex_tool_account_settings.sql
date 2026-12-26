-- Key grants are deliberately not copied: an old grant was not consent to
-- provide tools to all users of the account. An empty selection means "off".
CREATE TABLE IF NOT EXISTS codex_tool_account_settings (
    account_id BIGINT PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    member_hash TEXT NOT NULL,
    tools TEXT[] NOT NULL,
    revision UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS codex_tool_calls_account_idx ON codex_tool_calls (account_id, id DESC);

-- No row means follow the current turn. Keep the pin even if an account
-- disappears: deleting an account must not silently authorize another one.
CREATE TABLE IF NOT EXISTS codex_tool_group_pins (
    group_id BIGINT PRIMARY KEY REFERENCES groups(id) ON DELETE CASCADE,
    account_id BIGINT NOT NULL,
    member_hash TEXT NOT NULL,
    revision UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
