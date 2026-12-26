-- Only the gateway-generated resource_id is public. A locator alone is
-- never sufficient to release a Sound result. No media or signed links.
ALTER TABLE codex_tool_resources
    ADD COLUMN IF NOT EXISTS sound_task_id TEXT,
    ADD COLUMN IF NOT EXISTS sound_sha256 BYTEA;

-- Include legacy structured task receipts in the same collision domain.
CREATE UNIQUE INDEX IF NOT EXISTS codex_tool_resources_sound_task_idx
    ON codex_tool_resources (member_hash, COALESCE(sound_task_id, resource_id))
    WHERE kind = 'audio_task';
