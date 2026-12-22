-- The client and upstream transports can differ even when both paths are /v1/responses.
-- Older rows do not carry enough information to reconstruct the upstream transport.
SET LOCAL lock_timeout = '5s';

ALTER TABLE usage_logs
    ADD COLUMN IF NOT EXISTS upstream_request_type SMALLINT;

COMMENT ON COLUMN usage_logs.upstream_request_type IS
    'Actual upstream transport: 1 sync, 2 stream, 3 ws_v2, 5 live. NULL for historical or unobserved requests.';
