-- API tokens for remote callers. Only a SHA-256 of the secret is stored; the token is shown
-- once, when it is created.
CREATE TABLE tokens (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    tenant         TEXT NOT NULL,
    platform_admin INTEGER NOT NULL DEFAULT 0,
    secret_sha256  TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    expires_at     TEXT,
    revoked_at     TEXT
) STRICT;
CREATE INDEX tokens_tenant ON tokens (tenant);
