-- Schedar v0.2 security, secrets, API keys, and audit logs (PostgreSQL)
-- Replaces unused v0.1 placeholder `secrets` and `audit_logs` tables and adds `api_keys`.

DROP TABLE IF EXISTS secrets;
DROP TABLE IF EXISTS audit_logs;

-- 1. Envelope-encrypted Secrets (per namespace)
CREATE TABLE secrets (
    id              UUID PRIMARY KEY,
    namespace_id    UUID NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    key_version     INT NOT NULL DEFAULT 1,
    encrypted_dek   BYTEA NOT NULL,
    dek_nonce       BYTEA NOT NULL,
    ciphertext      BYTEA NOT NULL,
    data_nonce      BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_secrets_namespace
    ON secrets (namespace_id, name ASC);

-- 2. Control-plane API Keys (SHA-256 hashed tokens only)
CREATE TABLE api_keys (
    id              UUID PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    key_prefix      TEXT NOT NULL,
    key_hash        TEXT NOT NULL UNIQUE,
    role            TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'admin')),
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    created_by      TEXT NOT NULL DEFAULT 'system',
    last_used_at    TIMESTAMPTZ,
    expires_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_api_keys_hash
    ON api_keys (key_hash)
    WHERE enabled = TRUE;

-- 3. Governance Audit Logs
CREATE TABLE audit_logs (
    id              UUID PRIMARY KEY,
    namespace_id    UUID REFERENCES namespaces(id) ON DELETE SET NULL,
    actor           TEXT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'admin')),
    action          TEXT NOT NULL,
    resource_type   TEXT NOT NULL,
    resource_id     TEXT,
    detail_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_created
    ON audit_logs (created_at DESC);

CREATE INDEX idx_audit_logs_namespace_created
    ON audit_logs (namespace_id, created_at DESC);
