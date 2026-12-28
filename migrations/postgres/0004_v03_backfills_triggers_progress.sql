-- Schedar v0.3-S2: backfills, task progress/reuse metadata, webhook triggers, and cross-workflow triggers.

-- 1. Backfills
CREATE TABLE backfills (
    id                  UUID PRIMARY KEY,
    namespace_id        UUID NOT NULL REFERENCES namespaces(id),
    target_kind         TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id           UUID NOT NULL,
    start_time          TIMESTAMPTZ NOT NULL,
    end_time            TIMESTAMPTZ NOT NULL,
    order_dir           TEXT NOT NULL DEFAULT 'asc' CHECK (order_dir IN ('asc', 'desc')),
    max_active_runs     INT NOT NULL DEFAULT 1 CHECK (max_active_runs BETWEEN 1 AND 32),
    reprocess_existing  BOOLEAN NOT NULL DEFAULT FALSE,
    params_override     JSONB NOT NULL DEFAULT '{}'::jsonb,
    status              TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'canceled', 'failed')),
    total_slots         INT NOT NULL DEFAULT 0,
    next_slot_index     INT NOT NULL DEFAULT 0,
    slots_json          JSONB NOT NULL DEFAULT '[]'::jsonb,
    completed_slots     INT NOT NULL DEFAULT 0,
    failed_slots        INT NOT NULL DEFAULT 0,
    skipped_slots       INT NOT NULL DEFAULT 0,
    created_by          TEXT NOT NULL DEFAULT 'anonymous',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ
);

CREATE INDEX idx_backfills_active
    ON backfills (created_at ASC)
    WHERE status IN ('pending', 'running');

-- 2. Executions: link executions spawned by a backfill
ALTER TABLE executions
    ADD COLUMN backfill_id UUID REFERENCES backfills(id) ON DELETE SET NULL;

CREATE INDEX idx_executions_backfill
    ON executions (backfill_id)
    WHERE backfill_id IS NOT NULL;

-- 3. TaskInstances: progress tracking and rerun output reuse lineage
ALTER TABLE task_instances
    ADD COLUMN progress_percent INT NOT NULL DEFAULT 0 CHECK (progress_percent BETWEEN 0 AND 100),
    ADD COLUMN progress_message TEXT NOT NULL DEFAULT '',
    ADD COLUMN reused_from_attempt_id UUID;

-- 4. Inbound webhook triggers (token stored as SHA-256 hex digest)
CREATE TABLE webhook_triggers (
    id              UUID PRIMARY KEY,
    namespace_id    UUID NOT NULL REFERENCES namespaces(id),
    name            TEXT NOT NULL,
    target_kind     TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id       UUID NOT NULL,
    token_prefix    TEXT NOT NULL,
    token_hash      TEXT NOT NULL UNIQUE,
    signing_secret  TEXT,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

-- 5. Cross-workflow terminal event triggers
CREATE TABLE workflow_triggers (
    id                  UUID PRIMARY KEY,
    namespace_id        UUID NOT NULL REFERENCES namespaces(id),
    name                TEXT NOT NULL,
    source_kind         TEXT NOT NULL CHECK (source_kind IN ('job', 'workflow')),
    source_id           UUID NOT NULL,
    on_status           TEXT NOT NULL CHECK (on_status IN ('succeeded', 'failed', 'any')),
    target_workflow_id  UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    enabled             BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_workflow_triggers_source
    ON workflow_triggers (source_kind, source_id)
    WHERE enabled = TRUE;
