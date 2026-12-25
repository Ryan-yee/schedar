-- Schedar v0.1 initial schema (PostgreSQL 15+)
-- Matches docs/rfcs/0002-domain-and-schema.md.
-- Default namespace seeding is performed by Storage::ensure_default_namespace().

-- 1. Namespaces
CREATE TABLE namespaces (
    id              UUID PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Jobs
CREATE TABLE jobs (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,

    -- Scheduling rules
    schedule_kind           TEXT NOT NULL CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  TIMESTAMPTZ,
    next_fire_at            TIMESTAMPTZ,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INT NOT NULL DEFAULT 60000,
    max_misfire_catchup     INT NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    -- Execution & routing configuration
    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         JSONB NOT NULL DEFAULT '{}'::jsonb,
    default_params          JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs             TEXT[] NOT NULL DEFAULT '{}',
    dispatch_mode           TEXT NOT NULL DEFAULT 'normal'
                                CHECK (dispatch_mode IN ('normal', 'broadcast', 'shard', 'map_reduce')),
    shard_total             INT NOT NULL DEFAULT 1 CHECK (shard_total >= 1),
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT[] NOT NULL DEFAULT '{}',
    priority                INT NOT NULL DEFAULT 0,
    timeout_ms              BIGINT NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0),
    max_attempts            INT NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
    retry_backoff_ms        BIGINT NOT NULL DEFAULT 10000 CHECK (retry_backoff_ms >= 0),
    retry_backoff_factor    DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    BIGINT NOT NULL DEFAULT 300000,

    -- Trigger Prefetch claim lease
    claim_owner             TEXT,
    claim_until             TIMESTAMPTZ,
    last_fired_at           TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_jobs_due
    ON jobs (next_fire_at ASC)
    WHERE enabled = TRUE AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

-- 3. Workflows & immutable WorkflowVersions
CREATE TABLE workflows (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,
    active_version          INT NOT NULL DEFAULT 1,

    schedule_kind           TEXT NOT NULL DEFAULT 'none'
                                CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  TIMESTAMPTZ,
    next_fire_at            TIMESTAMPTZ,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INT NOT NULL DEFAULT 60000,
    max_misfire_catchup     INT NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    claim_owner             TEXT,
    claim_until             TIMESTAMPTZ,
    last_fired_at           TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_workflows_due
    ON workflows (next_fire_at ASC)
    WHERE enabled = TRUE AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

CREATE TABLE workflow_versions (
    id              UUID PRIMARY KEY,
    workflow_id     UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    version         INT NOT NULL,
    dag_json        JSONB NOT NULL,
    checksum        TEXT NOT NULL,
    created_by      TEXT NOT NULL DEFAULT 'system',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (workflow_id, version)
);

-- 4. Unified Executions
CREATE TABLE executions (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    target_kind             TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id               UUID NOT NULL,
    workflow_version        INT,
    parent_execution_id     UUID REFERENCES executions(id),
    trigger_kind            TEXT NOT NULL
                                CHECK (trigger_kind IN ('schedule', 'manual', 'backfill', 'api', 'rerun')),
    scheduled_time          TIMESTAMPTZ,
    status                  TEXT NOT NULL
                                CHECK (status IN ('pending', 'running', 'canceling', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    params_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
    context_json            JSONB NOT NULL DEFAULT '{}'::jsonb,
    timeout_ms              BIGINT,
    traceparent             TEXT,
    error_message           TEXT,
    cancel_requested_at     TIMESTAMPTZ,
    started_at              TIMESTAMPTZ,
    finished_at             TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (
        (target_kind = 'job' AND workflow_version IS NULL)
        OR (target_kind = 'workflow' AND workflow_version IS NOT NULL)
    ),
    CHECK (
        trigger_kind <> 'schedule' OR scheduled_time IS NOT NULL
    )
);

-- Idempotency invariant: at most one Execution per scheduled slot
CREATE UNIQUE INDEX ux_executions_schedule_slot
    ON executions (target_kind, target_id, scheduled_time)
    WHERE trigger_kind = 'schedule';

CREATE INDEX idx_executions_active_target
    ON executions (target_kind, target_id, created_at ASC)
    WHERE status IN ('pending', 'running', 'canceling');

CREATE INDEX idx_executions_namespace_created
    ON executions (namespace_id, created_at DESC);

-- 5. TaskInstances
CREATE TABLE task_instances (
    id                      UUID PRIMARY KEY,
    execution_id            UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    node_key                TEXT NOT NULL,
    parent_task_id          UUID REFERENCES task_instances(id) ON DELETE CASCADE,
    spawn_batch_id          TEXT,

    task_role               TEXT NOT NULL DEFAULT 'normal'
                                CHECK (task_role IN ('normal', 'broadcast', 'shard', 'map_root', 'map_subtask', 'reduce')),
    shard_index             INT NOT NULL DEFAULT 0,
    shard_total             INT NOT NULL DEFAULT 1,
    pinned_worker_id        UUID,

    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         JSONB NOT NULL DEFAULT '{}'::jsonb,
    params_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs             TEXT[] NOT NULL DEFAULT '{}',
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT[] NOT NULL DEFAULT '{}',
    priority                INT NOT NULL DEFAULT 0,
    timeout_ms              BIGINT NOT NULL DEFAULT 300000,

    status                  TEXT NOT NULL
                                CHECK (status IN ('blocked', 'ready', 'dispatched', 'running', 'retry_wait', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    attempt_count           INT NOT NULL DEFAULT 0,
    max_attempts            INT NOT NULL DEFAULT 1,
    retry_backoff_ms        BIGINT NOT NULL DEFAULT 10000,
    retry_backoff_factor    DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    BIGINT NOT NULL DEFAULT 300000,

    current_attempt_id      UUID,
    leased_worker_id        UUID,
    lease_expires_at        TIMESTAMPTZ,
    ready_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cancel_requested_at     TIMESTAMPTZ,
    output_json             JSONB,
    error_code              TEXT,
    error_message           TEXT,
    started_at              TIMESTAMPTZ,
    finished_at             TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Idempotency constraint (PG 15+ NULLS NOT DISTINCT)
CREATE UNIQUE INDEX ux_task_instances_identity
    ON task_instances (execution_id, node_key, shard_index, parent_task_id)
    NULLS NOT DISTINCT;

-- Hot-path index: local worker dispatch claim
CREATE INDEX idx_task_instances_dispatch
    ON task_instances (target_group, priority DESC, ready_at ASC)
    WHERE status = 'ready';

-- Hot-path index: lease expiry scan
CREATE INDEX idx_task_instances_lease
    ON task_instances (lease_expires_at ASC)
    WHERE status IN ('dispatched', 'running');

-- Hot-path index: retry_wait promotion
CREATE INDEX idx_task_instances_retry
    ON task_instances (ready_at ASC)
    WHERE status = 'retry_wait';

CREATE INDEX idx_task_instances_execution
    ON task_instances (execution_id);

-- 6. TaskAttempts
CREATE TABLE task_attempts (
    id                  UUID PRIMARY KEY,
    task_instance_id    UUID NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    execution_id        UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    attempt_no          INT NOT NULL CHECK (attempt_no >= 1),
    worker_id           UUID,
    scheduler_id        TEXT NOT NULL,
    status              TEXT NOT NULL
                            CHECK (status IN ('dispatched', 'running', 'succeeded', 'failed', 'timed_out', 'canceled', 'lost')),
    exit_code           INT,
    error_code          TEXT,
    error_message       TEXT,
    output_json         JSONB,
    metrics_json        JSONB,
    log_uri             TEXT,
    log_bytes           BIGINT NOT NULL DEFAULT 0,
    log_truncated       BOOLEAN NOT NULL DEFAULT FALSE,
    lease_expires_at    TIMESTAMPTZ,
    dispatched_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,

    UNIQUE (task_instance_id, attempt_no)
);

CREATE INDEX idx_task_attempts_active_worker
    ON task_attempts (worker_id)
    WHERE status IN ('dispatched', 'running');

-- 7. TaskLogChunks
CREATE TABLE task_log_chunks (
    attempt_id      UUID NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
    stream          TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    data            BYTEA NOT NULL,
    ts              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (attempt_id, seq)
);

-- 8. Workers
CREATE TABLE workers (
    id                  UUID PRIMARY KEY,
    worker_key          TEXT NOT NULL UNIQUE,
    worker_group        TEXT NOT NULL DEFAULT 'default',
    hostname            TEXT NOT NULL DEFAULT '',
    ip_addr             TEXT NOT NULL DEFAULT '',
    tags                TEXT[] NOT NULL DEFAULT '{}',
    executors           TEXT[] NOT NULL DEFAULT '{}',
    capabilities        TEXT[] NOT NULL DEFAULT '{}',
    version             TEXT NOT NULL DEFAULT '',
    max_slots           INT NOT NULL DEFAULT 1 CHECK (max_slots >= 1),
    used_slots          INT NOT NULL DEFAULT 0 CHECK (used_slots >= 0),
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    connected_scheduler TEXT,
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metrics_json        JSONB NOT NULL DEFAULT '{}'::jsonb,
    registered_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workers_group_status
    ON workers (worker_group, status);

-- 9. Scheduler nodes
CREATE TABLE scheduler_nodes (
    id                  TEXT PRIMARY KEY,
    advertise_addr      TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    version             TEXT NOT NULL DEFAULT '',
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 10. Secrets (v0.2 envelope encryption)
CREATE TABLE secrets (
    id                  UUID PRIMARY KEY,
    namespace_id        UUID NOT NULL REFERENCES namespaces(id),
    name                TEXT NOT NULL,
    description         TEXT NOT NULL DEFAULT '',
    ciphertext          BYTEA NOT NULL,
    encrypted_dek       BYTEA NOT NULL,
    nonce               BYTEA NOT NULL,
    key_version         INT NOT NULL DEFAULT 1,
    created_by          TEXT NOT NULL DEFAULT 'system',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

-- 11. Audit logs (v0.2)
CREATE TABLE audit_logs (
    id              UUID PRIMARY KEY,
    namespace_id    UUID REFERENCES namespaces(id),
    actor           TEXT NOT NULL,
    action          TEXT NOT NULL,
    resource_kind   TEXT NOT NULL,
    resource_id     TEXT NOT NULL,
    detail_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    ts              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_ts
    ON audit_logs (ts DESC);
