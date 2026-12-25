-- Schedar v0.1 initial schema (SQLite)
-- Matches docs/rfcs/0002-domain-and-schema.md.
-- Type mappings:
--   UUID        -> TEXT (36-char lowercase hyphenated UUIDv7)
--   TIMESTAMPTZ -> INTEGER (UTC Unix epoch milliseconds)
--   JSONB       -> TEXT (compact JSON string)
--   TEXT[]      -> TEXT (JSON string array)
--   BYTEA       -> BLOB
--   BOOLEAN     -> INTEGER (0 / 1)
-- Default namespace seeding is performed by Storage::ensure_default_namespace().
-- Connection PRAGMAs (WAL, synchronous=NORMAL, foreign_keys=ON, busy_timeout=5000)
-- are applied per connection by SqliteStore outside migration transactions.

-- 1. Namespaces
CREATE TABLE namespaces (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

-- 2. Jobs
CREATE TABLE jobs (
    id                      TEXT PRIMARY KEY,
    namespace_id            TEXT NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),

    -- Scheduling rules
    schedule_kind           TEXT NOT NULL CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  INTEGER,
    next_fire_at            INTEGER,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INTEGER NOT NULL DEFAULT 60000,
    max_misfire_catchup     INTEGER NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    -- Execution & routing configuration
    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         TEXT NOT NULL DEFAULT '{}',
    default_params          TEXT NOT NULL DEFAULT '{}',
    secret_refs             TEXT NOT NULL DEFAULT '[]',
    dispatch_mode           TEXT NOT NULL DEFAULT 'normal'
                                CHECK (dispatch_mode IN ('normal', 'broadcast', 'shard', 'map_reduce')),
    shard_total             INTEGER NOT NULL DEFAULT 1 CHECK (shard_total >= 1),
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT NOT NULL DEFAULT '[]',
    priority                INTEGER NOT NULL DEFAULT 0,
    timeout_ms              INTEGER NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0),
    max_attempts            INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
    retry_backoff_ms        INTEGER NOT NULL DEFAULT 10000 CHECK (retry_backoff_ms >= 0),
    retry_backoff_factor    REAL NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    INTEGER NOT NULL DEFAULT 300000,

    -- Trigger Prefetch claim lease
    claim_owner             TEXT,
    claim_until             INTEGER,
    last_fired_at           INTEGER,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_jobs_due
    ON jobs (next_fire_at ASC)
    WHERE enabled = 1 AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

-- 3. Workflows & immutable WorkflowVersions
CREATE TABLE workflows (
    id                      TEXT PRIMARY KEY,
    namespace_id            TEXT NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    active_version          INTEGER NOT NULL DEFAULT 1,

    schedule_kind           TEXT NOT NULL DEFAULT 'none'
                                CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  INTEGER,
    next_fire_at            INTEGER,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INTEGER NOT NULL DEFAULT 60000,
    max_misfire_catchup     INTEGER NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    claim_owner             TEXT,
    claim_until             INTEGER,
    last_fired_at           INTEGER,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_workflows_due
    ON workflows (next_fire_at ASC)
    WHERE enabled = 1 AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

CREATE TABLE workflow_versions (
    id              TEXT PRIMARY KEY,
    workflow_id     TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    version         INTEGER NOT NULL,
    dag_json        TEXT NOT NULL,
    checksum        TEXT NOT NULL,
    created_by      TEXT NOT NULL DEFAULT 'system',
    created_at      INTEGER NOT NULL,

    UNIQUE (workflow_id, version)
);

-- 4. Unified Executions
CREATE TABLE executions (
    id                      TEXT PRIMARY KEY,
    namespace_id            TEXT NOT NULL REFERENCES namespaces(id),
    target_kind             TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id               TEXT NOT NULL,
    workflow_version        INTEGER,
    parent_execution_id     TEXT REFERENCES executions(id),
    trigger_kind            TEXT NOT NULL
                                CHECK (trigger_kind IN ('schedule', 'manual', 'backfill', 'api', 'rerun')),
    scheduled_time          INTEGER,
    status                  TEXT NOT NULL
                                CHECK (status IN ('pending', 'running', 'canceling', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    params_json             TEXT NOT NULL DEFAULT '{}',
    context_json            TEXT NOT NULL DEFAULT '{}',
    timeout_ms              INTEGER,
    traceparent             TEXT,
    error_message           TEXT,
    cancel_requested_at     INTEGER,
    started_at              INTEGER,
    finished_at             INTEGER,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,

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
    id                      TEXT PRIMARY KEY,
    execution_id            TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    namespace_id            TEXT NOT NULL REFERENCES namespaces(id),
    node_key                TEXT NOT NULL,
    parent_task_id          TEXT NOT NULL DEFAULT '',
    spawn_batch_id          TEXT,

    task_role               TEXT NOT NULL DEFAULT 'normal'
                                CHECK (task_role IN ('normal', 'broadcast', 'shard', 'map_root', 'map_subtask', 'reduce')),
    shard_index             INTEGER NOT NULL DEFAULT 0,
    shard_total             INTEGER NOT NULL DEFAULT 1,
    pinned_worker_id        TEXT,

    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         TEXT NOT NULL DEFAULT '{}',
    params_json             TEXT NOT NULL DEFAULT '{}',
    secret_refs             TEXT NOT NULL DEFAULT '[]',
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT NOT NULL DEFAULT '[]',
    priority                INTEGER NOT NULL DEFAULT 0,
    timeout_ms              INTEGER NOT NULL DEFAULT 300000,

    status                  TEXT NOT NULL
                                CHECK (status IN ('blocked', 'ready', 'dispatched', 'running', 'retry_wait', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    attempt_count           INTEGER NOT NULL DEFAULT 0,
    max_attempts            INTEGER NOT NULL DEFAULT 1,
    retry_backoff_ms        INTEGER NOT NULL DEFAULT 10000,
    retry_backoff_factor    REAL NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    INTEGER NOT NULL DEFAULT 300000,

    current_attempt_id      TEXT,
    leased_worker_id        TEXT,
    lease_expires_at        INTEGER,
    ready_at                INTEGER NOT NULL,
    cancel_requested_at     INTEGER,
    output_json             TEXT,
    error_code              TEXT,
    error_message           TEXT,
    started_at              INTEGER,
    finished_at             INTEGER,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,

    UNIQUE (execution_id, node_key, shard_index, parent_task_id)
);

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
    id                  TEXT PRIMARY KEY,
    task_instance_id    TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    execution_id        TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    attempt_no          INTEGER NOT NULL CHECK (attempt_no >= 1),
    worker_id           TEXT,
    scheduler_id        TEXT NOT NULL,
    status              TEXT NOT NULL
                            CHECK (status IN ('dispatched', 'running', 'succeeded', 'failed', 'timed_out', 'canceled', 'lost')),
    exit_code           INTEGER,
    error_code          TEXT,
    error_message       TEXT,
    output_json         TEXT,
    metrics_json        TEXT,
    log_uri             TEXT,
    log_bytes           INTEGER NOT NULL DEFAULT 0,
    log_truncated       INTEGER NOT NULL DEFAULT 0 CHECK (log_truncated IN (0, 1)),
    lease_expires_at    INTEGER,
    dispatched_at       INTEGER NOT NULL,
    started_at          INTEGER,
    finished_at         INTEGER,

    UNIQUE (task_instance_id, attempt_no)
);

CREATE INDEX idx_task_attempts_active_worker
    ON task_attempts (worker_id)
    WHERE status IN ('dispatched', 'running');

-- 7. TaskLogChunks
CREATE TABLE task_log_chunks (
    attempt_id      TEXT NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE,
    seq             INTEGER NOT NULL,
    stream          TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    data            BLOB NOT NULL,
    ts              INTEGER NOT NULL,

    PRIMARY KEY (attempt_id, seq)
);

-- 8. Workers
CREATE TABLE workers (
    id                  TEXT PRIMARY KEY,
    worker_key          TEXT NOT NULL UNIQUE,
    worker_group        TEXT NOT NULL DEFAULT 'default',
    hostname            TEXT NOT NULL DEFAULT '',
    ip_addr             TEXT NOT NULL DEFAULT '',
    tags                TEXT NOT NULL DEFAULT '[]',
    executors           TEXT NOT NULL DEFAULT '[]',
    capabilities        TEXT NOT NULL DEFAULT '[]',
    version             TEXT NOT NULL DEFAULT '',
    max_slots           INTEGER NOT NULL DEFAULT 1 CHECK (max_slots >= 1),
    used_slots          INTEGER NOT NULL DEFAULT 0 CHECK (used_slots >= 0),
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    connected_scheduler TEXT,
    last_heartbeat_at   INTEGER NOT NULL,
    metrics_json        TEXT NOT NULL DEFAULT '{}',
    registered_at       INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL
);

CREATE INDEX idx_workers_group_status
    ON workers (worker_group, status);

-- 9. Scheduler nodes
CREATE TABLE scheduler_nodes (
    id                  TEXT PRIMARY KEY,
    advertise_addr      TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    version             TEXT NOT NULL DEFAULT '',
    started_at          INTEGER NOT NULL,
    last_heartbeat_at   INTEGER NOT NULL
);

-- 10. Secrets (v0.2 envelope encryption)
CREATE TABLE secrets (
    id                  TEXT PRIMARY KEY,
    namespace_id        TEXT NOT NULL REFERENCES namespaces(id),
    name                TEXT NOT NULL,
    description         TEXT NOT NULL DEFAULT '',
    ciphertext          BLOB NOT NULL,
    encrypted_dek       BLOB NOT NULL,
    nonce               BLOB NOT NULL,
    key_version         INTEGER NOT NULL DEFAULT 1,
    created_by          TEXT NOT NULL DEFAULT 'system',
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL,

    UNIQUE (namespace_id, name)
);

-- 11. Audit logs (v0.2)
CREATE TABLE audit_logs (
    id              TEXT PRIMARY KEY,
    namespace_id    TEXT REFERENCES namespaces(id),
    actor           TEXT NOT NULL,
    action          TEXT NOT NULL,
    resource_kind   TEXT NOT NULL,
    resource_id     TEXT NOT NULL,
    detail_json     TEXT NOT NULL DEFAULT '{}',
    ts              INTEGER NOT NULL
);

CREATE INDEX idx_audit_logs_ts
    ON audit_logs (ts DESC);
