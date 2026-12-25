-- Schedar v0.2 execution event alerts and log archive indexing (SQLite)

CREATE TABLE alert_channels (
    id              TEXT PRIMARY KEY,
    namespace_id    TEXT NOT NULL REFERENCES namespaces(id),
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('webhook', 'feishu', 'slack', 'dingtalk')),
    enabled         INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    events          TEXT NOT NULL DEFAULT '[]',
    config_json     TEXT NOT NULL DEFAULT '{}',
    max_retries     INTEGER NOT NULL DEFAULT 3 CHECK (max_retries >= 1),
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_alert_channels_ns
    ON alert_channels (namespace_id);

CREATE TABLE alert_deliveries (
    id                  TEXT PRIMARY KEY,
    channel_id          TEXT NOT NULL REFERENCES alert_channels(id) ON DELETE CASCADE,
    namespace_id        TEXT NOT NULL REFERENCES namespaces(id),
    event_kind          TEXT NOT NULL CHECK (event_kind IN ('execution_failed', 'execution_timed_out', 'retry_exhausted')),
    execution_id        TEXT NOT NULL,
    task_instance_id    TEXT,
    payload_json        TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('pending', 'delivering', 'succeeded', 'failed')),
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    max_attempts        INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    next_attempt_at     INTEGER NOT NULL,
    last_http_status    INTEGER,
    last_error          TEXT,
    delivered_at        INTEGER,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL
);

CREATE INDEX idx_alert_deliveries_due
    ON alert_deliveries (next_attempt_at ASC)
    WHERE status = 'pending';

CREATE INDEX idx_alert_deliveries_ns_created
    ON alert_deliveries (namespace_id, created_at DESC);

CREATE INDEX idx_task_attempts_archivable
    ON task_attempts (finished_at ASC)
    WHERE log_uri IS NULL AND log_bytes > 0;
