-- Schedar v0.2 execution event alerts and log archive indexing (PostgreSQL)

CREATE TABLE alert_channels (
    id              UUID PRIMARY KEY,
    namespace_id    UUID NOT NULL REFERENCES namespaces(id),
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('webhook', 'feishu', 'slack', 'dingtalk')),
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    events          TEXT[] NOT NULL DEFAULT '{}',
    config_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    max_retries     INT NOT NULL DEFAULT 3 CHECK (max_retries >= 1),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_alert_channels_ns
    ON alert_channels (namespace_id);

CREATE TABLE alert_deliveries (
    id                  UUID PRIMARY KEY,
    channel_id          UUID NOT NULL REFERENCES alert_channels(id) ON DELETE CASCADE,
    namespace_id        UUID NOT NULL REFERENCES namespaces(id),
    event_kind          TEXT NOT NULL CHECK (event_kind IN ('execution_failed', 'execution_timed_out', 'retry_exhausted')),
    execution_id        UUID NOT NULL,
    task_instance_id    UUID,
    payload_json        JSONB NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('pending', 'delivering', 'succeeded', 'failed')),
    attempt_count       INT NOT NULL DEFAULT 0,
    max_attempts        INT NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_http_status    INT,
    last_error          TEXT,
    delivered_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_alert_deliveries_due
    ON alert_deliveries (next_attempt_at ASC)
    WHERE status = 'pending';

CREATE INDEX idx_alert_deliveries_ns_created
    ON alert_deliveries (namespace_id, created_at DESC);

CREATE INDEX idx_task_attempts_archivable
    ON task_attempts (finished_at ASC)
    WHERE log_uri IS NULL AND log_bytes > 0;
