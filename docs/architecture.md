# Architecture Overview

Schedar is a Rust distributed job scheduler designed around a single deployable binary that scales from an embedded SQLite instance to a separated control-plane and worker topology backed by PostgreSQL.

---

## System Topology

```mermaid
flowchart LR
    UI["Embedded Web UI / schedarctl / API clients"] -->|HTTP + SSE| API["schedar-api (Axum)"]
    API -->|SchedulerBridge trait| SCHED["schedar-scheduler"]
    API --> STORE["schedar-storage (SQLite / PostgreSQL)"]
    SCHED --> STORE
    SCHED <-->|"gRPC WorkerService/Connect"| WORKER["schedar-worker"]
    CORE["schedar-core (pure domain & state machine)"] -.-> API
    CORE -.-> SCHED
    CORE -.-> STORE
    CORE -.-> WORKER
    CORE -.-> CLI["schedar-cli"]
    PROTO["schedar-proto (protobuf types)"] -.-> SCHED
    PROTO -.-> WORKER
    CLI -->|HTTP + SSE| API
```

The `schedar` binary acts as the composition root:
- **`standalone`**: Starts storage, scheduler, gRPC server, HTTP/UI server, and an embedded local worker inside one process.
- **`server`**: Starts the control plane (storage, scheduler, gRPC server, HTTP/UI server) without an embedded worker.
- **`worker`**: Connects to a remote `server` gRPC endpoint and executes dispatched tasks.
- **`migrate`**: Applies embedded SQL migrations and ensures the `default` namespace exists.

---

## Workspace Layout

Schedar is organized as a layered Rust workspace with strict one-way dependencies across 8 crates:

| Crate | Responsibility |
| :--- | :--- |
| `schedar-core` | Pure domain models, enums, state machine rules, Cron/DST math, retry backoff, and shared constants (zero I/O) |
| `schedar-proto` | `worker.proto` code generation and conversions between protobuf messages and `schedar-core` types |
| `schedar-storage` | `Storage` trait and mirrored SQLite / PostgreSQL implementations with embedded SQL migrations |
| `schedar-scheduler` | Two-stage trigger engine, local-stream dispatcher, lease reaper, worker registry, `ControlHub`/`LogHub`, and gRPC server |
| `schedar-worker` | Bidirectional gRPC connection loop, slot reconciliation, redacted log buffer, and `shell`/`http`/`grpc`/`docker`/`k8s_job` executors |
| `schedar-api` | Axum REST/SSE API, OpenAPI generation, Prometheus metrics, `SchedulerBridge`, and `rust-embed` UI serving |
| `schedar-cli` | `schedarctl` CLI client (HTTP/SSE only) |
| `schedar` | Composition root wiring dependencies, listeners, CLI modes, and graceful shutdown |

Shared top-level directories:
- `proto/` — Single source of truth for the gRPC / Protobuf worker contract.
- `migrations/` — Independent SQL migration sets for `sqlite/` and `postgres/`.
- `ui/` — Vite + React + TypeScript frontend compiled into `ui/dist/` and embedded into the `schedar` binary.

---

## Core Design Invariants

1. **Three-layer execution model**: Every run progresses through `Execution -> TaskInstance -> TaskAttempt`. Retries create new attempts under the same task instance instead of mutating previous execution records.
2. **Attempt fencing**: Database transitions for dispatch, start, rejection rollback, completion, and lease reaping validate `current_attempt_id`. A stale or revoked worker cannot overwrite state owned by a newer attempt.
3. **Database-backed truth with push-first latency**: Durable state lives in SQLite or PostgreSQL, while in-memory hubs (`ControlHub`, `LogHub`) provide low-latency dispatch, cancellation, and live log streaming.
4. **Storage parity**: `schedar-storage` defines one `Storage` trait with mirrored `sqlite/` and `postgres/` implementations and independent migration trees embedded at compile time.
5. **Memory-only secrets**: Resolved secrets travel in dispatch payloads for in-memory executor use only and are redacted from worker logs before leaving the worker process.
6. **Zero-hop local dispatch**: Each scheduler node dispatches directly over the bidirectional gRPC stream held by connected workers without an external message broker.

---

## Core Subsystems

### Two-Stage Trigger Engine
A background trigger loop queries due jobs inside a short prefetch window (`prefetch_window = 5s`), acquires a short-term claim lease (`claim_ttl = 15s`), and schedules exact wakeups in an in-memory `DelayQueue`. Cron evaluation uses `chrono-tz` to respect timezone rules and DST transitions.

Misfire evaluation (`plan_schedule_fire` in `schedar-core`) handles slots exceeding `misfire_grace_ms`:
- `ignore`: Skip the overdue slot and advance `next_fire_at` past now.
- `fire_once`: Fire the single overdue slot and advance `next_fire_at` past now.
- `fire_all`: Catch up missed slots up to `max_misfire_catchup` (skipping any remainder beyond the cap).

Concurrency policies (`allow`, `forbid`, `replace`, `queue`) and slot-level idempotency constraints control overlapping executions:
- `allow`: Always start a new execution.
- `forbid`: Skip the slot while an active execution exists.
- `replace`: Cancel active executions (`CancelReason::ConcurrencyReplaced`) and fire the latest slot.
- `queue`: Enqueue new executions with `blocked` tasks and promote the oldest queued execution FIFO as soon as the active execution reaches a terminal state (serialized per job via transaction-level advisory lock on PostgreSQL).

### Dispatch Expansion & Local-Stream Dispatcher
On fire or manual trigger, jobs expand into `task_instances` based on `dispatch_mode`:
- `normal`: 1 `task_role = 'normal'` instance.
- `shard`: `shard_total` independent `task_role = 'shard'` instances (`shard_index = 0..shard_total`) claimed freely by eligible workers.
- `broadcast`: 1 `task_role = 'broadcast'` instance pinned (`pinned_worker_id`) to each fresh, online matching worker (or an immediate `Failed` execution with `NO_ELIGIBLE_WORKERS` if none match).
- `map_reduce`: 1 initial `map_root` task that spawns dynamic `map_subtask` instances over gRPC `SpawnSubtasks` (via `::schedar:spawn::` stdout markers or structured output JSON); once `map_root` and all `map_subtask` instances succeed, the storage layer automatically inserts a single `reduce` task populated with `subtask_results`.

When a task instance is ready, the dispatcher matches connected workers by:
- Exact `worker_group`
- `executor_type` supported by the worker
- Optional `pinned_worker_id`
- `target_tags` subset of the worker's advertised tags

If a worker accepts via `DispatchAck`, the task moves to `dispatched` and starts executing. If the worker rejects (for example, `NO_AVAILABLE_SLOTS` or `DRAINING`) or fails to acknowledge within `dispatch_ack_timeout`, the attempt is rolled back cleanly so another worker can pick it up.

### Lease Reaper, Retry Promotion & Cross-Node Coordination
Workers report active attempts in periodic heartbeats (`heartbeat_interval = 10s`). A background reaper monitors `dispatched` and `running` attempts whose lease expires (`lease_ttl = 30s`), revokes stale attempts, promotes eligible tasks for retry using exponential backoff, and marks workers whose heartbeat exceeds `2 * lease_ttl` as `offline` (resetting `used_slots` to `0`).

On PostgreSQL deployments, the scheduler subscribes to `LISTEN/NOTIFY` channels (`schedar_task_ready` and `schedar_cancel_task`) via `Storage::subscribe_events` with automatic reconnect backoff so multi-node control planes wake dispatchers and forward `CancelTask` frames (`user_canceled` / `concurrency_replaced`) across nodes without waiting for poll intervals. Backends without push events fall back seamlessly to polling.

### Log Streaming Pipeline
Workers buffer `stdout`, `stderr`, and `system` output, apply `aho-corasick` raw and Base64 redaction (`***REDACTED***`), batch chunks up to size/flush thresholds, drop excess chunks under backpressure, and enforce per-attempt byte caps. Tail logs are flushed before `TaskCompleted` is sent. On the control plane, SSE endpoints backfill persisted history and stream live chunks from `LogHub` with sequence deduplication.

### Execution Event Alerts
Failures, timeouts, and exhausted retries write transactional outbox entries into `alert_deliveries` matching enabled `alert_channels` in the same namespace. A background alert dispatcher delivers signed notifications with exponential backoff retry across `webhook` (HMAC-SHA256), `feishu` (interactive card), `slack` (Block Kit), and `dingtalk` (Markdown) templates.

### Observability & Cold Log Archiving
Executions carry W3C `traceparent` headers across API triggers, scheduled fires, worker execution environments, and outbound HTTP/gRPC calls. When `--otlp-endpoint` is configured, closed tracing spans are exported asynchronously as OTLP/HTTP JSON (`/v1/traces`). When `--log-archive-uri` (`file://` or `s3://` with AWS SigV4) is configured, completed attempts are archived to NDJSON objects, pruned from `task_log_chunks`, and served transparently through the log API and SSE endpoints.

### Graceful Shutdown
On termination signals (`SIGINT` / `SIGTERM`), the scheduler sends `GoAway` frames to connected workers so they reconnect cleanly with jitter, stops claiming new work, and drains active HTTP/gRPC tasks. Workers stop accepting new tasks, wait for in-flight tasks within the configured grace period, and cancel remaining processes using two-stage `SIGTERM -> SIGKILL`.

---

## Roadmap

- **`v0.1`**: Single-binary `standalone` and split `server`/`worker` modes, SQLite and PostgreSQL storage, cron/once/manual scheduling, `shell` and `http` executors, REST/SSE API, `schedarctl`, and embedded React UI.
- **`v0.2`**: Broadcast, static shard, and dynamic MapReduce (`SpawnSubtasks` + automatic `reduce` fan-in) dispatch; full misfire (`ignore` / `fire_once` / `fire_all`) and concurrency (`allow` / `forbid` / `replace` / `queue`) policies; PostgreSQL `LISTEN/NOTIFY` cross-node coordination and stale worker offline sweeping; AES-256-GCM secrets, RBAC API keys, audit logs, and gRPC TLS/mTLS; execution event alerts (Webhook/Feishu/Slack/DingTalk outbox); `grpc`, `docker`, and `k8s_job` executors; W3C `traceparent`, OTLP/HTTP trace export, and S3/local cold log archiving.
- **`v0.3` (Planned)**: DAG workflows, distributed scheduler HA enhancements, cross-node dispatch routing, and richer observability/audit tooling.
