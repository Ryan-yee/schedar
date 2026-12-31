# Changelog

All notable changes to **Schedar** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-31

### Added
- **Stateless HA & observability**:
  - Added sticky-less cross-node SSE log streaming via PostgreSQL `LISTEN/NOTIFY` with DB tail fallback so any control-plane replica can stream live attempt logs.
  - Added Prometheus metrics `schedar_dispatch_latency_seconds`, `schedar_executions_total`, and `schedar_task_attempts_total`, log keyword search (DB + cold archive with ANSI stripping), and retention policy visibility in the Web UI.
- **Multi-tenant security & governance**:
  - Added namespace-scoped RBAC (`migrations/*/0005_v04_multitenant_rbac.sql`) isolating `viewer`, `operator`, and `admin` principals across namespaces.
  - Added enterprise OIDC / SSO authentication (`crates/schedar-api/src/oidc.rs`, Web UI SSO sign-in, and `schedarctl login` / `logout` / `whoami`) with claim-to-role and namespace mapping.
  - Added multi-version `MasterKeyRing` envelope encryption and online secret re-encryption via `rotate-key` (`--dry-run` and audit logging).
- **GitOps & runtime configuration**:
  - Added declarative YAML/TOML/JSON resource manifests (`examples/gitops/`) and `schedarctl apply -f`, `diff`, and `export` workflows.
  - Added unified YAML/TOML runtime configuration file support (`--config` / `-c` / `SCHEDAR_CONFIG`) with `${VAR}` / `${VAR:-default}` interpolation and `CLI > env > config > default` precedence across all roles.
- **Cloud-native delivery & benchmarking**:
  - Split `schedar` into three role-trimmed binaries and multi-target Docker images (`schedar`, `schedar-server`, `schedar-worker`) with Cargo feature isolation (`server` / `worker`).
  - Added deployment manifests under `deploy/` (Helm Chart, PostgreSQL & SQLite Docker Compose stacks, and hardened `systemd` units).
  - Added reproducible benchmark suite `benches/` (`schedar-bench`) covering Cron/DST math, storage throughput, DAG expansion, and end-to-end gRPC dispatch latency.

### Changed
- Decomposed the monolithic `Storage` trait into domain-focused sub-traits (`NamespaceStore`, `JobStore`, `WorkflowStore`, `ExecutionStore`, `WorkerStore`, `SecretStore`, `AlertStore`, `BackfillStore`).
- Modularized `crates/schedar-core/src/dag`, SQLite/PostgreSQL workflow storage modules, and `DagEditor` / `JobModal` UI components.

## [0.3.1] - 2026-12-28

### Added
- **DAG workflow engine & declarative `dynamic_map` (v0.3)**:
  - Added pure DAG validation, Kahn level layout, UI-invariant SHA-256 `checksum`, edge condition/expression evaluator, and `{{ ... }}` template renderer in `schedar-core/src/dag.rs`.
  - Mirrored SQLite and PostgreSQL workflow storage (`workflows`, immutable `workflow_versions`), concurrent fan-in, `skipped` cascade propagation, `queue` FIFO promotion, and declarative `dynamic_map` (ForEach) sliding concurrency windows.
  - Added workflow REST API (`/api/v1/workflows/*`), scheduler trigger engine support, and `schedarctl workflows`.
- **Rerun, backfill, progress, triggers, drain & GC (v0.3)**:
  - Added execution rerun (`POST /api/v1/executions/:id/rerun`, `from_failed` / `from_nodes`) reusing succeeded upstream outputs via `reused_from_attempt_id`.
  - Added batch `backfills` (`migrations/*/0004_v03_backfills_triggers_progress.sql`) with DST-aware slot expansion, sliding `max_active_runs`, and cancellation.
  - Persisted `TaskProgress` updates on `task_instances` (`progress_percent`, `progress_message`) with fencing checks.
  - Added HMAC-SHA256 inbound webhook triggers (`/api/v1/triggers/webhooks`, public invoke endpoint `POST /api/v1/triggers/webhook/:token`) and cross-workflow terminal event triggers (`/api/v1/triggers/workflows`).
  - Added online worker drain/resume API (`POST /api/v1/workers/:id/{drain,resume}`) and `--retention-days` history GC loop.
- **Embedded Web UI v0.3**:
  - Added `WorkflowsView` (with `Triggers` sub-tab and version diff modal), zero-dependency interactive React+SVG `DagEditor` (`Canvas` / `JSON` toggle, drag/pan/zoom/port-connect, `dynamic_map` configuration card), and `BackfillsView` tucked under `Executions`.
  - Upgraded `ExecutionDrawer` with live read-only SVG DAG topology, active-execution polling, task progress bars, inline error display, and `Rerun Failed` / `Rerun From Node` actions.
  - Added `sdk` executor support and 3-step `map_reduce` wizard in `JobModal` with flat `reduce_config` matching the backend schema.
  - Added `Drain` / `Resume` controls in `WorkersView`.
- **Multi-language SDKs & cross-language conformance suite (v0.3)**:
  - Added `handler:<name>` (and wildcard `handler:*`) capability routing for `executor_type: "sdk"` in both SQLite and PostgreSQL dispatchers.
  - Added `ProgressReporter`, `SdkTaskDispatcher`, and `extra_capabilities` hooks to `schedar-worker`, and fixed graceful drain stream half-close (`RST_STREAM` dropping final `TaskCompleted`).
  - Added 6 official SDKs sharing the same bidirectional gRPC protocol: **Rust** (`crates/schedar-sdk`), **Go** (`sdks/go`), **Python** (`sdks/python`), **Java 17+** (`sdks/java`), **C++17+** (`sdks/cpp`), and **C# / .NET 8+** (`sdks/csharp`).
  - Added unified 6-test conformance suite (`tests/sdk-conformance/`, `crates/schedar/tests/sdk_conformance.rs`), GitHub Actions SDK matrix jobs, and English SDK documentation (`docs/sdks.md`).
  - Configured `schedar.dev` SDK publishing metadata (`dev.schedar:schedar-sdk`, self-contained `schedar-proto` packaging for crates.io, PyPI/NuGet/CMake metadata) and the Cloudflare Worker vanity import endpoint (`schedar.dev/sdk/go`).

### Fixed
- Fixed SSE log stream race in `schedar-api` where already-terminal attempts waited forever instead of flushing logs and emitting `event: done`.
- Fixed `ExecutionDrawer` leaving stale `Loading logs...` state when switching to a task instance with zero attempts.
- Fixed default `Dynamic MapReduce` starter template to emit `::schedar:output::` JSON prefixes for shell tasks.

## [0.2.0]

### Added
- **Broadcast & static shard dispatch**:
  - `dispatch_mode = "shard"` expands jobs into `shard_total` independent `task_instances` with `SCHEDAR_SHARD_INDEX` / `SCHEDAR_SHARD_TOTAL` (and default `X-Schedar-Shard-Index` / `X-Schedar-Shard-Total` HTTP headers).
  - `dispatch_mode = "broadcast"` fans out pinned `task_instances` to every fresh, online matching worker in the target group/tags (failing immediately with `NO_ELIGIBLE_WORKERS` when none match).
- **Full misfire & concurrency policies**:
  - `plan_schedule_fire` in `schedar-core` implements `ignore`, `fire_once`, and capped `fire_all` misfire catch-up with `misfire_grace_ms` and `max_misfire_catchup`.
  - Concurrency policies now enforce `allow`, `forbid`, `replace` (cancels active executions with `CancelReason::ConcurrencyReplaced` and fires the latest slot), and `queue` (FIFO promotion of blocked executions on terminal transition, serialized via advisory locks on PostgreSQL).
- **Production HA & cross-node coordination**:
  - Backend-agnostic `Storage::subscribe_events` / `StorageEvent` abstraction backed by PostgreSQL `LISTEN/NOTIFY` (`schedar_task_ready`, `schedar_cancel_task`) with reconnect backoff and clean shutdown.
  - `run_event_listener_loop` in `schedar-scheduler` waking local dispatchers and forwarding cross-node `CancelTask` frames (`user_canceled`, `concurrency_replaced`).
  - Stale worker offline sweeper (`Storage::mark_stale_workers_offline`) wired into the reaper loop to transition silent `online`/`draining` workers to `offline` and clear `used_slots`.
  - PostgreSQL storage integration test suite (`crates/schedar-storage/tests/postgres_store.rs`) enabled in GitHub Actions CI.
- **Security, secrets & governance**:
  - AES-256-GCM envelope-encrypted `secrets` table (`migrations/*/0002_security_and_governance.sql`), `MasterKey` parser/zeroizer in `schedar-core`, Secret CRUD API/UI/`schedarctl secrets`, and dispatcher decryption into `DispatchTask.resolved_secrets` with worker log redaction.
  - Optional control-plane authentication (`--admin-token` / `--auth-enabled`), SHA-256-hashed `sk_schedar_...` API keys, and `viewer`/`operator`/`admin` RBAC extractors across `/api/v1/*`.
  - Immutable `audit_logs` recording mutating control-plane operations (`GET /api/v1/audit-logs`).
  - Server and worker gRPC TLS / mTLS support powered by `rustls` (`ring`) and `tokio-rustls` (`--grpc-tls-cert`/`--grpc-tls-key`/`--grpc-client-ca`, `--tls-ca`/`--tls-cert`/`--tls-key`/`--tls-domain`).
- **Execution event alerts**:
  - Added `alert_channels` and `alert_deliveries` schema (`migrations/*/0003_alerts_and_observability.sql`) with transactional outbox enqueueing on `execution_failed`, `execution_timed_out`, and `retry_exhausted`.
  - Built pure template renderers and signing helpers in `schedar-core/src/alerts.rs` for `webhook` (`X-Schedar-Signature-256` HMAC-SHA256), `feishu` (interactive card + sign), `slack` (Block Kit), and `dingtalk` (Markdown + sign).
  - Background outbox dispatcher in `schedar-scheduler/src/alerts.rs` with lease recovery and exponential backoff retries, plus REST API (`/api/v1/alerts/*`), `schedarctl alerts`, and Web UI `AlertsView`.
- **Extended executors (`grpc`, `docker`, `k8s_job`)**:
  - `grpc` executor supporting `json`, `raw_base64`, and `health` codecs with TLS/mTLS and W3C `traceparent` metadata propagation.
  - `docker` executor running `docker run --rm` with secret-safe `-e KEY` env passing, stdout marker scanning, and container stop/cleanup on cancel/timeout.
  - `k8s_job` executor managing `batch/v1` Jobs via Kubernetes REST API with pod log fetching and background deletion on cancel/timeout.
- **Dynamic MapReduce**:
  - Enabled `dispatch_mode = "map_reduce"` creating an initial `map_root` task.
  - Implemented fenced, idempotent `SpawnSubtasks` / `SpawnSubtasksAck` over gRPC (`batch_id` deduplication, 1000-subtask cap), `::schedar:spawn::` / `::schedar:output::` stdout markers, declarative output JSON spawning, and automatic `reduce` fan-in aggregation.
- **Observability & cold log archiving**:
  - W3C `traceparent` generation/parsing in `schedar-core/src/trace.rs` propagated across API triggers, scheduled fires, worker env vars, and outbound HTTP/gRPC calls.
  - Lightweight OTLP/HTTP JSON trace exporter (`--otlp-endpoint`, `--otlp-service-name`) implemented as a `tracing_subscriber::Layer`.
  - Pluggable `LogArchiveStore` supporting `file://` and `s3://` (AWS SigV4) NDJSON archives, background archiver loop (`--log-archive-*`), and transparent API/SSE read-back after `task_log_chunks` cleanup.
- **API & embedded UI support**:
  - Validation for `misfire_grace_ms`, `max_misfire_catchup`, and `shard_total`.
  - Updated `JobModal`, `JobsView`, `ExecutionDrawer`, and added `AlertsView` covering extended executors, `map_reduce`, `traceparent`, archived log indicators, `output_json` display, and alert channels/deliveries.

## [0.1.0] - 2026-12-25

### Added
- **Single-binary deployment modes**: `schedar standalone` (embedded SQLite + API + UI + local Worker), `schedar server` (control plane), `schedar worker` (remote execution agent), and `schedar migrate` (schema migration and default namespace seeding).
- **Core scheduling engine (`schedar-scheduler`)**:
  - Two-stage trigger loop (DB prefetch claim + in-memory `DelayQueue`).
  - Cron (5/6-field with `chrono-tz` timezone and DST handling), one-shot (`once`), and manual (`none`) triggers.
  - `allow` and `forbid` concurrency policies with slot-level idempotency constraints.
  - Zero-hop push-first local stream dispatcher matching `worker_group`, `executor_type`, and `target_tags`.
  - Lease expiry reaper, exponential retry backoff promotion, and `GoAway`/graceful drain shutdown.
- **Dual storage backends (`schedar-storage`)**:
  - Unified `Storage` trait with mirrored `sqlite/` and `postgres/` implementations.
  - Compile-time embedded SQL migrations (`migrations/sqlite/`, `migrations/postgres/`).
  - `current_attempt_id` fencing across dispatch, start, rejection rollback, completion, and lease reaping.
- **gRPC Worker protocol & runtime (`schedar-proto`, `schedar-worker`)**:
  - Multiplexed bidirectional streaming protocol (`schedar.worker.v1.WorkerService/Connect`) with optional Bearer Token authentication.
  - Single-lock heartbeat slot/attempt snapshots, reconnect backoff reset, and tail-log flush ordering before `TaskCompleted`.
  - Built-in `shell` executor (process-group isolation, timeout, two-stage `SIGTERM -> SIGKILL` cancellation) and `http` executor (custom expected status codes, full error-chain reporting, redacted output capture).
  - Log buffer with `aho-corasick` raw + Base64 secret redaction (`***REDACTED***`), chunk batching, backpressure dropping, and per-attempt byte caps.
- **Control plane API & CLI (`schedar-api`, `schedar-cli`)**:
  - Axum REST API for namespaces, jobs CRUD/trigger/enable/disable, executions/cancel, workers, and attempt logs.
  - Real-time SSE log streaming with history backfill and sequence deduplication.
  - Automatic OpenAPI 3.1 schema (`/api/v1/openapi.json`), Prometheus metrics (`/metrics`), and `/healthz` / `/readyz` probes.
  - `schedarctl` CLI client supporting table and `--json` outputs, plus `logs --follow`.
- **Embedded Web UI (`ui/`)**:
  - Migrated to **Vite + React + TypeScript**, built to `ui/dist/` and embedded via `rust-embed` with immutable cache headers for hashed assets and `404` for missing static files.
  - Calm obsidian dark/light theme with unified sans-serif + monospace typography, bespoke Alpha-Star Timing Wheel brand icon (`/favicon.svg`), and full responsive mobile support.
- **Documentation & quality gates**:
  - English open-source documentation (`README.md`, `CONTRIBUTING.md`, `docs/architecture.md`, `docs/protocol.md`, and `docs/deployment.md`).
  - End-to-end integration test (`crates/schedar/tests/standalone_e2e.rs`), zero non-test panic primitives, `cargo fmt`, and `cargo clippy -- -D warnings`.
- **Release & CI automation**:
  - Multi-stage `Dockerfile` and `.dockerignore`.
  - GitHub Actions CI (`ci.yml`) covering UI typecheck/build, Rust fmt/clippy/tests, and live PostgreSQL migration verification.
  - Tag-driven GitHub Release pipeline (`release.yml`) for Linux/macOS (`amd64`/`arm64`) binary archives, SHA-256 checksums, auto-extracted changelog notes, and multi-arch GHCR container images.
