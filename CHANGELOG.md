# Changelog

All notable changes to **Schedar** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
- **API & embedded UI support**:
  - Validation for `misfire_grace_ms`, `max_misfire_catchup`, `shard_total`, and rejection of unimplemented `map_reduce` dispatch mode.
  - Updated `JobModal`, `JobsView`, and `ExecutionDrawer` for misfire policy, `replace`/`queue` concurrency, and `shard`/`broadcast` dispatch visibility.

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
