# Schedar

**Schedar** is an open-source distributed job scheduler written in Rust. It targets **cron**, **one-shot**, and **manual** workloads with single-binary deployment, low resource overhead, an offline-capable embedded Web UI, and a clean path to multi-node high availability.

> Current release: **`v0.1.0`**

---

## Features

- **Single-binary deployment modes**: Run `schedar standalone` (control plane + embedded worker), `schedar server` (control plane only), `schedar worker` (remote worker agent), or `schedar migrate` (schema migration and default namespace bootstrap).
- **Dual storage backends**: Unified `Storage` trait with independent SQLite and PostgreSQL implementations and compile-time embedded migrations.
- **Reliable scheduling model**: 5/6-field Cron expressions (`chrono-tz` timezone and DST handling), one-shot (`once`), and manual (`none`) triggers with `allow` / `forbid` concurrency policies, an `Execution -> TaskInstance -> TaskAttempt` state machine, and `current_attempt_id` fencing tokens.
- **Bidirectional gRPC worker stream**: Multiplexed `schedar.worker.v1.WorkerService/Connect` protocol featuring zero-hop local-stream dispatch, optional Bearer token authentication, heartbeat slot reconciliation, reconnect backoff, `GoAway` / graceful draining, and lease-expiry reaping.
- **Built-in executors & redacted logs**: `shell` executor (isolated process group with timeout and two-stage `SIGTERM -> SIGKILL` cancellation) and `http` executor (custom expected status codes and full error reporting). Log buffers perform `aho-corasick` raw and Base64 secret redaction (`***REDACTED***`), chunk batching, backpressure dropping, and per-attempt byte caps.
- **Observability & API**: Axum REST API, real-time SSE log streaming (history backfill, deduplication, and terminal flush), OpenAPI 3.1 schema (`/api/v1/openapi.json`), Prometheus metrics (`/metrics`), and `/healthz` / `/readyz` probes.
- **Embedded Web UI & CLI**: Vite + React + TypeScript interface bundled into `ui/dist/` and served via `rust-embed` with zero external CDN dependencies, plus the `schedarctl` remote CLI.

---

## Quickstart

### 1. Standalone mode (SQLite)

```bash
cargo run --bin schedar -- standalone
```

Defaults:
- HTTP / Web UI: `http://127.0.0.1:8080`
- OpenAPI schema: `http://127.0.0.1:8080/api/v1/openapi.json`
- gRPC worker endpoint: `http://127.0.0.1:50051`
- Database URL: `sqlite://./schedar.db?mode=rwc`

### 2. Split control plane and worker (PostgreSQL)

```bash
# Run migrations and ensure the default namespace exists
cargo run --bin schedar -- migrate \
  --database-url postgres://user:pass@127.0.0.1:5432/schedar

# Start the control plane (HTTP + gRPC + scheduler)
cargo run --bin schedar -- server \
  --database-url postgres://user:pass@127.0.0.1:5432/schedar \
  --http-addr 0.0.0.0:8080 \
  --grpc-addr 0.0.0.0:50051 \
  --worker-token change-me

# Start a dedicated worker node
cargo run --bin schedar -- worker \
  --server http://127.0.0.1:50051 \
  --worker-key worker-01 \
  --group default \
  --max-slots 8 \
  --executors shell,http \
  --token change-me
```

### 3. Manage jobs with REST and `schedarctl`

```bash
# Create a shell job
curl -sS -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "hello-shell",
    "schedule_kind": "none",
    "executor_type": "shell",
    "executor_config": { "script": "echo hello-schedar" }
  }'

# Inspect jobs and workers
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 jobs list
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 workers list

# Trigger, inspect, stream logs, and cancel executions
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 jobs trigger <job-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions list
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions get <execution-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 logs <attempt-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 logs <attempt-id> --follow
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions cancel <execution-id>
```

All `schedarctl` commands accept `--json` for machine-readable output and respect the `SCHEDAR_SERVER` environment variable.

### 4. Docker

```bash
docker build -t schedar:local .
docker run --rm -p 8080:8080 -p 50051:50051 -v schedar-data:/var/lib/schedar schedar:local
```

---

## Workspace Architecture

Schedar is organized as a layered Rust workspace with strict one-way dependencies across 8 crates:

| Crate | Responsibility |
| :--- | :--- |
| `schedar-core` | Pure domain models, enums, state machine rules, Cron/DST math, retry backoff, and shared constants (zero I/O) |
| `schedar-proto` | `worker.proto` code generation and conversions between protobuf messages and `schedar-core` types |
| `schedar-storage` | `Storage` trait and mirrored SQLite / PostgreSQL implementations with embedded SQL migrations |
| `schedar-scheduler` | Two-stage trigger engine, local-stream dispatcher, lease reaper, worker registry, `ControlHub`/`LogHub`, and gRPC server |
| `schedar-worker` | Bidirectional gRPC connection loop, slot reconciliation, redacted log buffer, and `shell`/`http` executors |
| `schedar-api` | Axum REST/SSE API, OpenAPI generation, Prometheus metrics, `SchedulerBridge`, and `rust-embed` UI serving |
| `schedar-cli` | `schedarctl` CLI client (HTTP/SSE only) |
| `schedar` | Composition root wiring dependencies, listeners, CLI modes, and graceful shutdown |

Shared top-level directories:
- `proto/` — Single source of truth for the gRPC / Protobuf worker contract.
- `migrations/` — Independent SQL migration sets for `sqlite/` and `postgres/`.
- `ui/` — Vite + React + TypeScript frontend compiled into `ui/dist/` and embedded into the `schedar` binary.

### Frontend Development (Optional)

Pre-built assets live in `ui/dist/`, so Node.js is only required when modifying the Web UI:

```bash
cd ui && npm install
npm run dev      # Vite dev server with proxy for /api, /healthz, /readyz, and /metrics
npm run build    # Type-check and rebuild ui/dist/; re-run `cargo build --bin schedar` to embed
```

---

## CI & Releases

GitHub Actions workflows automate verification and publishing:

- **CI** ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)): Runs UI type-check/build, Rust formatting, Clippy (`-D warnings`), workspace tests, and PostgreSQL 16 migration checks.
- **Release** ([`.github/workflows/release.yml`](./.github/workflows/release.yml)): Triggered by `v*` SemVer tags. Validates the tag against `Cargo.toml`, builds the embedded UI, produces Linux and macOS (`amd64` / `arm64`) release archives with `SHA256SUMS.txt`, extracts changelog notes, publishes a GitHub Release, and pushes multi-arch images to GHCR.

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin main --tags
```

---

## Documentation

- [Architecture Overview](./docs/architecture.md)
- [Worker gRPC Protocol](./docs/protocol.md)
- [Deployment & Operations](./docs/deployment.md)
- [Contributing Guide](./CONTRIBUTING.md)
- [Changelog](./CHANGELOG.md)

---

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
