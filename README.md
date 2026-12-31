# Schedar

**Schedar** is an open-source distributed job scheduler written in Rust. It targets **cron**, **one-shot**, and **manual** workloads with single-binary deployment, low resource overhead, an offline-capable embedded Web UI, and a clean path to multi-node high availability.

> Current release: **`v0.4.0`**

---

## Features

- **Single-binary deployment modes**: Run `schedar standalone` (control plane + embedded worker), `schedar server` (control plane only), `schedar worker` (remote worker agent), or `schedar migrate` (schema migration and default namespace bootstrap).
- **Dual storage backends**: Unified `Storage` trait with independent SQLite and PostgreSQL implementations, compile-time embedded migrations, and PostgreSQL `LISTEN/NOTIFY` cross-node coordination.
- **Jobs & DAG workflows**:
  - Single-step **Jobs** with `normal`, `shard`, `broadcast`, and `map_reduce` dispatch modes.
  - Multi-step **Workflows** with immutable `workflow_versions`, UI-invariant SHA-256 checksums, conditional fan-in edges (`on_success` / `on_failure` / `always` + expression subset), `skipped` cascades, and declarative **`dynamic_map`** (ForEach) sliding concurrency windows.
  - Batch **Backfills** across cron time windows, execution **Rerun** (`from_failed` / `from_nodes` reusing succeeded outputs), HMAC-SHA256 inbound **Webhooks**, cross-workflow event triggers, online worker **Drain / Resume**, and `--retention-days` history GC.
- **Reliable scheduling model**: 5/6-field Cron expressions (`chrono-tz` timezone and DST handling), one-shot (`once`), and manual (`none`) triggers with `ignore` / `fire_once` / `fire_all` misfire policies, `allow` / `forbid` / `replace` / `queue` concurrency policies, and `current_attempt_id` fencing tokens.
- **Security & governance**: Envelope-encrypted secrets (AES-256-GCM), optional RBAC control-plane auth (`viewer` / `operator` / `admin` API keys), immutable audit logs, and worker gRPC TLS/mTLS.
- **Built-in executors & 6 official SDKs**: `shell`, `http`, `grpc`, `docker`, `k8s_job`, and `sdk` executors with `handler:<name>` capability routing and official SDKs for **Rust, Go, Python, Java, C++, and C#**.
- **Observability & alerts**: W3C `traceparent` propagation, OTLP/HTTP trace export, `file://` / `s3://` NDJSON cold log archiving, transactional outbox alerts (`webhook`, `feishu`, `slack`, `dingtalk`), Prometheus `/metrics`, OpenAPI 3.1, and real-time SSE log streaming.
- **Embedded Web UI & CLI**: Vite + React + TypeScript interface bundled into `ui/dist/` with zero external CDN dependencies, including an interactive drag-and-drop SVG DAG editor, live execution topology view, task progress bars, `Executions | Backfills` and `Workflows | Triggers` views, plus the `schedarctl` remote CLI.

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

Three role-trimmed images are built from the multi-target [Dockerfile](./Dockerfile): `schedar` (default standalone), `schedar-server` (control plane + UI + `migrate`/`rotate-key`), and `schedar-worker` (worker agent only, without UI or DB drivers).

```bash
# All-in-one standalone
docker build -t schedar:local .
docker run --rm -p 8080:8080 -p 50051:50051 -v schedar-data:/var/lib/schedar schedar:local

# Split server & worker images
docker build --target server -t schedar-server:local .
docker build --target worker -t schedar-worker:local .
```

---

## Official SDKs

All 6 worker SDKs share the same bidirectional gRPC protocol (`schedar.worker.v1.WorkerService/Connect`). See [Multi-Language SDKs](./docs/sdks.md) for the full contract and conformance suite.

| Language | Package / Module | Install Command |
| --- | --- | --- |
| Rust | `schedar-sdk` | `cargo add schedar-sdk` |
| Go | `schedar.dev/sdk/go` | `go get schedar.dev/sdk/go@v0.4.0` |
| Python | `schedar-sdk` | `pip install schedar-sdk` |
| Java 17+ | `dev.schedar:schedar-sdk` | `implementation("dev.schedar:schedar-sdk:0.4.0")` |
| C++17+ | `schedar_sdk` | CMake `FetchContent` (`GIT_TAG v0.4.0`, `SOURCE_SUBDIR sdks/cpp`) |
| C# / .NET 8+ | `Schedar.Sdk` | `dotnet add package Schedar.Sdk --version 0.4.0` |

---

## Documentation

- [Architecture Overview](./docs/architecture.md)
- [Worker gRPC Protocol](./docs/protocol.md)
- [Multi-Language SDKs](./docs/sdks.md)
- [Deployment & Operations](./docs/deployment.md)
- [Contributing Guide](./CONTRIBUTING.md)
- [Roadmap](./ROADMAP.md)
- [Changelog](./CHANGELOG.md)

---

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
