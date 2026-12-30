# Deployment & Operations

This guide covers running Schedar in standalone SQLite mode, production PostgreSQL deployments, Docker containers, and day-two observability.

---

## Standalone Mode (SQLite)

Ideal for local development, single-host cron replacement, and quick evaluations:

```bash
schedar standalone \
  --database-url "sqlite://./schedar.db?mode=rwc" \
  --http-addr 127.0.0.1:8080 \
  --grpc-addr 127.0.0.1:50051 \
  --worker-key local-worker \
  --worker-group default \
  --max-slots 4
```

On startup, `standalone` applies embedded SQLite migrations, creates the `default` namespace if missing, starts the HTTP/UI and gRPC servers, and launches an embedded worker connected over gRPC.

---

## Split Deployment (PostgreSQL)

Use separate `migrate`, `server`, and `worker` roles for production reliability and horizontal worker scaling.

### 1. Run Migrations

```bash
schedar migrate \
  --database-url "postgres://user:pass@db.internal:5432/schedar"
```

### 2. Start Control Plane (`server`)

```bash
schedar server \
  --database-url "postgres://user:pass@db.internal:5432/schedar" \
  --http-addr 0.0.0.0:8080 \
  --grpc-addr 0.0.0.0:50051 \
  --advertise-addr 10.0.0.10:50051 \
  --scheduler-id ctrl-01 \
  --worker-token "$SCHEDAR_WORKER_TOKEN"
```

### 3. Start Worker Nodes (`worker`)

```bash
schedar worker \
  --server http://10.0.0.10:50051 \
  --worker-key worker-01 \
  --group default \
  --tags linux,general \
  --max-slots 8 \
  --executors shell,http,grpc \
  --shutdown-grace-ms 30000 \
  --token "$SCHEDAR_WORKER_TOKEN"
```

Optional executors `docker` and `k8s_job` can be enabled explicitly via `--executors shell,http,grpc,docker,k8s_job`.

All flags support equivalent environment variables (`SCHEDAR_DATABASE_URL`, `SCHEDAR_HTTP_ADDR`, `SCHEDAR_GRPC_ADDR`, `SCHEDAR_ADVERTISE_ADDR`, `SCHEDAR_SCHEDULER_ID`, `SCHEDAR_WORKER_TOKEN`, `SCHEDAR_SECRET_MASTER_KEY`, `SCHEDAR_ADMIN_TOKEN`, `SCHEDAR_AUTH_ENABLED`, `SCHEDAR_GRPC_TLS_CERT`, `SCHEDAR_GRPC_TLS_KEY`, `SCHEDAR_GRPC_CLIENT_CA`, `SCHEDAR_SERVER`, `SCHEDAR_WORKER_KEY`, `SCHEDAR_WORKER_GROUP`, `SCHEDAR_WORKER_TAGS`, `SCHEDAR_MAX_SLOTS`, `SCHEDAR_WORKER_EXECUTORS`, `SCHEDAR_SHUTDOWN_GRACE_MS`, `SCHEDAR_TLS_CA`, `SCHEDAR_TLS_CERT`, `SCHEDAR_TLS_KEY`, `SCHEDAR_TLS_DOMAIN`, and `RUST_LOG`).

---

## Security & Governance

### Envelope-Encrypted Secrets
Provide a 32-byte master key encoded as 64-char hex or Base64 via `--secret-master-key` (`SCHEDAR_SECRET_MASTER_KEY`). Secrets are encrypted per namespace using AES-256-GCM envelope encryption with per-secret DEKs bound to `{namespace_id}:{name}` AAD. The dispatcher decrypts referenced `secret_refs` in memory at dispatch time, injects them into worker execution environments, and redacts raw and Base64 values from logs.

### Control-Plane Auth, RBAC & Audit Logs
Authentication is disabled by default for zero-config local evaluation. Enable it by setting `--admin-token` (`SCHEDAR_ADMIN_TOKEN`) or `--auth-enabled`:
- `viewer`: read jobs, executions, logs, workers, namespaces, and secret metadata.
- `operator`: `viewer` permissions plus manual job trigger and execution cancel.
- `admin`: full access including job/namespace/secret CRUD, API key management, and audit logs.

Use `/api/v1/api-keys` to mint SHA-256-hashed `sk_schedar_...` API keys for automation and the Web UI. All mutating actions are persisted in `audit_logs` (`GET /api/v1/audit-logs`).

### Worker gRPC TLS & mTLS
Enable TLS or mutual TLS between `schedar server` and `schedar worker`:
```bash
schedar server \
  --grpc-tls-cert /etc/schedar/server.crt \
  --grpc-tls-key /etc/schedar/server.key \
  --grpc-client-ca /etc/schedar/ca.crt \
  --secret-master-key "$SCHEDAR_SECRET_MASTER_KEY" \
  --admin-token "$SCHEDAR_ADMIN_TOKEN"

schedar worker \
  --server https://10.0.0.10:50051 \
  --tls-ca /etc/schedar/ca.crt \
  --tls-cert /etc/schedar/worker.crt \
  --tls-key /etc/schedar/worker.key
```

---

## Docker

The repository includes a multi-stage [`Dockerfile`](../Dockerfile) that builds the Vite UI, compiles `schedar` and `schedarctl` in release mode, and runs as a non-root `schedar` user (`uid 10001`).

Build and run standalone with a persistent volume:

```bash
docker build -t schedar:local .
docker run --rm \
  -p 8080:8080 \
  -p 50051:50051 \
  -v schedar-data:/var/lib/schedar \
  schedar:local
```

Override the container command for `migrate`, `server`, or `worker` roles as needed:

```bash
docker run --rm schedar:local migrate \
  --database-url "postgres://user:pass@db.internal:5432/schedar"
```

---

## Production Deployment Manifests

Official manifests and observability assets live under [`../deploy`](../deploy/README.md):

- **Kubernetes Helm Chart**: [`../deploy/helm/schedar`](../deploy/helm/schedar) — `migrate` Job or InitContainer, multi-replica `server` Deployment, `worker` Deployment, Ingress, HPA, PDB, TLS/mTLS mounts, and Prometheus `ServiceMonitor`.
- **Docker Compose (HA)**: [`../deploy/compose`](../deploy/compose) — PostgreSQL 16, two stateless servers behind Nginx (HTTP/SSE + gRPC HTTP/2), two workers, and an optional `--profile monitoring` stack (Prometheus).
- **Linux `systemd`**: [`../deploy/systemd`](../deploy/systemd) — hardened unit files and environment templates for `standalone`, `server`, and `worker`.
- **Benchmark Suite**: [`../benches`](../benches/README.md) — `schedar-bench` for measuring Cron/DST math, storage throughput, DAG expansion/fan-in/`dynamic_map` cascades, and end-to-end gRPC dispatch latency.

---

## Observability & Health Endpoints

| Endpoint | Purpose |
| :--- | :--- |
| `GET /healthz` | Liveness probe (process is running) |
| `GET /readyz` | Readiness probe (storage connectivity verified) |
| `GET /metrics` | Prometheus metrics scrape endpoint |
| `GET /api/v1/openapi.json` | Generated OpenAPI 3.1 specification |
| `GET /api/v1/stats` | Control-plane summary statistics |

Key REST API routes under `/api/v1`:
- `GET/POST /namespaces`
- `GET/POST /jobs`, `GET/PUT/DELETE /jobs/:id`
- `POST /jobs/:id/enable`, `POST /jobs/:id/disable`, `POST /jobs/:id/trigger`
- `GET /executions`, `GET /executions/:id`, `POST /executions/:id/cancel`
- `GET /attempts/:id/logs`, `GET /attempts/:id/logs/stream` (SSE)
- `GET /workers`
- `GET/POST /alerts/channels`, `PUT/DELETE /alerts/channels/:id`, `POST /alerts/channels/:id/test`, `GET /alerts/deliveries`
- `GET/POST /secrets`, `DELETE /secrets/:name`, `GET/POST /api-keys`, `DELETE /api-keys/:id`, `GET /audit-logs`

### Tracing & Cold Log Archiving Flags
- `--otlp-endpoint` (`SCHEDAR_OTLP_ENDPOINT`): Export tracing spans over OTLP/HTTP JSON (`/v1/traces`).
- `--otlp-service-name` (`SCHEDAR_OTLP_SERVICE_NAME`, default `schedar`): Resource `service.name` attached to exported spans.
- `--log-archive-uri` (`SCHEDAR_LOG_ARCHIVE_URI`): Cold archive destination (`file:///path` or `s3://bucket/prefix`).
- `--log-archive-s3-endpoint`, `--log-archive-s3-region`, `--log-archive-s3-access-key`, `--log-archive-s3-secret-key`: S3-compatible object storage settings (AWS SigV4 signed).
- `--log-archive-after-secs` (`SCHEDAR_LOG_ARCHIVE_AFTER_SECS`, default `3600`): Minimum age after attempt finish before archiving logs.

---

## Operations with `schedarctl`

Set `SCHEDAR_SERVER` once or pass `--server` per command:

```bash
export SCHEDAR_SERVER=http://127.0.0.1:8080

schedarctl jobs list
schedarctl jobs trigger <job-id>
schedarctl executions list --json
schedarctl executions get <execution-id>
schedarctl executions cancel <execution-id>
schedarctl logs <attempt-id> --follow
schedarctl workers list
schedarctl alerts list
schedarctl alerts create ops-hook --kind feishu --url https://open.feishu.cn/open-apis/bot/v2/hook/...
schedarctl alerts deliveries
```
