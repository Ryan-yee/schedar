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

## Configuration File (`--config`)

All `schedar` subcommands (`standalone`, `server`, `worker`, `migrate`, `rotate-key`) accept a YAML (`.yml`/`.yaml`) or TOML (`.toml`) runtime configuration file via `--config <path>` / `-c <path>` or `SCHEDAR_CONFIG`.

Effective precedence (highest to lowest):
1. Explicit CLI flags (for example, `--http-addr 0.0.0.0:9090`)
2. Explicit environment variables (`SCHEDAR_*`, `RUST_LOG`)
3. Values from `--config` / `SCHEDAR_CONFIG`
4. Built-in defaults

Values in the config file support `${VAR}` and `${VAR:-default}` environment variable interpolation (use `$$` for a literal `$`). Empty expansions leave unset optional settings untouched so built-in defaults continue to apply. A single unified file can be shared across `migrate`, `server`, and `worker` (when `worker.token` is omitted, `worker` falls back to `server.worker_token`):

```yaml
log_level: info

database:
  url: postgres://${POSTGRES_USER:-schedar}:${POSTGRES_PASSWORD}@postgres:5432/${POSTGRES_DB:-schedar}

server:
  http_addr: 0.0.0.0:8080
  grpc_addr: 0.0.0.0:50051
  worker_token: "${WORKER_TOKEN:-}"
  retention_days: 30
  auth:
    enabled: false
    admin_token: "${ADMIN_TOKEN:-}"
    secret_master_key: "${SECRET_MASTER_KEY:-}"

worker:
  server: http://server:50051
  group: default
  tags: [linux, batch]
  max_slots: 8
  executors: [shell, http, grpc]
  shutdown_grace_ms: 30000
```

Start roles with per-node identity overrides:

```bash
schedar --config /etc/schedar/schedar.yml migrate
schedar --config /etc/schedar/schedar.yml server --scheduler-id ctrl-01 --advertise-addr 10.0.0.10:50051
schedar --config /etc/schedar/schedar.yml worker --worker-key worker-01
```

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

The repository includes a multi-target [`Dockerfile`](../Dockerfile) producing three role-trimmed images running as non-root user `schedar` (`uid 10001`):

| Image | `--target` | Binary | Contents |
| --- | --- | --- | --- |
| `ghcr.io/ryan-yee/schedar` | `standalone` (default) | `schedar` + `schedarctl` | Control plane + embedded UI + embedded worker + `migrate`/`rotate-key` |
| `ghcr.io/ryan-yee/schedar-server` | `server` | `schedar-server` + `schedarctl` | Control plane + embedded UI + `migrate`/`rotate-key` (no worker executors) |
| `ghcr.io/ryan-yee/schedar-worker` | `worker` | `schedar-worker` | Worker agent only (no UI, DB drivers, HTTP server, or `curl`) |

Build locally:

```bash
docker build -t schedar:local .
docker build --target server -t schedar-server:local .
docker build --target worker -t schedar-worker:local .
```

Run standalone with a persistent volume:

```bash
docker run --rm \
  -p 8080:8080 \
  -p 50051:50051 \
  -v schedar-data:/var/lib/schedar \
  schedar:local
```

Run dedicated `server`, `migrate`, or `worker` images:

```bash
docker run --rm schedar-server:local migrate \
  --database-url "postgres://user:pass@db.internal:5432/schedar"

docker run -d -p 8080:8080 -p 50051:50051 schedar-server:local \
  --config /etc/schedar/schedar.yml

docker run -d schedar-worker:local \
  --config /etc/schedar/schedar.yml --worker-key worker-01
```

---

## Production Deployment Manifests

Official manifests and observability assets live under [`../deploy`](../deploy/README.md):

- **Kubernetes Helm Chart**: [`../deploy/helm/schedar`](../deploy/helm/schedar) — `migrate` Job or InitContainer, multi-replica `server` Deployment, `worker` Deployment, Ingress, HPA, PDB, TLS/mTLS mounts, and Prometheus `ServiceMonitor`.
- **Docker Compose**: [`../deploy/compose`](../deploy/compose/README.md) — PostgreSQL and SQLite Compose stacks driven by YAML configs with no bundled load balancer or monitoring container.
- **Linux `systemd`**: [`../deploy/systemd`](../deploy/systemd) — hardened unit files and environment templates for `standalone`, `server`, and `worker`.
- **Benchmark Suite**: [`../benches`](../benches/README.md) — `schedar-bench` for measuring Cron/DST math, storage throughput, DAG expansion/fan-in/`dynamic_map` cascades, and end-to-end gRPC dispatch latency.

---

## Docker Compose

Two Compose stacks live under [`deploy/compose/`](../deploy/compose/README.md) with no bundled load balancer or monitoring container:

- **PostgreSQL** (`docker-compose.yml` + `schedar.yml`): `postgres` 16, one-shot `migrate`, `server`, `worker-1`, and `worker-2`.
- **SQLite** (`docker-compose.sqlite.yml` + `schedar.sqlite.yml`): single `server` (auto-migrates into the `schedar-data` volume) and `worker-1`.

```bash
cp deploy/compose/.env.example deploy/compose/.env

# PostgreSQL stack
docker compose -f deploy/compose/docker-compose.yml up -d

# Or SQLite stack
docker compose -f deploy/compose/docker-compose.sqlite.yml up -d
```

Edit [`deploy/compose/schedar.yml`](../deploy/compose/schedar.yml) (or [`deploy/compose/schedar.sqlite.yml`](../deploy/compose/schedar.sqlite.yml)) for runtime settings and `deploy/compose/.env` for ports, image tag, and secrets. Each `server` exposes `/metrics` for external scrapers such as Prometheus or VictoriaMetrics.

### Multi-Server HA & Load Balancers

PostgreSQL supports multiple `schedar server` replicas behind any load balancer you prefer (Nginx, Caddy, Traefik, HAProxy, or a cloud LB):
- **HTTP (`8080`)**: Disable proxy buffering and use a long read timeout (for example, `3600s`) on SSE log stream routes (`/api/v1/attempts/:id/logs/stream`).
- **gRPC (`50051`)**: Enable HTTP/2 and long read/send timeouts (for example, `3600s`) for bidirectional worker streams, and point `worker.server` at the LB endpoint.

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
