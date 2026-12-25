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
  --executors shell,http \
  --shutdown-grace-ms 30000 \
  --token "$SCHEDAR_WORKER_TOKEN"
```

All flags support equivalent environment variables (`SCHEDAR_DATABASE_URL`, `SCHEDAR_HTTP_ADDR`, `SCHEDAR_GRPC_ADDR`, `SCHEDAR_ADVERTISE_ADDR`, `SCHEDAR_SCHEDULER_ID`, `SCHEDAR_WORKER_TOKEN`, `SCHEDAR_SERVER`, `SCHEDAR_WORKER_KEY`, `SCHEDAR_WORKER_GROUP`, `SCHEDAR_WORKER_TAGS`, `SCHEDAR_MAX_SLOTS`, `SCHEDAR_WORKER_EXECUTORS`, `SCHEDAR_SHUTDOWN_GRACE_MS`, and `RUST_LOG`).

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
```
