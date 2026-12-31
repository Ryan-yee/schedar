# Schedar Docker Compose Stacks

Provides two self-contained Compose stacks driven by a single YAML config file + `.env`, without coupling to any specific load balancer or monitoring stack:

| Variant | Compose File | Config File | Services |
| --- | --- | --- | --- |
| **PostgreSQL** | `docker-compose.yml` | `schedar.yml` | `postgres` + `migrate` + `server` + `worker-1` + `worker-2` |
| **SQLite** | `docker-compose.sqlite.yml` | `schedar.sqlite.yml` | `server` (single instance, auto-migrates) + `worker-1` |

## Quickstart

Copy the shared environment template first:

```bash
cp deploy/compose/.env.example deploy/compose/.env
```

### Option 1: PostgreSQL stack

```bash
docker compose -f deploy/compose/docker-compose.yml up -d
```

### Option 2: SQLite stack

```bash
docker compose -f deploy/compose/docker-compose.sqlite.yml up -d
```

> If you bind-mount a host directory instead of the named `schedar-data` volume for SQLite, ensure it is writable by UID/GID `10001` (`chown -R 10001:10001 ./data`).

By default, `SCHEDAR_SERVER_IMAGE=schedar-server:local` and `SCHEDAR_WORKER_IMAGE=schedar-worker:local` build the role-trimmed `server` and `worker` targets from the repository root `Dockerfile`.

## Configuration Model

| File | Purpose |
| --- | --- |
| `schedar.yml` / `schedar.sqlite.yml` | Unified runtime config mounted at `/etc/schedar/schedar.yml` (`log_level`, `database`, `server`, `auth`/`oidc`, `grpc_tls`, `log_archive`, `worker`) |
| `.env` | Host ports, image tag, database credentials, and secrets interpolated into the YAML config |
| `docker-compose.yml` / `docker-compose.sqlite.yml` | Service topology and per-replica identity flags (`--scheduler-id`, `--advertise-addr`, `--worker-key`) |

In both Compose files, `.env` secrets are intentionally passed under non-`SCHEDAR_*` container env var names (`POSTGRES_*`, `WORKER_TOKEN`, `ADMIN_TOKEN`, `SECRET_MASTER_KEY`) so editing the YAML config is never shadowed by clap's `SCHEDAR_*` env-var precedence.

## Multi-Server HA & Load Balancers

PostgreSQL supports multiple `schedar server` replicas behind your preferred load balancer (Nginx, Caddy, Traefik, HAProxy, or a cloud LB). Point `worker.server` at the LB's gRPC address and configure:

- **HTTP (`8080`)**: Disable proxy buffering and increase the read timeout (e.g. `3600s`) for real-time SSE log streams matching `/api/v1/attempts/:id/logs/stream`.
- **gRPC (`50051`)**: Enable HTTP/2 and increase bidirectional stream read/send timeouts (e.g. `3600s`) for persistent worker connections.

## Verify

```bash
curl -fsS http://127.0.0.1:8080/readyz
schedarctl --server http://127.0.0.1:8080 workers list
```

Open the Web UI at `http://127.0.0.1:8080`. Each `server` exposes Prometheus-format metrics at `/metrics` for external scrapers such as Prometheus or VictoriaMetrics.

## Stop & Cleanup

```bash
docker compose -f deploy/compose/docker-compose.yml down
# SQLite variant:
docker compose -f deploy/compose/docker-compose.sqlite.yml down
# Remove persistent volumes as well by adding -v
```
