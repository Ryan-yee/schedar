# Schedar Deployment Manifests

This directory contains production-ready deployment manifests and observability templates for **Schedar** (`v0.3.1`).

| Directory | Purpose |
| --- | --- |
| [`./helm/schedar`](./helm/schedar) | Official Helm chart (`migrate` Job/InitContainer, HA `server` Deployment, `worker` Deployment, Ingress, HPA, PDB, Prometheus `ServiceMonitor`). |
| [`./compose`](./compose) | Docker Compose stacks driven by YAML configs (PostgreSQL and SQLite variants, using the split `schedar-server` / `schedar-worker` images with no bundled LB or monitoring container). |
| [`./systemd`](./systemd) | Hardened `systemd` unit files and environment templates for bare-metal / VM Linux deployments (`standalone`, `server`, `worker`). |

---

## Quick Start

### Kubernetes (Helm)

```bash
helm upgrade --install schedar ./deploy/helm/schedar \
  --namespace schedar \
  --create-namespace \
  --set database.url="postgres://schedar:change-me@postgres.internal:5432/schedar" \
  --set auth.enabled=true \
  --set auth.adminToken="$(openssl rand -hex 32)" \
  --set auth.workerToken="$(openssl rand -hex 32)" \
  --set auth.secretMasterKey="$(openssl rand -hex 32)"
```

### Docker Compose (PostgreSQL or SQLite)

```bash
cp deploy/compose/.env.example deploy/compose/.env
# PostgreSQL stack:
docker compose -f deploy/compose/docker-compose.yml up -d
# Or lightweight SQLite stack:
docker compose -f deploy/compose/docker-compose.sqlite.yml up -d
```

### Linux (`systemd`)

See [`./systemd/README.md`](./systemd/README.md) for binary placement, user creation, and unit activation.

---

## Production Checklist

- **Database**: Use **PostgreSQL 14+** for multi-node HA (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`). Run `schedar migrate` before starting or upgrading server replicas.
- **Worker Authentication**: Set a strong `SCHEDAR_WORKER_TOKEN` (shared across all servers and workers) or enable mTLS via `SCHEDAR_GRPC_TLS_CERT` / `SCHEDAR_GRPC_TLS_KEY` / `SCHEDAR_GRPC_CLIENT_CA`.
- **Control-Plane RBAC**: Set `SCHEDAR_AUTH_ENABLED=true` and `SCHEDAR_ADMIN_TOKEN`, then mint scoped API keys from `/api/v1/api-keys` or the Web UI.
- **Secrets Encryption**: Provide a 32-byte `SCHEDAR_SECRET_MASTER_KEY` (64-char hex or Base64) and back it up securely.
- **Retention & Archiving**: Consider configuring `SCHEDAR_RETENTION_DAYS` (e.g. `30` or `90`) and/or `SCHEDAR_LOG_ARCHIVE_URI` (`s3://...` or `file://...`) to bound database growth.
- **Observability**: Scrape `/metrics` from every server replica and optionally set `SCHEDAR_OTLP_ENDPOINT` for OTLP/HTTP trace export.
- **Benchmarking**: See [`../benches/README.md`](../benches/README.md) for measuring scheduling lag, dispatch latency, and DAG expansion throughput against your target database.
