# Schedar Docker Compose (HA Stack)

This Compose stack launches a local high-availability Schedar cluster:

- **PostgreSQL 16** (`postgres`)
- **Schema Migration Job** (`schedar-migrate`)
- **Two Stateless Control Planes** (`schedar-server-1`, `schedar-server-2`)
- **Nginx Load Balancer** (`nginx`) exposing `:8080` (HTTP/UI/SSE) and `:50051` (gRPC HTTP/2)
- **Two Remote Workers** (`schedar-worker-1`, `schedar-worker-2`)
- **Optional Monitoring Profile** (`prometheus` on `:9090`)

## Usage

```bash
cp deploy/compose/.env.example deploy/compose/.env
# Edit deploy/compose/.env to set strong tokens before exposing externally.

# Core HA cluster
docker compose -f deploy/compose/docker-compose.yml up -d

# Core HA cluster + Prometheus
docker compose -f deploy/compose/docker-compose.yml --profile monitoring up -d
```

Verify control-plane readiness:

```bash
curl -sf http://127.0.0.1:8080/readyz
schedarctl --server http://127.0.0.1:8080 workers list
```

Tear down (preserve database volume):

```bash
docker compose -f deploy/compose/docker-compose.yml --profile monitoring down
```
