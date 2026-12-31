# Stage 1: Build embedded Vite + React + TypeScript Web UI (not needed for `worker`)
FROM node:22-alpine AS ui-builder
WORKDIR /app/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

# Stage 2: Build slim `schedar-worker` binary (no UI, DB drivers, or HTTP control plane)
FROM rust:1-bookworm AS worker-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY proto ./proto
COPY crates ./crates
COPY benches ./benches

RUN cargo build --release --locked --no-default-features --features worker -p schedar --bin schedar-worker

# Stage 3: Build `schedar-server` (control plane + embedded UI, no worker executors) + `schedarctl`
FROM rust:1-bookworm AS server-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY proto ./proto
COPY migrations ./migrations
COPY crates ./crates
COPY benches ./benches
COPY --from=ui-builder /app/ui/dist ./ui/dist

RUN cargo build --release --locked --no-default-features --features server -p schedar --bin schedar-server \
    && cargo build --release --locked -p schedar-cli --bin schedarctl

# Stage 4: Build all-in-one `schedar` (control plane + embedded UI + embedded worker) + `schedarctl`
FROM rust:1-bookworm AS standalone-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY proto ./proto
COPY migrations ./migrations
COPY crates ./crates
COPY benches ./benches
COPY --from=ui-builder /app/ui/dist ./ui/dist

RUN cargo build --release --locked -p schedar --bin schedar \
    && cargo build --release --locked -p schedar-cli --bin schedarctl

# Stage 5: Shared minimal runtime base
FROM debian:bookworm-slim AS runtime-base
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 schedar \
    && useradd --system --uid 10001 --gid schedar --home-dir /var/lib/schedar --create-home schedar

WORKDIR /var/lib/schedar

# Target: `schedar-worker`
FROM runtime-base AS worker
COPY --from=worker-builder /app/target/release/schedar-worker /usr/local/bin/schedar-worker
USER schedar
ENTRYPOINT ["/usr/local/bin/schedar-worker"]

# Shared runtime base for control-plane images (includes `curl` for /readyz healthchecks)
FROM runtime-base AS runtime-control-plane
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*
EXPOSE 8080 50051

# Target: `schedar-server`
FROM runtime-control-plane AS server
COPY --from=server-builder /app/target/release/schedar-server /usr/local/bin/schedar-server
COPY --from=server-builder /app/target/release/schedarctl /usr/local/bin/schedarctl
USER schedar
ENTRYPOINT ["/usr/local/bin/schedar-server"]
CMD ["--http-addr", "0.0.0.0:8080", "--grpc-addr", "0.0.0.0:50051"]

# Target: `schedar` (default final stage for backwards-compatible `docker build .`)
FROM runtime-control-plane AS standalone
COPY --from=standalone-builder /app/target/release/schedar /usr/local/bin/schedar
COPY --from=standalone-builder /app/target/release/schedarctl /usr/local/bin/schedarctl
USER schedar
ENTRYPOINT ["/usr/local/bin/schedar"]
CMD ["standalone", "--http-addr", "0.0.0.0:8080", "--grpc-addr", "0.0.0.0:50051", "--database-url", "sqlite:///var/lib/schedar/schedar.db?mode=rwc"]
