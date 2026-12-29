# Stage 1: Build embedded Vite + React + TypeScript Web UI
FROM node:22-alpine AS ui-builder
WORKDIR /app/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

# Stage 2: Build release Rust binaries (`schedar` and `schedarctl`)
FROM rust:1-bookworm AS rust-builder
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

RUN cargo build --release --locked --bin schedar --bin schedarctl

# Stage 3: Minimal runtime image
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 schedar \
    && useradd --system --uid 10001 --gid schedar --home-dir /var/lib/schedar --create-home schedar

COPY --from=rust-builder /app/target/release/schedar /usr/local/bin/schedar
COPY --from=rust-builder /app/target/release/schedarctl /usr/local/bin/schedarctl

USER schedar
WORKDIR /var/lib/schedar

EXPOSE 8080 50051

ENTRYPOINT ["/usr/local/bin/schedar"]
CMD ["standalone", "--http-addr", "0.0.0.0:8080", "--grpc-addr", "0.0.0.0:50051", "--database-url", "sqlite:///var/lib/schedar/schedar.db?mode=rwc"]
