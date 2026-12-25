# Contributing to Schedar

Thank you for your interest in contributing to **Schedar**. This guide covers the local setup, workspace boundaries, engineering conventions, and verification steps used across the repository.

---

## Prerequisites

- **Rust**: `1.82+` (see `rust-version` in [`Cargo.toml`](./Cargo.toml)) with `rustfmt` and `clippy`.
- **Protocol Buffers compiler**: `protoc` on `PATH` (required to compile `schedar-proto`).
- **Node.js** *(optional)*: `22+` and `npm`, required only when editing the Web UI under `ui/`.

---

## Repository Boundaries & Dependency DAG

Keep changes aligned with the crate dependency hierarchy:

- `schedar-core` contains pure domain types, state transitions, timing constants, and Cron/backoff logic with **zero I/O dependencies**.
- `schedar-proto` depends only on `schedar-core` and generates code from `proto/schedar/worker/v1/worker.proto`.
- `schedar-storage` depends only on `schedar-core` and exposes a unified `Storage` trait implemented symmetrically for `sqlite/` and `postgres/`.
- `schedar-scheduler` depends on `schedar-storage`, `schedar-proto`, and `schedar-core`.
- `schedar-worker` depends on `schedar-proto` and `schedar-core` (never directly on `schedar-storage` or `schedar-scheduler`).
- `schedar-api` depends on `schedar-storage` and `schedar-core`. It stays decoupled from `schedar-scheduler` through the `SchedulerBridge` trait.
- `schedar-cli` depends only on `schedar-core` and talks to the control plane strictly over HTTP/SSE.
- `schedar` is the sole composition root that wires concrete implementations, network listeners, and shutdown signals.

Do not introduce reverse or shortcut dependencies between crates.

---

## Engineering Conventions

- **Thin entry points**: Keep `lib.rs` files limited to module declarations and re-exports, and keep `main.rs` files focused on bootstrap and exit handling.
- **Explicit error handling**: Use `thiserror` for library error types and `anyhow` in binaries. Avoid `.unwrap()`, `.expect()`, `panic!()`, `todo!()`, and `unimplemented!()` in non-test production code.
- **Async safety**: Use bounded Tokio channels with explicit backpressure handling rather than unbounded queues. Never hold synchronous locks across `.await` points.
- **Correctness & fencing**: Preserve `current_attempt_id` fencing checks on dispatch, start, rejection rollback, completion, and lease reaping paths so stale workers cannot overwrite newer attempts.
- **Secret hygiene**: Treat `resolved_secrets` as memory-only data. Never write secrets into logs, errors, or persisted output, and preserve redaction in the worker log buffer.
- **Schema parity**: Keep `migrations/sqlite/` and `migrations/postgres/` semantically aligned whenever changing tables, constraints, or indexes.

---

## Local Verification

Run the following checks before opening a pull request:

```bash
# Formatting
cargo fmt --all -- --check

# Linting
cargo clippy --workspace --all-targets -- -D warnings

# Tests
cargo test --workspace

# Frontend type-check and production build (when modifying ui/)
npm --prefix ui run typecheck
npm --prefix ui run build
```

When modifying `ui/`, commit the updated `ui/dist/` artifacts only if your change requires the embedded UI bundle to stay in sync with the binary build.

---

### Frontend Development (Optional)

Pre-built assets live in `ui/dist/`, so Node.js is only required when modifying the Web UI:

```bash
cd ui && npm install
npm run dev      # Vite dev server with proxy for /api, /healthz, /readyz, and /metrics
npm run build    # Type-check and rebuild ui/dist/; re-run `cargo build --bin schedar` to embed
```

---

## Pull Request Checklist

- [ ] Changes stay minimal and respect crate dependency boundaries.
- [ ] New behavior includes unit or integration tests where appropriate.
- [ ] Both SQLite and PostgreSQL migrations/implementations are updated if storage changed.
- [ ] `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and relevant `cargo test` commands pass.
- [ ] Public English documentation is updated if CLI flags, endpoints, config, or protocol behavior changed.
- [ ] Commit messages follow Conventional Commits (`feat:`, `fix:`, `docs:`, `refactor:`, `chore:`).

---

## Releases

Pushing a `v*` SemVer tag triggers [`.github/workflows/release.yml`](./.github/workflows/release.yml), which validates the tag against `Cargo.toml`, builds the embedded UI, produces Linux/macOS (`amd64`/`arm64`) archives with checksums, extracts notes from [`CHANGELOG.md`](./CHANGELOG.md), publishes a GitHub Release, and pushes multi-arch container images to GHCR.

Before tagging a release, update `[workspace.package] version` in [`Cargo.toml`](./Cargo.toml) and add the corresponding section to [`CHANGELOG.md`](./CHANGELOG.md), then push the tag:

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin main --tags
```
