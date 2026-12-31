# Schedar Multi-Language SDKs

Schedar provides **6 official worker SDKs** built on the same persistent bidirectional gRPC protocol (`schedar.worker.v1.WorkerService/Connect`):

| Language | Path | Minimum Version |
| :--- | :--- | :--- |
| Rust | [`crates/schedar-sdk`](../crates/schedar-sdk) | Rust 1.82+ |
| Go | [`sdks/go`](../sdks/go) | Go 1.24+ |
| Python | [`sdks/python`](../sdks/python) | Python 3.9+ |
| Java | [`sdks/java`](../sdks/java) | Java 17+ |
| C++ | [`sdks/cpp`](../sdks/cpp) | C++17+ / CMake 3.16+ |
| C# / .NET | [`sdks/csharp`](../sdks/csharp) | .NET 8+ |

## Installing SDKs

| Language | Package / Module | Install Command |
| :--- | :--- | :--- |
| Rust | `schedar-sdk` (crates.io) | `cargo add schedar-sdk` |
| Go | `schedar.dev/sdk/go` (vanity import) | `go get schedar.dev/sdk/go@v0.4.0` |
| Python | `schedar-sdk` (PyPI) | `pip install schedar-sdk` |
| Java | `dev.schedar:schedar-sdk` (Maven Central) | `implementation("dev.schedar:schedar-sdk:0.4.0")` |
| C++ | `schedar_sdk` (CMake `FetchContent`) | `GIT_REPOSITORY https://github.com/Ryan-yee/schedar.git`, `GIT_TAG v0.4.0`, `SOURCE_SUBDIR sdks/cpp` |
| C# / .NET | `Schedar.Sdk` (NuGet) | `dotnet add package Schedar.Sdk --version 0.4.0` |

> The Go vanity import endpoint (`schedar.dev/sdk/go`) is powered by the Cloudflare Worker in [`deploy/cloudflare-vanity`](../deploy/cloudflare-vanity) and uses subdirectory-prefixed Git tags (`sdks/go/vX.Y.Z`).

## Routing & Capabilities

Every SDK task uses `executor_type: "sdk"` and declares a handler in `executor_config`:

```json
{
  "name": "reconcile-billing",
  "schedule_kind": "none",
  "executor_type": "sdk",
  "executor_config": {
    "handler": "billing.reconcile",
    "config": { "batch_size": 100 }
  }
}
```

When an SDK worker registers, it automatically advertises:

```json
["exec:sdk", "handler:billing.reconcile", "..."]
```

Both SQLite and PostgreSQL dispatchers filter `sdk` tasks against the worker's advertised `capabilities`, so tasks are never sent to workers that do not register the requested handler.

## Shared `TaskContext` Contract

Every SDK exposes a uniform execution context to handlers:

- **Metadata**: `task_instance_id`, `execution_id`, `attempt_id`, `attempt_no`, `namespace`, `node_key`, `task_role`, `shard_index`, `shard_total`, `idempotency_key`, `traceparent`, `timeout`.
- **Inputs & Config**: parsed `params_json` and optional `executor_config.config`.
- **In-memory Secrets**: `secret(name)` / `secrets()`.
- **Auto-Redacted Logs**: `stdout`, `stderr`, and `system` streams that mask plaintext and Base64-encoded secrets with `***REDACTED***`, respect per-attempt byte caps, and flush tail chunks before `TaskCompleted`.
- **Progress Reporting**: `report_progress(0..100, message)` persisted in `task_instances` and visible live in the embedded Web UI.
- **Cooperative Cancellation**: native cancellation token/event/context triggered by `CancelTask`, lease revocation, or timeout.
- **Dynamic Subtask Spawning**: `spawn_subtasks(batch_id, specs)` with idempotent `batch_id` deduplication for MapReduce workflows.
- **Transport & Lifecycle**: Bearer token authentication, optional TLS/mTLS, jittered `GoAway`/disconnect reconnect with `active_attempt_ids` adoption, and graceful `DrainRequest` shutdown preserving in-flight tasks.

## Cross-Language Conformance Suite

All 6 SDKs share a single 6-test contract suite in [`tests/sdk-conformance`](../tests/sdk-conformance) executed against a real `schedar` server:

1. Registration & handler capability routing (unregistered handlers remain pending).
2. Execution, `params_json`, `traceparent`, in-memory secret injection, and structured `output_json`.
3. Log streaming, raw + Base64 secret redaction (`***REDACTED***`), and tail-log flush ordering.
4. `TaskProgress` persistence and cooperative cancellation.
5. Dynamic `SpawnSubtasks` with duplicate `batch_id` idempotency and `reduce` aggregation.
6. Online `Drain` preserving in-flight tasks through graceful shutdown.

Run locally with:

```bash
./tests/sdk-conformance/run.sh
```
