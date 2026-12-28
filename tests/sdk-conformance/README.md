# Schedar SDK Conformance Suite

Cross-language contract tests verifying that every official Schedar SDK obeys the same bidirectional gRPC worker protocol against a real `schedar` control-plane server.

## The 6 Contract Tests

1. **Register & Handler Routing**: Worker reports `capabilities: ["exec:sdk", "handler:<name>", ...]`; tasks for unregistered handlers are never dispatched to it.
2. **Execution, Inputs & Structured Output**: Receives `params_json`, `traceparent`, and in-memory `resolved_secrets`; returns structured `output_json`.
3. **Log Streaming & Secret Redaction**: Plaintext and Base64-encoded secrets are replaced with `***REDACTED***`, and trailing log lines flush before `TaskCompleted`.
4. **Progress Reporting & Cooperative Cancellation**: `TaskProgress` persists `progress_percent`/`progress_message`, and `CancelTask` cancels the execution cleanly.
5. **Dynamic `SpawnSubtasks` & Reduce**: Duplicate `batch_id` calls are idempotent and produce exactly 3 subtasks whose outputs are reduced.
6. **Online Drain & Graceful Exit**: Draining waits for the in-flight `slow_drain` task to finish with `succeeded` before the worker exits.

## Conformance Worker Interface

Each SDK provides a conformance worker accepting:
- `--server` / `SCHEDAR_SERVER`
- `--worker-key` / `SCHEDAR_WORKER_KEY`
- `--group` / `SCHEDAR_GROUP`
- `--token` / `SCHEDAR_TOKEN`

And registering the 6 handlers: `echo`, `progress_cancel`, `mr_split`, `mr_map`, `mr_reduce`, `slow_drain`.

## Running

```bash
./tests/sdk-conformance/run.sh
```
