# Worker gRPC Protocol

Workers communicate with the Schedar control plane over a single persistent, multiplexed bidirectional gRPC stream defined in [`proto/schedar/worker/v1/worker.proto`](../proto/schedar/worker/v1/worker.proto):

```protobuf
service WorkerService {
  rpc Connect(stream WorkerMessage) returns (stream SchedulerMessage);
}
```

Every envelope carries a `message_id`, a `timestamp_ms`, and a typed `payload` oneof.

---

## Authentication

When `--worker-token` (`SCHEDAR_WORKER_TOKEN`) is configured on the control plane, workers must send matching Bearer authentication metadata (`authorization: Bearer <token>`) when opening the `Connect` stream. Workers configure this with `--token` (`SCHEDAR_WORKER_TOKEN`).

---

## Connection Lifecycle

### 1. Registration (`RegisterRequest` / `RegisterAck`)
Immediately after connecting, the worker sends `RegisterRequest` containing:
- `protocol_version` (currently `"1.0"`)
- `worker_key` (stable logical identifier) and `worker_group`
- `hostname`, `ip_addr`, `version`, `tags`, `executors`, and `capabilities`
- `max_slots`, `used_slots`, and `active_attempt_ids` (used for adoption on reconnect)

The scheduler responds with `RegisterAck`, assigning `worker_id`, `scheduler_id`, negotiated `heartbeat_interval_ms` and `lease_ttl_ms`, and any `revoke_attempt_ids` that are no longer valid or have been canceled.

### 2. Heartbeat & Reconciliation (`Heartbeat` / `HeartbeatAck`)
The worker periodically sends `Heartbeat` with slot usage, `active_attempt_ids`, and host `ResourceMetrics` (`cpu_usage_ratio`, memory usage, and 1-minute load average). The scheduler refreshes the worker lease and returns `HeartbeatAck` containing `server_time_ms` and any `revoke_attempt_ids` the worker must terminate immediately.

### 3. Task Dispatch & Rollback (`DispatchTask` / `DispatchAck`)
The scheduler pushes `DispatchTask` containing task identifiers, `attempt_id` (fencing token), `executor_type`, `executor_config_json`, `params_json`, memory-only `resolved_secrets`, `timeout_ms`, `traceparent`, and `idempotency_key`.

The worker responds with `DispatchAck`:
- `accepted = true`: Reserves a slot, begins execution, and emits `TaskStarted`.
- `accepted = false`: Provides a `DispatchRejectReason` (`NO_AVAILABLE_SLOTS`, `DRAINING`, `UNSUPPORTED_EXECUTOR`, `DUPLICATE_ATTEMPT`, or `INTERNAL_ERROR`). The scheduler rolls back the attempt claim so another eligible worker can run it.

If no `DispatchAck` arrives within `dispatch_ack_timeout`, the dispatch is rolled back automatically.

### 4. Log Streaming (`LogBatch` / `LogAck`)
During execution, workers stream `LogBatch` frames containing sequenced `LogChunk` items (`STDOUT`, `STDERR`, or `SYSTEM`). Before buffering or sending logs:
- Configured secrets are redacted (raw and Base64 variants replaced with `***REDACTED***`).
- Chunks are batched up to the configured size/flush window.
- Under backpressure, excess chunks are dropped and counted in `TaskExecutionMetrics.dropped_log_chunks`.
- Output stops growing once the per-attempt byte cap is exceeded.

Tail logs are flushed before the worker emits `TaskCompleted`. The scheduler acknowledges persisted progress with `LogAck`.

### 5. Execution Completion (`TaskCompleted`)
On exit, failure, timeout, or cancellation, the worker emits `TaskCompleted` with `status` (`SUCCEEDED`, `FAILED`, `CANCELED`, or `TIMED_OUT`), optional `exit_code`, `error_code`, `error_message`, `output_json`, `finished_at_ms`, and `TaskExecutionMetrics`.

### 6. Two-Stage Cancellation (`CancelTask`)
The scheduler cancels an in-flight task with `CancelTask` (`attempt_id`, `task_instance_id`, `CancelReason`, and `grace_period_ms`). For `shell` tasks, the worker sends `SIGTERM` to the task process group, waits up to `grace_period_ms`, and escalates to `SIGKILL` if the process group is still running.

### 7. Graceful Drain & GoAway (`DrainRequest` / `GoAway`)
- **Worker-initiated**: A shutting-down worker sends `DrainRequest`, receives `DrainAck`, stops accepting new dispatches, and finishes or cancels in-flight attempts within its shutdown grace period.
- **Scheduler-initiated**: A shutting-down scheduler sends `GoAway` with a `reason` and suggested jittered `reconnect_delay_ms`, allowing workers to reconnect cleanly to another node.

### 8. Dynamic Subtasks (`SpawnSubtasks` / `SpawnSubtasksAck`)
For `map_reduce` jobs, an active `map_root` task attempt can send `SpawnSubtasks` with an idempotent `batch_id` and `SubtaskSpec` entries. The scheduler fences the request against `current_attempt_id`, persists `map_subtask` rows idempotently on `(parent_task_id, spawn_batch_id)`, wakes the dispatcher, and replies with `SpawnSubtasksAck` containing `created_task_instance_ids`. Workers support both streaming `::schedar:spawn::` stdout markers and declarative `subtasks` output JSON on `map_root` completion.

---

## Default Timing & Logging Parameters

Defined in [`crates/schedar-core/src/constants.rs`](../crates/schedar-core/src/constants.rs):

| Parameter | Default | Description |
| :--- | :--- | :--- |
| `prefetch_window` | `5s` | Trigger engine DB prefetch lookahead window |
| `claim_ttl` | `15s` | Short-term scheduler claim lease for due jobs |
| `dispatch_ack_timeout` | `15s` | Timeout waiting for `DispatchAck` before rollback |
| `heartbeat_interval` | `10s` | Worker heartbeat interval |
| `lease_ttl` | `30s` | Lease TTL for `dispatched` / `running` task attempts |
| `cancel_grace_period` | `10s` (`10000ms`) | Wait window between `SIGTERM` and `SIGKILL` |
| `default_log_max_bytes` | `10 MiB` | Maximum stored log bytes per attempt |
| `default_log_chunk_bytes` | `16 KiB` | Target log chunk size |
| `default_log_flush_ms` | `200ms` | Maximum log batch flush delay |
