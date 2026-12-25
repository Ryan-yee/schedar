# RFC-0003: Scheduler ↔ Worker gRPC 双向流通信协议设计

- **状态**: Draft / 待评审
- **目标版本**: `v0.1` – `v0.3`
- **相关文档**: [RFC-0001 核心架构与演进设计](./0001-architecture.md)、[RFC-0002 领域模型与 Schema](./0002-domain-and-schema.md)

---

## 1. 协议设计原则

1. **单长连接多路复用**：每台 Worker 与一台 Scheduler 维持一条持久的 gRPC 双向流（`WorkerService.Connect`），复用于注册、心跳与槽位上报、任务派发与确认、实时日志流、执行进度/结果、动态子任务孵化（MapReduce）、取消以及优雅排空。
2. **语言无关契约**：使用 `proto3`（包名 `schedar.worker.v1`）定义统一协议，使 Rust 通用 Agent 与未来社区贡献的 Go / Python / Java / Node.js SDK 共享完全一致的线上契约。
3. **控制面优先**：日志帧与控制帧在 Worker 本地使用**独立有界队列**分离处理，确保高频日志输出绝不阻塞心跳、ACK、取消与任务终态上报。
4. **传输安全**：gRPC 连接在 Metadata 中携带 `authorization: Bearer <token>`（`v0.1`）；生产推荐开启 TLS，并于 `v0.2` 支持双向 TLS（mTLS）。

---

## 2. 连接生命周期与时序图

```mermaid
sequenceDiagram
    participant W as Worker / Agent
    participant S1 as Scheduler A
    participant S2 as Scheduler B

    Note over W,S1: 1. 建连与注册
    W->>S1: Connect (stream) + Metadata: Bearer token
    W->>S1: RegisterRequest(worker_key, group, tags, executors, max_slots, active_attempt_ids)
    S1-->>W: RegisterAck(accepted=true, worker_id, scheduler_id, heartbeat=10s, lease_ttl=30s)

    Note over W,S1: 2. 正常任务派发与执行
    S1->>W: DispatchTask(attempt_id, task_instance_id, executor_type, timeout_ms, resolved_secrets)
    W-->>S1: DispatchAck(attempt_id, accepted=true)
    W-->>S1: TaskStarted(attempt_id, started_at_ms)
    loop 执行期间
        W-->>S1: LogBatch(attempt_id, seq_start, chunks[])
        W-->>S1: TaskProgress(attempt_id, percent, message)
    end
    W-->>S1: TaskCompleted(attempt_id, status=SUCCEEDED, exit_code=0, output_json)

    Note over W,S1: 3. 心跳与对账
    W->>S1: Heartbeat(used_slots, max_slots, active_attempt_ids, metrics)
    S1-->>W: HeartbeatAck(revoke_attempt_ids=[stale_or_canceled])

    Note over W,S2: 4. Scheduler A 重启 / 滚动升级（无缝领养）
    S1->>W: GoAway(reconnect_delay_ms=1000)
    W->>S2: Connect + RegisterRequest(active_attempt_ids=[running_attempt])
    S2-->>W: RegisterAck(accepted=true, revoke_attempt_ids=[invalid_attempts])

    Note over W,S2: 5. Worker 优雅停机
    W->>S2: DrainRequest(reason="SIGTERM")
    S2-->>W: DrainAck(accepted=true)
    Note over W: 等待在途任务结束并上报 TaskCompleted 后关闭流
```

---

## 3. 完整 Protobuf 定义

> 目标文件路径：`proto/schedar/worker/v1/worker.proto`

```protobuf
syntax = "proto3";

package schedar.worker.v1;

option go_package = "github.com/schedar-io/schedar/proto/schedar/worker/v1;workerv1";

service WorkerService {
  // 持久双向流：复用连接完成注册、心跳、派发、日志、取消与动态子任务
  rpc Connect(stream WorkerMessage) returns (stream SchedulerMessage);
}

// ============================================================
// 顶层信封
// ============================================================

message WorkerMessage {
  string message_id = 1;
  int64 timestamp_ms = 2;

  oneof payload {
    RegisterRequest register = 10;
    Heartbeat heartbeat = 11;
    DispatchAck dispatch_ack = 12;
    TaskStarted task_started = 13;
    TaskProgress task_progress = 14;
    LogBatch log_batch = 15;
    TaskCompleted task_completed = 16;
    SpawnSubtasks spawn_subtasks = 17;
    DrainRequest drain = 18;
  }
}

message SchedulerMessage {
  string message_id = 1;
  int64 timestamp_ms = 2;

  oneof payload {
    RegisterAck register_ack = 10;
    HeartbeatAck heartbeat_ack = 11;
    DispatchTask dispatch_task = 12;
    CancelTask cancel_task = 13;
    SpawnSubtasksAck spawn_subtasks_ack = 14;
    LogAck log_ack = 15;
    DrainAck drain_ack = 16;
    GoAway go_away = 17;
  }
}

// ============================================================
// 枚举（与 RFC-0002 数据库 CHECK 约束保持严格一致）
// ============================================================

enum TaskRole {
  TASK_ROLE_UNSPECIFIED = 0;
  TASK_ROLE_NORMAL = 1;
  TASK_ROLE_BROADCAST = 2;
  TASK_ROLE_SHARD = 3;
  TASK_ROLE_MAP_ROOT = 4;
  TASK_ROLE_MAP_SUBTASK = 5;
  TASK_ROLE_REDUCE = 6;
}

enum ExecutorType {
  EXECUTOR_TYPE_UNSPECIFIED = 0;
  EXECUTOR_TYPE_SHELL = 1;
  EXECUTOR_TYPE_HTTP = 2;
  EXECUTOR_TYPE_GRPC = 3;
  EXECUTOR_TYPE_DOCKER = 4;
  EXECUTOR_TYPE_K8S_JOB = 5;
  EXECUTOR_TYPE_SDK = 6;
}

enum TaskTerminalStatus {
  TASK_TERMINAL_STATUS_UNSPECIFIED = 0;
  TASK_TERMINAL_STATUS_SUCCEEDED = 1;
  TASK_TERMINAL_STATUS_FAILED = 2;
  TASK_TERMINAL_STATUS_CANCELED = 3;
  TASK_TERMINAL_STATUS_TIMED_OUT = 4;
}

enum DispatchRejectReason {
  DISPATCH_REJECT_REASON_UNSPECIFIED = 0;
  DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS = 1;
  DISPATCH_REJECT_REASON_DRAINING = 2;
  DISPATCH_REJECT_REASON_UNSUPPORTED_EXECUTOR = 3;
  DISPATCH_REJECT_REASON_DUPLICATE_ATTEMPT = 4;
  DISPATCH_REJECT_REASON_INTERNAL_ERROR = 5;
}

enum CancelReason {
  CANCEL_REASON_UNSPECIFIED = 0;
  CANCEL_REASON_USER_CANCELED = 1;
  CANCEL_REASON_TIMEOUT = 2;
  CANCEL_REASON_CONCURRENCY_REPLACED = 3;
  CANCEL_REASON_LEASE_LOST = 4;
  CANCEL_REASON_WORKFLOW_ABORTED = 5;
}

enum LogStream {
  LOG_STREAM_UNSPECIFIED = 0;
  LOG_STREAM_STDOUT = 1;
  LOG_STREAM_STDERR = 2;
  LOG_STREAM_SYSTEM = 3;
}

// ============================================================
// 注册、心跳与生命周期消息
// ============================================================

message ResourceMetrics {
  double cpu_usage_ratio = 1;      // 0.0 ~ 1.0
  uint64 memory_used_bytes = 2;
  uint64 memory_total_bytes = 3;
  double load_avg_1m = 4;
}

message RegisterRequest {
  string protocol_version = 1;     // 例如 "1.0"
  string worker_key = 2;           // 稳定 Worker 标识
  string worker_group = 3;         // 默认 "default"
  string hostname = 4;
  string ip_addr = 5;
  string version = 6;              // Worker 二进制/SDK 版本
  repeated string tags = 7;
  repeated ExecutorType executors = 8;
  repeated string capabilities = 9; // 例如 ["exec:shell", "exec:http", "feature:map_reduce"]
  uint32 max_slots = 10;
  uint32 used_slots = 11;
  repeated string active_attempt_ids = 12; // 重连时上报在途任务以触发领养
}

message RegisterAck {
  bool accepted = 1;
  string reject_reason = 2;
  string worker_id = 3;            // 分配/匹配的 UUIDv7
  string scheduler_id = 4;
  uint32 heartbeat_interval_ms = 5; // 默认 10000
  uint32 lease_ttl_ms = 6;          // 默认 30000
  repeated string revoke_attempt_ids = 7; // 重连校验后无效或已取消的 attempt
}

message Heartbeat {
  uint32 used_slots = 1;
  uint32 max_slots = 2;
  repeated string active_attempt_ids = 3;
  ResourceMetrics metrics = 4;
}

message HeartbeatAck {
  int64 server_time_ms = 1;
  repeated string revoke_attempt_ids = 2; // 要求 Worker 立刻终止的僵尸/已取消任务
}

message DrainRequest {
  string reason = 1;
}

message DrainAck {
  bool accepted = 1;
}

message GoAway {
  string reason = 1;
  uint32 reconnect_delay_ms = 2;   // 建议带抖动的重连等待时间
}

// ============================================================
// 任务派发、执行与取消消息
// ============================================================

message DispatchTask {
  string task_instance_id = 1;
  string execution_id = 2;
  string attempt_id = 3;           // Fencing 唯一标识
  uint32 attempt_no = 4;
  string namespace = 5;
  string node_key = 6;
  TaskRole task_role = 7;
  uint32 shard_index = 8;
  uint32 shard_total = 9;
  ExecutorType executor_type = 10;
  string executor_config_json = 11;
  string params_json = 12;
  map<string, string> resolved_secrets = 13; // 仅内存使用，严禁写入日志
  int64 timeout_ms = 14;
  string traceparent = 15;         // W3C Trace Context
  string idempotency_key = 16;     // 供业务幂等使用，默认 "{task_instance_id}:{attempt_no}"
}

message DispatchAck {
  string attempt_id = 1;
  string task_instance_id = 2;
  bool accepted = 3;
  DispatchRejectReason reason = 4;
  string detail = 5;
}

message TaskStarted {
  string attempt_id = 1;
  string task_instance_id = 2;
  int64 started_at_ms = 3;
}

message TaskProgress {
  string attempt_id = 1;
  string task_instance_id = 2;
  uint32 percent = 3;              // 0 ~ 100
  string message = 4;
}

message TaskExecutionMetrics {
  int64 duration_ms = 1;
  uint64 stdout_bytes = 2;
  uint64 stderr_bytes = 3;
  uint64 dropped_log_chunks = 4;
}

message TaskCompleted {
  string attempt_id = 1;
  string task_instance_id = 2;
  TaskTerminalStatus status = 3;
  optional int32 exit_code = 4;
  string error_code = 5;
  string error_message = 6;
  string output_json = 7;
  int64 finished_at_ms = 8;
  TaskExecutionMetrics metrics = 9;
}

message CancelTask {
  string attempt_id = 1;
  string task_instance_id = 2;
  CancelReason reason = 3;
  uint32 grace_period_ms = 4;      // 默认 10000（SIGTERM -> SIGKILL 宽限期）
}

// ============================================================
// 日志流消息
// ============================================================

message LogChunk {
  int64 seq = 1;
  LogStream stream = 2;
  int64 timestamp_ms = 3;
  bytes data = 4;
}

message LogBatch {
  string attempt_id = 1;
  int64 seq_start = 2;
  repeated LogChunk chunks = 3;
}

message LogAck {
  string attempt_id = 1;
  int64 acked_seq = 2;
}

// ============================================================
// 动态子任务孵化（MapReduce，v0.2）
// ============================================================

message SubtaskSpec {
  string node_key = 1;
  string params_json = 2;
  string executor_config_json = 3; // 可选覆写
  int32 priority = 4;
}

message SpawnSubtasks {
  string parent_task_instance_id = 1;
  string parent_attempt_id = 2;
  string batch_id = 3;             // 幂等批号，避免重试导致重复创建子任务
  repeated SubtaskSpec subtasks = 4;
}

message SpawnSubtasksAck {
  string batch_id = 1;
  bool accepted = 2;
  string error_message = 3;
  repeated string created_task_instance_ids = 4;
}
```

---

## 4. 关键语义与边界处理

### 4.1 槽位记账与拒绝语义

- Scheduler 下发 `DispatchTask` 时先在本地注册表**预扣**该 Worker 的 1 个槽位。
- 由于本地槽位视图与 Worker 真实状态间可能存在短暂竞态（例如 Worker 正在进入 `draining` 或被本地约束拒绝）：
  - 若 Worker 返回 `DispatchAck(accepted = false)`（如 `NO_AVAILABLE_SLOTS` / `DRAINING` / `UNSUPPORTED_EXECUTOR`），Scheduler 释放预扣槽位，并将 `TaskInstance` 立即回退为 `ready`、清空 `current_attempt_id` 与 `leased_worker_id`、将对应 `TaskAttempt` 标记为 `canceled`——**不消耗 `attempt_count` / 重试次数**。
  - 若在 `dispatch_ack_timeout(15s)` 内未收到 `DispatchAck`，视作派发链路异常，由 Lease Reaper 按 `lost` 语义回收处理。

### 4.2 执行超时与两阶段取消

- **双重超时保护**：Worker 在本地根据 `DispatchTask.timeout_ms` 启动定时器主动终止；Scheduler 同样以数据库租约与超时检查兜底，防止 Worker 卡死。
- **两阶段终止（Two-Stage Cancel）**：
  1. 收到 `CancelTask`（或本地超时）后，立刻向执行上下文发送温和终止信号（对于 Shell 执行器，必须向**独立进程组 `-pgid`** 发送 `SIGTERM`，避免留下孤儿孙进程）。
  2. 等待 `grace_period_ms`（默认 `10000ms`）。
  3. 若进程仍未退出，发送 `SIGKILL` 强制结束，并上报 `TaskCompleted(status = CANCELED | TIMED_OUT)`。

### 4.3 日志背压、脱敏与截断

- **合批策略**：Worker 按单块最大 `16KB` 或最大等待 `200ms` 刷新一次 `LogBatch`，避免小行高频 RPC 冲击网络与数据库。
- **Secret 脱敏**：在构建 `LogChunk` 前，Worker 使用 `Aho-Corasick` 等多模式匹配扫描当前任务的 `resolved_secrets` 明文值（含常见 Base64 编码），命中即替换为 `***REDACTED***`。
- **单任务截断**：单次 `TaskAttempt` 默认日志上限 **`10MB`**；超出后丢弃后续正文，发送一条 `LOG_STREAM_SYSTEM` 提示日志并停止上传，防止恶意或异常死循环打印打爆 Worker/Scheduler 内存或数据库磁盘。
- **队列背压隔离**：日志发送使用独立有界队列（例如每任务或全局容量限制）。当队列满时，绝不阻塞控制流（心跳、`TaskCompleted`、`CancelTask`），而是丢弃超出的增量日志并递增 `dropped_log_chunks`，在任务完成时一并汇总上报至 `TaskExecutionMetrics.dropped_log_chunks` 与 Prometheus 指标。

### 4.4 Scheduler 重连与在途任务领养

当 Scheduler A 重启、升级或发生网络闪断时：

1. Worker 按**带随机抖动的指数退避**（如 `200ms → 400ms → ... → 10s`）重连至健康节点 Scheduler B。
2. Worker 在 `RegisterRequest.active_attempt_ids` 中携带本地仍在运行的所有 `attempt_id`。
3. Scheduler B 在数据库中逐一核验这些 `attempt_id`：
   - 若满足 `task_instances.current_attempt_id == attempt_id && leased_worker_id == worker_id && status IN ('dispatched', 'running') && cancel_requested_at IS NULL`：立即将租约续期至 `NOW() + lease_ttl(30s)`，更新 `workers.connected_scheduler = scheduler_b.id`，完成**无缝领养**。
   - 若任一条件不满足（例如已被取消、已被 Reaper 判定为 `lost` 并由其他 Worker 重试）：将其放入 `RegisterAck.revoke_attempt_ids`，Worker 收到后立即本地执行两阶段取消。

### 4.5 协议版本演进与向后兼容

- 遵循 Protobuf `proto3` **增量演进规则**：禁止复用或删除已有字段编号，禁止修改字段语义与枚举数值。
- **能力协商**：新增可选特性通过 `RegisterRequest.capabilities` 宣告（如 `exec:shell`、`exec:http`、`feature:map_reduce`、`feature:log_zstd`），Scheduler 仅向具备对应能力的 Worker 派发相关特性任务。
- **平滑滚动升级**：Scheduler 下线前发送 `GoAway(reconnect_delay_ms)`，配合客户端带抖动退避重连，避免“惊群重连”冲击其余健康节点。
