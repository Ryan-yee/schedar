# RFC-0001: Schedar 核心架构与演进设计

- **状态**: Draft / 待评审
- **目标版本**: `v0.1` – `v0.3`
- **相关文档**: [RFC-0002 领域模型与 Schema](./0002-domain-and-schema.md)、[RFC-0003 Worker gRPC 协议](./0003-worker-grpc-protocol.md)

---

## 1. 背景与设计目标

当前主流开源作业与 DAG 调度系统在工程落地中普遍存在明显痛点：

- **XXL-JOB / PowerJob / DolphinScheduler**：运行时重（JVM 内存占用高）、部署依赖组件多（ZooKeeper/Registry/多角色服务），中小型团队运维成本高。
- **Airflow**：偏 Python 生态与离线批处理，常驻资源开销大，对秒级高频调度和细粒度分片支持较弱。
- **Argo Workflows**：强绑定 Kubernetes，不适用于物理机、虚拟机或混合边缘节点。

**Schedar** 选择 **“无状态 Scheduler + 关系型数据库 + 轻量 gRPC Worker/Agent”** 架构，提供一条清晰、克制、生产就绪的替代路线。

### 1.1 Goals（设计目标）

1. **单二进制开箱即用**：同一份二进制支持 `standalone`（内嵌 SQLite + Web UI 一键启动）、`server`、`worker` 与 `migrate` 子命令。
2. **低资源占用与高调度稳定性**：基于 Rust + `tokio` 异步运行时，无 GC 停顿，单机常驻 Agent 内存控制在数十 MB 量级，调度延迟与心跳判定稳定。
3. **语言无关的执行协议**：Scheduler ↔ Worker 采用标准化 Protobuf / gRPC 双向流（`schedar.worker.v1`），既内置通用 Rust Agent（Shell / HTTP / gRPC / Docker / K8s Job），也方便多语言 SDK 接入。
4. **原生多节点 HA（零额外共识组件）**：多台 Scheduler 节点完全无状态，生产环境仅依赖 PostgreSQL（`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`）实现防重触发、任务抢占、跨节点控制通知与水平扩展。
5. **生产级可靠性、安全与可观测性**：内置 `attempt_id` Fencing、租约故障转移、优雅停机、Secret 信封加密、日志脱敏、OpenTelemetry 链路追踪与 Prometheus 指标。

### 1.2 Non-Goals（明确不做的事）

1. **不做资源调度器**：不负责 CPU/GPU/内存装箱、抢占与亲和性调度（重型容器作业直接提交给 Kubernetes / Slurm 等外部编排器）。
2. **不做持久化代码重放引擎（Durable Execution）**：不实现类似 Temporal / Restate 的事件溯源与确定性代码重放；状态边界严格停留在 `Execution` / `TaskInstance` / `TaskAttempt` 粒度。
3. **不做 10 万+ QPS 亚毫秒延迟消息队列**：不以内存队列中间件（如 Asynq / BullMQ / Kafka）的吞吐指标为优化目标，重点保障秒级～天级作业调度的强持久性、可观测性与编排正确性。

---

## 2. 整体系统架构

```text
                ┌────────────────────────────────────────────────────┐
                │        Web UI (rust-embed) / REST API / CLI        │
                │         axum + utoipa (OpenAPI) + SSE Logs         │
                └─────────────────────────┬──────────────────────────┘
                                          │ HTTP/HTTPS
        ┌─────────────────────────────────▼─────────────────────────────────┐
        │                  Stateless Scheduler Cluster                      │
        │  ┌────────────────┐  ┌──────────────┐  ┌───────────────────────┐  │
        │  │ Trigger Engine │  │  Dispatcher  │  │ Lease Reaper & Retry  │  │
        │  │  (DelayQueue)  │  │ (Local Push) │  │   + Misfire Checker   │  │
        │  └────────────────┘  └──────┬───────┘  └───────────────────────┘  │
        │  ┌────────────────┐         │          ┌───────────────────────┐  │
        │  │ DAG Evaluator  │         │          │   Log & Control Hub   │  │
        │  │ (Fan-in/Skip)  │         │          │ (Cancel / Log Stream) │  │
        │  └────────────────┘         │          └───────────────────────┘  │
        └─────────┬───────────────────┼───────────────────────────┬─────────┘
                  │                   │ gRPC Bidi Stream          │
                  │ SQL / SKIP LOCKED │ (tonic, TLS/mTLS)         │ LISTEN/NOTIFY
                  │ BEGIN IMMEDIATE   │                           │
     ┌────────────▼───────────┐       ▼                           │
     │     Storage Layer      │  ┌──────────────────────────────┐ │
     │  (schedar-storage)     │  │      Worker / Agent Pool     │ │
     │ • PostgreSQL (生产 HA) │  │ • 通用 Rust Agent:           │ │
     │ • SQLite (单机零依赖)   │  │   Shell / HTTP / gRPC        │ │
     │                        │  │   Docker / K8s Job (v0.3)    │ │
     │                        │  │ • 多语言 SDK (v0.3+)          │ │
     └────────────────────────┘  └──────────────────────────────┘
```

### 2.1 存储层双后端策略

- 抽象 `Storage` trait，统一屏蔽 PostgreSQL 与 SQLite 的差异。
- 生产环境使用 **PostgreSQL**（支持 `FOR UPDATE SKIP LOCKED`、部分索引、`LISTEN/NOTIFY` 与多 Scheduler 无冲突扩展）。
- 单机开发/轻量部署使用 **SQLite**（`WAL` 模式 + `BEGIN IMMEDIATE` 事务锁 + 进程内 `tokio::sync::Notify`）。
- 两套 SQL migration 独立维护（`migrations/postgres/`、`migrations/sqlite/`），详见 [RFC-0002](./0002-domain-and-schema.md)。

---

## 3. 调度与执行核心流程（端到端）

### 3.1 两级触发：预加载认领 + 内存时间轮

为兼顾**毫秒级触发精度**、**数据库低负载**与**多 Scheduler 防重**，Trigger Engine 采用两阶段机制：

1. **Prefetch Claim（预加载认领）**：
   - Scheduler 周期性（如每秒）查询 `next_fire_at <= NOW() + prefetch_window(5s)` 且未暂停、未被有效认领（`claim_until IS NULL OR claim_until < NOW()`）的 `Job` / `Workflow`。
   - 使用 `FOR UPDATE SKIP LOCKED` 批量写入 `claim_owner = scheduler_id` 与 `claim_until = NOW() + claim_ttl(15s)`。
   - 认领成功后放入本机 `tokio_util::time::DelayQueue`（内存时间轮），同时记录 `next_fire_at` 版本用于防抖与重调度。
2. **Atomic Fire Transaction（原子触发事务）**：
   - 到点后开启数据库事务，再次校验该记录的 `enabled = true` 与 `next_fire_at` 未被其他操作修改。
   - **Misfire 处理**：若当前时间明显晚于应触发时间（超过 `misfire_grace_ms`），按 `misfire_policy` 执行：
     - `ignore`：跳过错过的触发点，直接推进至未来最近一次有效时间。
     - `fire_once`：合并所有错过窗口，仅立即补触发一次（以最近或最早错过槽位为准，记录 `scheduled_time`）。
     - `fire_all`：逐个补齐错过的槽位，但受 `max_misfire_catchup`（默认 `100`）上限保护，防止长时间停机后雪崩补跑。
   - **并发策略（`concurrency_policy`）**：检查同一 `(target_kind, target_id)` 是否存在未结束的 `Execution`（`pending`/`running`/`canceling`）：
     - `allow`：直接并发创建新实例。
     - `forbid`：放弃本次触发（记录跳过指标或日志），仍推进 `next_fire_at`。
     - `replace`：将旧实例置为 `canceling` 并标记其运行中任务 `cancel_requested_at`（通过控制通道通知取消），同时创建新实例。
     - `queue`：创建新实例但置为 `pending` / 初始任务暂不派发（或按排队约束串行释放），待前一实例终态后激活。
   - **幂等插入**：写入 `executions` 表时依赖部分唯一索引 `ux_executions_schedule_slot`（`(target_kind, target_id, scheduled_time) WHERE trigger_kind = 'schedule'`）配合 `ON CONFLICT DO NOTHING`，保证极端并发或认领超时下**同一计划槽位最多触发一次**。
   - **初始任务生成**：写入初始 `TaskInstance`（单 Job 直接生成；Workflow 生成 DAG 节点，无上游依赖的节点置为 `ready`，其余置为 `blocked`）。
   - **推进 `next_fire_at` 与 DST 处理**：使用 `croner` + `chrono-tz` 按任务显式时区计算下一次触发时间，并清空 `claim_owner`/`claim_until`。
     - 夏令时**不存在时间（Spring Forward）**：遵循 `croner` 语义跳过该不存在时刻（或顺延至下一个有效匹配时刻），不产生非法时间。
     - 夏令时**重复时间（Fall Back）**：同一本地墙钟时间只触发一次（取首次出现的 UTC offset 对应时刻），避免重复执行。
   - 事务提交后广播任务就绪通知（PG `NOTIFY schedar_task_ready` / SQLite `tokio::sync::Notify`）。

### 3.2 Push-First 零跳本地流派发与背压

Scheduler 之间**不做 RPC 任务转发**，每个 Scheduler 只派发给自己直连的 Worker：

1. **本地 Worker 注册表**：每台 Scheduler 在内存中维护本机已连接的 Worker 句柄，包含 `worker_id`、`worker_group`、`tags`、`executors`、`max_slots`、`used_slots`（本地保留扣减值）、`available_slots` 与 `draining` 状态。
2. **本地能力感知认领**：Dispatcher 仅在存在 `available_slots > 0` 的本地 Worker 时触发认领循环，按本地 Worker 可承接的 `(worker_group, executor_type, tags)` 与 `pinned_worker_id` 约束，使用 `FOR UPDATE SKIP LOCKED` 批量认领 `status = 'ready'` 的 `TaskInstance`，认领上限严格不超过当前本地空闲槽位总数。
3. **创建 Attempt 与下发**：在同一事务内为每个认领到的任务插入 `TaskAttempt(status = 'dispatched')`，更新 `TaskInstance` 的 `status = 'dispatched'`、`current_attempt_id`、`leased_worker_id` 与较短的 `lease_expires_at = NOW() + dispatch_ack_timeout(15s)`。事务提交后，立即在本地 gRPC 流上推送 `DispatchTask`。
4. **唤醒与兜底**：通过 PostgreSQL `LISTEN/NOTIFY`（`schedar_task_ready`）实现低延迟唤醒，辅以 `500ms`～`1s` 的随机抖动兜底轮询，防止通知丢失或新 Worker 刚连入时任务滞留。
5. **槽位竞争回滚**：若 `DispatchTask` 到达 Worker 时槽位已满，Worker 返回 `DispatchAck(accepted = false, reason = NO_AVAILABLE_SLOTS)`，Scheduler 立即将该 `TaskInstance` 回退为 `ready` 且**不消耗重试次数**（详见 [RFC-0003](./0003-worker-grpc-protocol.md)）。

### 3.3 租约、心跳与 Fencing（`attempt_id`）

- **心跳续租**：Worker 每 `heartbeat_interval(10s)` 发送一次 `Heartbeat`，携带 `active_attempt_ids` 与槽位/资源指标。Scheduler 批量将对应 `TaskInstance` 与 `TaskAttempt` 的 `lease_expires_at` 续期至 `NOW() + lease_ttl(30s)`。
- **Lease Reaper**：后台 Reaper 周期性扫描 `status IN ('dispatched', 'running') AND lease_expires_at < NOW()` 的记录：
  - 将对应 `TaskAttempt` 标记为 `lost`；
  - 检查 `TaskInstance` 是否仍有重试预算（且未请求取消）：若有则按退避策略转入 `retry_wait`（到期由 Reaper 提升回 `ready`），否则置为 `failed`（或超时置为 `timed_out`）并触发 DAG 下游状态更新。
- **Fencing 防脑裂**：
  - 每次派发生成唯一 `attempt_id`；
  - `TaskStarted`、`TaskProgress`、`TaskCompleted` 等状态变更 SQL 均强制携带 `WHERE id = $task_instance_id AND current_attempt_id = $attempt_id`；
  - 若某失联后恢复的 Worker 上报了旧 `attempt_id` 的结果，更新影响行数为 0，Scheduler 拒绝写入并在响应/心跳中下发 `CancelTask(reason = LEASE_LOST)`，要求 Worker 终止僵尸执行。

### 3.4 跨 Scheduler 取消与实时日志流

- **取消（Database-First + Notify 加速）**：
  1. API 收到取消请求后，先在数据库将目标 `Execution` 置为 `canceling`、目标 `TaskInstance` 写入 `cancel_requested_at = NOW()`（尚未派发的直接置为 `canceled`）。
  2. 提交后发送 PG `NOTIFY schedar_control`（包含 `execution_id` / `task_instance_id` / `attempt_id` / `reason`）。
  3. 持有对应 Worker gRPC 流的 Scheduler 收到通知后，在 `<10ms` 内推送 `CancelTask` 帧。
  4. 若通知丢失或网络抖动，下一次 `Heartbeat` 的对账逻辑会检测到 `cancel_requested_at IS NOT NULL`，通过 `HeartbeatAck.revoke_attempt_ids` 兜底取消。
- **实时日志（无粘性会话 SSE）**：
  1. Worker 将 stdout/stderr/system 输出按批次（如 `16KB` 或 `200ms`）封装为 `LogBatch` 上报。
  2. 接入该 Worker 的 Scheduler 持久化写入 `task_log_chunks` 表，并发送 PG `NOTIFY schedar_log:<attempt_id>`。
  3. 任意一台 Scheduler 均可响应前端的 SSE 日志订阅请求：先补拉历史 `seq`，再订阅对应通知实时推送增量日志，无需负载均衡粘性会话。

---

## 4. 高可用、故障场景与优雅停机

### 4.1 故障矩阵

| 故障场景 | 影响与检测方式 | 恢复机制 | 数据/执行语义 |
| :--- | :--- | :--- | :--- |
| **Scheduler 在时间轮预加载期间崩溃** | `claim_until(15s)` 过期 | 其他 Scheduler 重新认领并放入自身 `DelayQueue`；若已过点则进入 Misfire 策略 | 唯一索引保证不重复触发 |
| **Scheduler 崩溃且持有活跃 Worker 长连接** | Worker 检测到流断开，按带抖动指数退避重连至存活 Scheduler | 重连时 `RegisterRequest.active_attempt_ids` 上报在途任务；新 Scheduler 核验数据库后**无缝领养租约**，任务不中断 | 只要重连耗时 `< lease_ttl(30s)`，执行零中断 |
| **Worker 崩溃 / OOM / 宿主机宕机** | 心跳中断，`lease_expires_at(30s)` 超时 | Lease Reaper 标记旧 Attempt 为 `lost`，按重试策略转入 `retry_wait` 并重新派发给健康 Worker | At-least-once（由 `idempotency_key` 保护业务幂等） |
| **网络分区（Worker 孤立但仍在跑任务）** | Worker 无法续租；旧租约过期后任务被其他 Worker 接管 | 分区恢复后旧 Worker 上报结果被 `current_attempt_id` Fencing 拒绝，并收到 `CancelTask(LEASE_LOST)` | 调度状态单调一致，杜绝双终态 |
| **PostgreSQL 短暂断连/主从切换** | 数据库查询/续租失败 | Scheduler 暂停新认领与触发并指数退避重连；Worker 本地保留在途任务与有限日志缓冲；DB 恢复后自动续流与对账 | 短于 `lease_ttl` 内通常无故障转移 |

### 4.2 优雅停机（Graceful Shutdown）

- **Scheduler 收到 `SIGTERM`**：
  1. 停止接收新的 Trigger Prefetch 认领与 Task Dispatch 认领；
  2. 将 `scheduler_nodes` 状态置为 `draining`，从 HTTP 探针（`/readyz`）摘除流量；
  3. 主动释放仍停留在内存 `DelayQueue` 中未触发计划的 `claim_owner`/`claim_until`，加速其他节点接管；
  4. 向已连接 Worker 发送 `GoAway(reconnect_delay_ms)`，引导 Worker 平滑重连至其他健康 Scheduler（不杀正在运行的任务）；
  5. 等待短暂排空窗口（如 `5s`）处理在途控制帧与日志落库后退出。
- **Worker 收到 `SIGTERM`**：
  1. 发送 `Drain` 消息，Scheduler 立即将该 Worker 标记为 `draining` 并停止向其派发新任务；
  2. 等待本地在途任务完成（受 `shutdown_grace_period` 配置限制，如 `30s`），正常上报 `TaskCompleted` 与最后一批日志；
  3. 若超时仍有未完成任务，对子进程执行两阶段取消（`SIGTERM` → `SIGKILL`），上报结果或由租约机制回收后退出。

---

## 5. 安全、多租户与可观测性

### 5.1 安全与多租户

- **Namespace 隔离**：所有 `Job`、`Workflow`、`Execution`、`Secret` 均归属唯一 `Namespace`；Worker 可按 `worker_group` 与绑定范围隔离。
- **RBAC（v0.2）**：面向控制面 API 与 UI 提供 `viewer`（只读/查看日志）、`operator`（手动触发/取消/重跑/补数）、`admin`（任务编排/Secret/Namespace/Worker 令牌管理）三级角色。
- **Worker 认证**：
  - `v0.1`：gRPC Metadata 携带 `authorization: Bearer <token>`，支持按组吊销与轮换，推荐生产前置 TLS。
  - `v0.2`：支持双向 TLS（mTLS）证书认证。
- **Secret 信封加密（v0.2）**：
  - Secret 使用主密钥（KMS / 环境变量注入）对随机 DEK 进行信封加密，密文以 **AES-256-GCM** 存储于 `secrets` 表。
  - 仅在派发瞬间于 Scheduler 内存中解密注入 `DispatchTask.resolved_secrets`，经 TLS 下发至 Worker。
  - Worker 在上报日志前执行精确值与常见编码（Base64）脱敏，替换为 `***REDACTED***`，并严禁在数据库、错误栈或监控指标中回显明文。

### 5.2 可观测性

- **结构化日志与链路追踪**：基于 `tracing` 输出 JSON/文本日志；触发生成 `Execution` 时创建根 Span，并将 W3C `traceparent` 随 `DispatchTask` 传递给 Worker，串联 `触发 → 派发 → Worker 执行 → 完成` 全链路 OpenTelemetry Trace。
- **Prometheus 指标（`/metrics`）**：
  - `schedar_schedule_lag_seconds`（Histogram）：`actual_fire_at - scheduled_time` 触发延迟
  - `schedar_dispatch_latency_seconds`（Histogram）：`dispatched_at - ready_at` 派发等待耗时
  - `schedar_executions_total`（Counter，标签：`namespace`, `target_kind`, `status`）
  - `schedar_task_attempts_total`（Counter，标签：`executor_type`, `status`）
  - `schedar_lease_failovers_total`（Counter）：租约超时故障转移次数
  - `schedar_worker_slots_total` / `schedar_worker_slots_used`（Gauge，标签：`worker_group`, `worker_id`）
  - `schedar_connected_workers`（Gauge）
  - `schedar_log_dropped_chunks_total`（Counter）：日志队列饱和丢弃计数

---

## 6. Rust 技术栈与 Workspace Crate 划分

### 6.1 核心依赖选型

| 领域 | 选型 | 说明 |
| :--- | :--- | :--- |
| 异步运行时 / 时间轮 | `tokio` + `tokio-util` | `DelayQueue` 用于两级触发内存时间轮 |
| gRPC / Protobuf | `tonic` + `prost` | Scheduler ↔ Worker 双向流协议 |
| HTTP / OpenAPI / UI | `axum` + `utoipa` + `rust-embed` | REST API、自动 OpenAPI 文档、单二进制内嵌静态 UI |
| 存储层 | `sqlx` | 支持 PostgreSQL 与 SQLite 双后端 |
| Cron / 时区 | `croner` + `chrono` + `chrono-tz` | 支持秒级 Cron、命名时区与 DST 处理 |
| 可观测性 | `tracing` + `tracing-opentelemetry` + `metrics-exporter-prometheus` | 结构化日志、分布式追踪与指标暴露 |
| ID / 加密 | `uuid` (v7) + `aes-gcm` | 有序主键生成与 Secret 加密 |

### 6.2 Workspace 结构

```text
schedar/
├── proto/schedar/worker/v1/worker.proto   # 独立语言无关 Protobuf 契约
├── migrations/
│   ├── postgres/                          # PostgreSQL 增量迁移
│   └── sqlite/                            # SQLite 增量迁移
├── crates/
│   ├── schedar-core/                      # 领域模型、状态机、Cron/DST 计算、DAG 拓扑校验
│   ├── schedar-proto/                     # tonic/prost 生成代码与协议转换辅助
│   ├── schedar-storage/                   # Storage trait、postgres/sqlite 实现、热路径 SQL
│   ├── schedar-scheduler/                 # Trigger Engine、Dispatcher、Reaper、DAG Evaluator、Hub
│   ├── schedar-api/                       # axum REST API、OpenAPI、SSE 日志流、Auth/RBAC、UI 嵌入
│   ├── schedar-worker/                    # Agent 运行时、本地槽位管理、执行器(Shell/HTTP/gRPC/Docker/K8s)、日志脱敏
│   ├── schedar-cli/                       # 命令行管理工具（任务触发、状态查询、日志 tail、Worker 管理）
│   └── schedar/                           # 统一入口二进制（server / worker / standalone / migrate）
├── ui/                                    # 前端工程（构建产物嵌入 schedar-api）
└── docs/                                  # RFC 与运维文档
```

---

## 7. 分阶段里程碑边界

| 能力维度 | `v0.1`（稳健内核与单二进制闭环） | `v0.2`（生产 HA 与分布式执行） | `v0.3`（DAG 编排与多语言生态） |
| :--- | :--- | :--- | :--- |
| **部署模式** | 单二进制 `standalone`（SQLite）、基础 `server`/`worker`（PG） | 多 Scheduler 无状态水平扩展、PG `LISTEN/NOTIFY` 全链路、平滑滚动升级 | Helm Chart、云原生最佳实践 |
| **触发与并发** | Cron（含时区/DST）、一次性定时、手动触发；基础 `allow`/`forbid` | 完整 Misfire（`ignore`/`fire_once`/`fire_all`）与 `replace`/`queue` 策略 | 补数（Backfill）、跨工作流事件触发 |
| **执行器** | `shell`、`http` | `grpc` | `docker`、`k8s_job`、`sdk`（Go/Python/Rust 轻 SDK） |
| **分发模式** | `normal`（单机执行） | `broadcast`、`shard`（静态分片）、`map_root`/`map_subtask`/`reduce`（动态 MapReduce） | DAG 节点级别混合路由模式 |
| **工作流** | 统一 `Execution → TaskInstance` 数据模型（单节点） | 基础前置检查 | 完整 `Workflow` / `WorkflowVersion` DAG 编排、条件分支、参数传递、失败节点断点重跑 |
| **安全与治理** | Bearer Token 认证、基础 Namespace | mTLS、RBAC、AES-256-GCM Secret 信封加密、审计日志、Webhook/飞书/Slack 告警 | SSO / OIDC 集成 |
| **日志与可观测** | 实时 SSE 日志流、DB 分块存储、基础 `/metrics` 与 `/healthz` | 对象存储（S3）归档、OpenTelemetry 全链路追踪、日志脱敏与截断告警 | 日志全文检索与保留策略 UI |
