# RFC-0002: 领域模型、状态机与数据库 Schema 设计

- **状态**: Draft / 待评审
- **目标版本**: `v0.1` – `v0.3`
- **相关文档**: [RFC-0001 核心架构与演进设计](./0001-architecture.md)、[RFC-0003 Worker gRPC 协议](./0003-worker-grpc-protocol.md)

---

## 1. 核心领域实体与 ER 关系

Schedar 的关键建模原则是**“定义分离、执行统一”**：`Job`（单任务）与 `Workflow`（DAG 工作流）在配置层分离，但在触发后均映射为统一的 **`Execution → TaskInstance → TaskAttempt`** 执行管线。这样 `v0.1` 实现单任务闭环后，`v0.2` 扩展分片/MapReduce 与 `v0.3` 扩展 DAG 无需重写调度内核。

```mermaid
erDiagram
    namespaces ||--o{ jobs : owns
    namespaces ||--o{ workflows : owns
    namespaces ||--o{ executions : scopes
    namespaces ||--o{ secrets : stores
    workflows ||--o{ workflow_versions : versions
    executions ||--o{ task_instances : contains
    executions ||--o{ executions : reruns_from
    task_instances ||--o{ task_instances : spawns_parent
    task_instances ||--o{ task_attempts : retries
    task_attempts ||--o{ task_log_chunks : emits
    workers ||--o{ task_attempts : executes
    scheduler_nodes ||--o{ jobs : claims
    scheduler_nodes ||--o{ workflows : claims
```

### 1.1 主键与时间约定

- **主键**：全部核心实体统一使用 **UUIDv7**（应用层生成），兼具全局唯一性与时间单调递增性。
- **时间精度**：统一使用 **UTC**；PostgreSQL 存储为 `TIMESTAMPTZ`，SQLite 存储为 `INTEGER`（Unix Epoch 毫秒）。

### 1.2 双后端类型映射（`schedar-storage`）

`migrations/postgres/` 与 `migrations/sqlite/` 独立维护，类型映射约定如下：

| 逻辑类型 | PostgreSQL | SQLite | 说明 |
| :--- | :--- | :--- | :--- |
| ID / UUIDv7 | `UUID` | `TEXT` | SQLite 存储标准 36 字符小写连字符格式 |
| 时间戳 | `TIMESTAMPTZ` | `INTEGER` | SQLite 存储 Unix Epoch 毫秒（`i64`） |
| 结构化配置 / JSON | `JSONB` | `TEXT` | SQLite 存储紧凑 JSON 字符串，应用层校验 |
| 字符串列表（tags 等） | `TEXT[]` | `TEXT` | SQLite 存储 JSON 字符串数组（如 `["gpu","zone-a"]`） |
| 二进制（密文 / 日志块） | `BYTEA` | `BLOB` | 原样二进制存储 |
| 布尔值 | `BOOLEAN` | `INTEGER` | SQLite 使用 `0` / `1` |

---

## 2. 核心状态机设计

### 2.1 统一枚举定义

| 枚举 | 允许值 |
| :--- | :--- |
| `target_kind` | `job`, `workflow` |
| `trigger_kind` | `schedule`, `manual`, `backfill`, `api`, `rerun` |
| `schedule_kind` | `cron`, `once`, `none` |
| `misfire_policy` | `ignore`, `fire_once`, `fire_all` |
| `concurrency_policy` | `allow`, `forbid`, `replace`, `queue` |
| `dispatch_mode` | `normal`, `broadcast`, `shard`, `map_reduce` |
| `task_role` | `normal`, `broadcast`, `shard`, `map_root`, `map_subtask`, `reduce` |
| `executor_type` | `shell`, `http`, `grpc`, `docker`, `k8s_job`, `sdk` |

### 2.2 `Execution` 状态机

允许状态：`pending`, `running`, `canceling`, `succeeded`, `failed`, `canceled`, `timed_out`, `skipped`。

```mermaid
stateDiagram-v2
    [*] --> pending : 触发创建（含 queue 等待 / 初始化）
    pending --> running : 首个任务进入 ready 或被激活
    pending --> skipped : 策略跳过（如 concurrency=forbid）
    pending --> canceled : 启动前被取消
    running --> canceling : 用户取消 / concurrency=replace / 失败中止策略
    running --> succeeded : 所有必需任务进入 succeeded 或 skipped
    running --> failed : 存在终态 failed 任务且无剩余活跃任务
    running --> timed_out : 执行整体超时且收尾完成
    canceling --> canceled : 所有子任务到达终态
    canceling --> failed : 若全部结束前需保留故障语义（可选审计）
    succeeded --> [*]
    failed --> [*]
    canceled --> [*]
    timed_out --> [*]
    skipped --> [*]
```

- 终态集合：`succeeded`, `failed`, `canceled`, `timed_out`, `skipped`。一旦进入终态不可逆转。
- `concurrency_policy = 'queue'` 时，新实例停留在 `pending`，待前一实例进入终态后再将其初始任务由 `blocked` 置为 `ready` 并转入 `running`。

### 2.3 `TaskInstance` 状态机

允许状态：`blocked`, `ready`, `dispatched`, `running`, `retry_wait`, `succeeded`, `failed`, `canceled`, `timed_out`, `skipped`。

```mermaid
stateDiagram-v2
    [*] --> ready : 无未满足前置依赖
    [*] --> blocked : 存在 DAG 上游依赖 / queue 排队 / Reduce 等待分片
    blocked --> ready : 所有依赖满足条件 / 排队释放
    blocked --> skipped : 上游分支条件不满足 / 依赖失败传播跳过
    blocked --> canceled : 所属 Execution 被取消
    ready --> dispatched : Dispatcher 认领并创建 TaskAttempt
    ready --> canceled : 取消请求（未派发直接取消）
    dispatched --> ready : Worker 拒绝接收（NO_AVAILABLE_SLOTS，不扣重试次数）
    dispatched --> running : Worker 上报 TaskStarted
    dispatched --> retry_wait : 派发 ACK 超时/租约丢失且有重试预算
    dispatched --> failed : 派发超时/租约丢失且无重试预算
    dispatched --> canceled : 取消完成
    running --> succeeded : TaskCompleted(SUCCEEDED)
    running --> retry_wait : 失败或租约丢失且 attempt_count < max_attempts
    running --> failed : 失败或租约丢失且无重试预算
    running --> timed_out : TaskCompleted(TIMED_OUT) 或超时回收
    running --> canceled : TaskCompleted(CANCELED)
    retry_wait --> ready : 到达 retry_ready_at（由 Reaper 提升）
    retry_wait --> canceled : 等待重试期间收到取消
    succeeded --> [*]
    failed --> [*]
    canceled --> [*]
    timed_out --> [*]
    skipped --> [*]
```

**关键状态不变量**：
1. 任何来自 Worker 的状态推进（`TaskStarted` / `TaskProgress` / `TaskCompleted`）**必须匹配** `current_attempt_id = $attempt_id`。
2. `cancel_requested_at` 是独立的单调意图标志；一旦写入，任务不得再因重试转入 `retry_wait`，且 Lease Reaper / 心跳对账均优先收敛为 `canceled`。
3. `DispatchAck(accepted = false)` 视为派发冲突而非执行失败：回滚 `ready`、清空 `current_attempt_id` 与 `leased_worker_id`、将对应 `TaskAttempt` 置为 `canceled`（不计入 `max_attempts`）。

### 2.4 `TaskAttempt` 状态机

允许状态：`dispatched`, `running`, `succeeded`, `failed`, `timed_out`, `canceled`, `lost`。

```mermaid
stateDiagram-v2
    [*] --> dispatched
    dispatched --> running : TaskStarted
    dispatched --> canceled : Dispatch 拒绝或派发前取消
    dispatched --> lost : ACK 超时 / Worker 失联
    running --> succeeded : TaskCompleted(SUCCEEDED)
    running --> failed : TaskCompleted(FAILED)
    running --> timed_out : TaskCompleted(TIMED_OUT)
    running --> canceled : TaskCompleted(CANCELED)
    running --> lost : 租约过期（Worker 崩溃/网络分区）
    succeeded --> [*]
    failed --> [*]
    timed_out --> [*]
    canceled --> [*]
    lost --> [*]
```

### 2.5 Broadcast / 静态分片 / MapReduce / DAG 展开规则

所有分发模式均展开为 `task_instances` 行，通过 `task_role`、`parent_task_id`、`shard_index`、`shard_total` 与 `pinned_worker_id` 表达结构：

| 模式 | 展开规则 |
| :--- | :--- |
| **`normal`** | 创建 1 条 `task_role = 'normal'`，`shard_index = 0`，`shard_total = 1`。 |
| **`broadcast`** | 触发时查询匹配 `(target_group, target_tags)` 的在线健康 Worker 列表（数量为 `N`）；为每个 Worker 创建 1 条 `task_role = 'broadcast'`、`pinned_worker_id = worker.id`、`shard_index = 0..N-1`、`shard_total = N`。若无在线 Worker，直接创建 1 条失败或等待策略任务并记录告警。 |
| **`shard`（静态分片）** | 按配置的 `shard_total = N` 创建 `N` 条 `task_role = 'shard'`、`shard_index = 0..N-1`、`shard_total = N`，不绑定 `pinned_worker_id`，由集群空闲 Worker 抢占执行；任意单分片失败仅重试该分片。 |
| **`map_reduce`（动态分片）** | 先创建 1 条 `map_root`（`ready`）与 1 条可选的 `reduce`（`blocked`，`parent_task_id = map_root.id`）。`map_root` 运行期间通过 gRPC `SpawnSubtasks` 批量创建 `map_subtask` 行（`parent_task_id = map_root.id`，带 `spawn_batch_id` 保证幂等）。全部 `map_subtask` 到达终态且满足汇聚条件后，激活 `reduce` 为 `ready`，并将各子任务摘要/输出引用作为输入参数注入。 |
| **`workflow`（DAG）** | 触发时锁定 `workflow_version` 快照（不可变），按节点定义批量写入 `task_instances`（`node_key` 唯一）；入度为 0 的节点置为 `ready`，其余置为 `blocked`。 |

**DAG Fan-in 并发安全与 `skipped` 传播**：
- 任意 `TaskInstance` 进入终态时，Scheduler 在同一事务内执行 `SELECT id FROM executions WHERE id = $execution_id FOR UPDATE`，以**Execution 行锁**串行化该工作流的下游扇入（Fan-in）评估，消除两个上游节点同时完成时重复激活或漏算下游节点的竞态。
- 评估下游节点时，检查其所有入边的触发条件（`on_success` / `on_failure` / `always` / `expr`）：
  - 若所有前置节点均达终态且至少一条必需边条件不满足（分支不可达），直接将该下游节点置为 `skipped`，并继续递归评估其后续节点（`skipped` 传播）。
  - 若全部前置条件满足，将节点置为 `ready` 并触发 `schedar_task_ready` 通知。

**断点重跑（Rerun from Failed Node）**：
- 基于原 `execution_id` 创建新的 `Execution`，写入 `parent_execution_id` 与 `trigger_kind = 'rerun'`，沿用原 `workflow_version`。
- 原实例中状态为 `succeeded` 的节点直接复制其结果快照并置为 `skipped`（或保留已完成引用标记复用，不重新派发）；失败/未运行节点及其受影响下游重置为 `ready`/`blocked` 重新执行。

---

## 3. PostgreSQL 完整表结构 DDL（主力生产后端）

> 文件位置：`migrations/postgres/0001_init.sql`（核心表）与后续 `v0.2` 迁移脚本（下文中一并给出完整定义以便统一评审）。

```sql
-- 1. 命名空间
CREATE TABLE namespaces (
    id              UUID PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. 单任务定义（Job）
CREATE TABLE jobs (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,

    -- 调度规则
    schedule_kind           TEXT NOT NULL CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  TIMESTAMPTZ,
    next_fire_at            TIMESTAMPTZ,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INT NOT NULL DEFAULT 60000,
    max_misfire_catchup     INT NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    -- 执行与路由定义
    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         JSONB NOT NULL DEFAULT '{}'::jsonb,
    default_params          JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs             TEXT[] NOT NULL DEFAULT '{}',
    dispatch_mode           TEXT NOT NULL DEFAULT 'normal'
                                CHECK (dispatch_mode IN ('normal', 'broadcast', 'shard', 'map_reduce')),
    shard_total             INT NOT NULL DEFAULT 1 CHECK (shard_total >= 1),
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT[] NOT NULL DEFAULT '{}',
    priority                INT NOT NULL DEFAULT 0,
    timeout_ms              BIGINT NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0),
    max_attempts            INT NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
    retry_backoff_ms        BIGINT NOT NULL DEFAULT 10000 CHECK (retry_backoff_ms >= 0),
    retry_backoff_factor    DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    BIGINT NOT NULL DEFAULT 300000,

    -- Trigger Prefetch 认领租约
    claim_owner             TEXT,
    claim_until             TIMESTAMPTZ,
    last_fired_at           TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_jobs_due
    ON jobs (next_fire_at ASC)
    WHERE enabled = TRUE AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

-- 3. 工作流定义（Workflow）与不可变版本快照（WorkflowVersion）
CREATE TABLE workflows (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    name                    TEXT NOT NULL,
    description             TEXT NOT NULL DEFAULT '',
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,
    active_version          INT NOT NULL DEFAULT 1,

    schedule_kind           TEXT NOT NULL DEFAULT 'none'
                                CHECK (schedule_kind IN ('cron', 'once', 'none')),
    cron_expr               TEXT,
    timezone                TEXT NOT NULL DEFAULT 'UTC',
    run_at                  TIMESTAMPTZ,
    next_fire_at            TIMESTAMPTZ,
    misfire_policy          TEXT NOT NULL DEFAULT 'fire_once'
                                CHECK (misfire_policy IN ('ignore', 'fire_once', 'fire_all')),
    misfire_grace_ms        INT NOT NULL DEFAULT 60000,
    max_misfire_catchup     INT NOT NULL DEFAULT 100,
    concurrency_policy      TEXT NOT NULL DEFAULT 'allow'
                                CHECK (concurrency_policy IN ('allow', 'forbid', 'replace', 'queue')),

    claim_owner             TEXT,
    claim_until             TIMESTAMPTZ,
    last_fired_at           TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_workflows_due
    ON workflows (next_fire_at ASC)
    WHERE enabled = TRUE AND schedule_kind IN ('cron', 'once') AND next_fire_at IS NOT NULL;

CREATE TABLE workflow_versions (
    id              UUID PRIMARY KEY,
    workflow_id     UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    version         INT NOT NULL,
    dag_json        JSONB NOT NULL,      -- nodes + edges 完整拓扑与默认配置快照
    checksum        TEXT NOT NULL,       -- SHA-256 防止重复版本膨胀
    created_by      TEXT NOT NULL DEFAULT 'system',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (workflow_id, version)
);

-- 4. 统一执行实例（Execution）
-- 使用 (target_kind, target_id) 统一引用 job 或 workflow，避免唯一索引出现可空外键列
CREATE TABLE executions (
    id                      UUID PRIMARY KEY,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    target_kind             TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id               UUID NOT NULL,
    workflow_version        INT,         -- target_kind = 'workflow' 时必填
    parent_execution_id     UUID REFERENCES executions(id), -- rerun 关联原实例
    trigger_kind            TEXT NOT NULL
                                CHECK (trigger_kind IN ('schedule', 'manual', 'backfill', 'api', 'rerun')),
    scheduled_time          TIMESTAMPTZ, -- schedule/backfill 时必填
    status                  TEXT NOT NULL
                                CHECK (status IN ('pending', 'running', 'canceling', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    params_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
    context_json            JSONB NOT NULL DEFAULT '{}'::jsonb, -- DAG 节点输出共享上下文
    timeout_ms              BIGINT,
    traceparent             TEXT,
    error_message           TEXT,
    cancel_requested_at     TIMESTAMPTZ,
    started_at              TIMESTAMPTZ,
    finished_at             TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (
        (target_kind = 'job' AND workflow_version IS NULL)
        OR (target_kind = 'workflow' AND workflow_version IS NOT NULL)
    ),
    CHECK (
        trigger_kind <> 'schedule' OR scheduled_time IS NOT NULL
    )
);

-- 核心防重不变量：同一计划槽位最多生成一条 Execution
CREATE UNIQUE INDEX ux_executions_schedule_slot
    ON executions (target_kind, target_id, scheduled_time)
    WHERE trigger_kind = 'schedule';

CREATE INDEX idx_executions_active_target
    ON executions (target_kind, target_id, created_at ASC)
    WHERE status IN ('pending', 'running', 'canceling');

CREATE INDEX idx_executions_namespace_created
    ON executions (namespace_id, created_at DESC);

-- 5. 任务实例（TaskInstance）
CREATE TABLE task_instances (
    id                      UUID PRIMARY KEY,
    execution_id            UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    namespace_id            UUID NOT NULL REFERENCES namespaces(id),
    node_key                TEXT NOT NULL,
    parent_task_id          UUID REFERENCES task_instances(id) ON DELETE CASCADE,
    spawn_batch_id          TEXT,        -- MapReduce 动态子任务幂等批号

    task_role               TEXT NOT NULL DEFAULT 'normal'
                                CHECK (task_role IN ('normal', 'broadcast', 'shard', 'map_root', 'map_subtask', 'reduce')),
    shard_index             INT NOT NULL DEFAULT 0,
    shard_total             INT NOT NULL DEFAULT 1,
    pinned_worker_id        UUID,        -- broadcast 或粘性执行定向 Worker

    executor_type           TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config         JSONB NOT NULL DEFAULT '{}'::jsonb,
    params_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs             TEXT[] NOT NULL DEFAULT '{}',
    target_group            TEXT NOT NULL DEFAULT 'default',
    target_tags             TEXT[] NOT NULL DEFAULT '{}',
    priority                INT NOT NULL DEFAULT 0,
    timeout_ms              BIGINT NOT NULL DEFAULT 300000,

    status                  TEXT NOT NULL
                                CHECK (status IN ('blocked', 'ready', 'dispatched', 'running', 'retry_wait', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    attempt_count           INT NOT NULL DEFAULT 0,
    max_attempts            INT NOT NULL DEFAULT 1,
    retry_backoff_ms        BIGINT NOT NULL DEFAULT 10000,
    retry_backoff_factor    DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms    BIGINT NOT NULL DEFAULT 300000,

    current_attempt_id      UUID,        -- Fencing 令牌：指向当前有效 TaskAttempt
    leased_worker_id        UUID,
    lease_expires_at        TIMESTAMPTZ,
    ready_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cancel_requested_at     TIMESTAMPTZ,
    output_json             JSONB,
    error_code              TEXT,
    error_message           TEXT,
    started_at              TIMESTAMPTZ,
    finished_at             TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 幂等约束：同一次执行内 (node_key, shard_index, parent_task_id) 唯一（PG 15+ NULLS NOT DISTINCT）
CREATE UNIQUE INDEX ux_task_instances_identity
    ON task_instances (execution_id, node_key, shard_index, parent_task_id)
    NULLS NOT DISTINCT;

-- 热路径索引：本地 Worker 派发认领
CREATE INDEX idx_task_instances_dispatch
    ON task_instances (target_group, priority DESC, ready_at ASC)
    WHERE status = 'ready';

-- 热路径索引：租约超时扫描
CREATE INDEX idx_task_instances_lease
    ON task_instances (lease_expires_at ASC)
    WHERE status IN ('dispatched', 'running');

-- 热路径索引：重试队列提升
CREATE INDEX idx_task_instances_retry
    ON task_instances (ready_at ASC)
    WHERE status = 'retry_wait';

CREATE INDEX idx_task_instances_execution
    ON task_instances (execution_id);

-- 6. 任务执行尝试（TaskAttempt）
CREATE TABLE task_attempts (
    id                  UUID PRIMARY KEY,
    task_instance_id    UUID NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    execution_id        UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    attempt_no          INT NOT NULL CHECK (attempt_no >= 1),
    worker_id           UUID,
    scheduler_id        TEXT NOT NULL,
    status              TEXT NOT NULL
                            CHECK (status IN ('dispatched', 'running', 'succeeded', 'failed', 'timed_out', 'canceled', 'lost')),
    exit_code           INT,
    error_code          TEXT,
    error_message       TEXT,
    output_json         JSONB,
    metrics_json        JSONB,
    log_uri             TEXT,            -- v0.2 对象存储（S3）归档地址
    log_bytes           BIGINT NOT NULL DEFAULT 0,
    log_truncated       BOOLEAN NOT NULL DEFAULT FALSE,
    lease_expires_at    TIMESTAMPTZ,
    dispatched_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,

    UNIQUE (task_instance_id, attempt_no)
);

CREATE INDEX idx_task_attempts_active_worker
    ON task_attempts (worker_id)
    WHERE status IN ('dispatched', 'running');

-- 7. 日志分块（TaskLogChunk）
CREATE TABLE task_log_chunks (
    attempt_id      UUID NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
    stream          TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    data            BYTEA NOT NULL,
    ts              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (attempt_id, seq)
);

-- 8. Worker 注册表
CREATE TABLE workers (
    id                  UUID PRIMARY KEY,
    worker_key          TEXT NOT NULL UNIQUE, -- 稳定节点标识（如 hostname/pod-name 或显式 ID）
    worker_group        TEXT NOT NULL DEFAULT 'default',
    hostname            TEXT NOT NULL DEFAULT '',
    ip_addr             TEXT NOT NULL DEFAULT '',
    tags                TEXT[] NOT NULL DEFAULT '{}',
    executors           TEXT[] NOT NULL DEFAULT '{}',
    capabilities        TEXT[] NOT NULL DEFAULT '{}',
    version             TEXT NOT NULL DEFAULT '',
    max_slots           INT NOT NULL DEFAULT 1 CHECK (max_slots >= 1),
    used_slots          INT NOT NULL DEFAULT 0 CHECK (used_slots >= 0),
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    connected_scheduler TEXT,
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metrics_json        JSONB NOT NULL DEFAULT '{}'::jsonb,
    registered_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workers_group_status
    ON workers (worker_group, status);

-- 9. Scheduler 节点注册表
CREATE TABLE scheduler_nodes (
    id                  TEXT PRIMARY KEY, -- 实例唯一标识
    advertise_addr      TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL CHECK (status IN ('online', 'draining', 'offline')),
    version             TEXT NOT NULL DEFAULT '',
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 10. 密钥管理（v0.2，信封加密）
CREATE TABLE secrets (
    id                  UUID PRIMARY KEY,
    namespace_id        UUID NOT NULL REFERENCES namespaces(id),
    name                TEXT NOT NULL,
    description         TEXT NOT NULL DEFAULT '',
    ciphertext          BYTEA NOT NULL,   -- AES-256-GCM 加密后的明文
    encrypted_dek       BYTEA NOT NULL,   -- KMS / 主密钥加密后的数据密钥
    nonce               BYTEA NOT NULL,
    key_version         INT NOT NULL DEFAULT 1,
    created_by          TEXT NOT NULL DEFAULT 'system',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

-- 11. 审计日志（v0.2）
CREATE TABLE audit_logs (
    id              UUID PRIMARY KEY,
    namespace_id    UUID REFERENCES namespaces(id),
    actor           TEXT NOT NULL,
    action          TEXT NOT NULL,        -- e.g. job.update, execution.cancel, secret.rotate
    resource_kind   TEXT NOT NULL,
    resource_id     TEXT NOT NULL,
    detail_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
    ts              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_ts
    ON audit_logs (ts DESC);
```

---

## 4. SQLite 适配规范（单机零依赖后端）

> 文件位置：`migrations/sqlite/0001_init.sql`。SQLite 定位为**本地体验、单机轻量部署与集成测试**，不用于多 Scheduler 水平扩展。

### 4.1 连接初始化 PRAGMA

每条连接打开时必须执行：

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
```

### 4.2 事务与并发模型

- 写事务（Trigger Fire、Task Claim、Lease Reaper、Heartbeat 批量续租）统一使用 **`BEGIN IMMEDIATE`**，避免并发读写升级锁触发 `SQLITE_BUSY`。
- 存储层为 SQLite 写路径配置有限连接池（建议 `max_connections = 1` 写连接或串行写通道，读连接分离），配合进程内 `tokio::sync::Notify` 替代 PG `LISTEN/NOTIFY`。

### 4.3 关键表差异示例

```sql
CREATE TABLE executions (
    id                  TEXT PRIMARY KEY,          -- UUIDv7 string
    namespace_id        TEXT NOT NULL REFERENCES namespaces(id),
    target_kind         TEXT NOT NULL CHECK (target_kind IN ('job', 'workflow')),
    target_id           TEXT NOT NULL,
    workflow_version    INTEGER,
    parent_execution_id TEXT REFERENCES executions(id),
    trigger_kind        TEXT NOT NULL CHECK (trigger_kind IN ('schedule', 'manual', 'backfill', 'api', 'rerun')),
    scheduled_time      INTEGER,                   -- epoch ms
    status              TEXT NOT NULL CHECK (status IN ('pending', 'running', 'canceling', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    params_json         TEXT NOT NULL DEFAULT '{}',
    context_json        TEXT NOT NULL DEFAULT '{}',
    timeout_ms          INTEGER,
    traceparent         TEXT,
    error_message       TEXT,
    cancel_requested_at INTEGER,
    started_at          INTEGER,
    finished_at         INTEGER,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL
);

CREATE UNIQUE INDEX ux_executions_schedule_slot
    ON executions (target_kind, target_id, scheduled_time)
    WHERE trigger_kind = 'schedule';

CREATE TABLE task_instances (
    id                  TEXT PRIMARY KEY,
    execution_id        TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    namespace_id        TEXT NOT NULL REFERENCES namespaces(id),
    node_key            TEXT NOT NULL,
    parent_task_id      TEXT NOT NULL DEFAULT '',  -- SQLite 用空串哨兵替代 NULL，保证唯一索引生效
    spawn_batch_id      TEXT,
    task_role           TEXT NOT NULL DEFAULT 'normal'
                            CHECK (task_role IN ('normal', 'broadcast', 'shard', 'map_root', 'map_subtask', 'reduce')),
    shard_index         INTEGER NOT NULL DEFAULT 0,
    shard_total         INTEGER NOT NULL DEFAULT 1,
    pinned_worker_id    TEXT,
    executor_type       TEXT NOT NULL CHECK (executor_type IN ('shell', 'http', 'grpc', 'docker', 'k8s_job', 'sdk')),
    executor_config     TEXT NOT NULL DEFAULT '{}',
    params_json         TEXT NOT NULL DEFAULT '{}',
    secret_refs         TEXT NOT NULL DEFAULT '[]', -- JSON array
    target_group        TEXT NOT NULL DEFAULT 'default',
    target_tags         TEXT NOT NULL DEFAULT '[]', -- JSON array
    priority            INTEGER NOT NULL DEFAULT 0,
    timeout_ms          INTEGER NOT NULL DEFAULT 300000,
    status              TEXT NOT NULL CHECK (status IN ('blocked', 'ready', 'dispatched', 'running', 'retry_wait', 'succeeded', 'failed', 'canceled', 'timed_out', 'skipped')),
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    max_attempts        INTEGER NOT NULL DEFAULT 1,
    retry_backoff_ms    INTEGER NOT NULL DEFAULT 10000,
    retry_backoff_factor REAL NOT NULL DEFAULT 2.0,
    retry_max_backoff_ms INTEGER NOT NULL DEFAULT 300000,
    current_attempt_id  TEXT,
    leased_worker_id    TEXT,
    lease_expires_at    INTEGER,
    ready_at            INTEGER NOT NULL,
    cancel_requested_at INTEGER,
    output_json         TEXT,
    error_code          TEXT,
    error_message       TEXT,
    started_at          INTEGER,
    finished_at         INTEGER,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL,
    UNIQUE (execution_id, node_key, shard_index, parent_task_id)
);

-- workers 表中的 tags / executors / capabilities 同样存储为 TEXT (JSON array)
```

> **Tag 匹配差异**：PostgreSQL 在 SQL 层直接用 `target_tags <@ $worker_tags` 过滤；SQLite 可通过 `json_each` 校验或仅对 `ready` 小批次在应用层匹配后在 `BEGIN IMMEDIATE` 事务内回填认领。

---

## 5. 关键热路径 SQL（PostgreSQL 基准实现）

### 5.1 Trigger Prefetch Claim（预加载认领）

```sql
WITH candidates AS (
    SELECT id
    FROM jobs
    WHERE enabled = TRUE
      AND schedule_kind IN ('cron', 'once')
      AND next_fire_at <= NOW() + make_interval(secs => $1) -- prefetch_window = 5s
      AND (claim_until IS NULL OR claim_until < NOW())
    ORDER BY next_fire_at ASC
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET claim_owner = $3,
    claim_until = NOW() + make_interval(secs => $4),      -- claim_ttl = 15s
    updated_at  = NOW()
FROM candidates c
WHERE j.id = c.id
RETURNING j.id, j.namespace_id, j.schedule_kind, j.cron_expr, j.timezone,
          j.next_fire_at, j.misfire_policy, j.misfire_grace_ms,
          j.max_misfire_catchup, j.concurrency_policy;
```

（`workflows` 表采用完全对称的认领 SQL。）

### 5.2 Atomic Schedule Fire & 防重插入

```sql
-- 在同一事务内：
-- 1) 锁定 job 并确认 next_fire_at 未被并发修改
SELECT id, next_fire_at, enabled, concurrency_policy
FROM jobs
WHERE id = $1
FOR UPDATE;

-- 2) 如 concurrency_policy = 'forbid'，检查是否有活跃实例
SELECT EXISTS (
    SELECT 1 FROM executions
    WHERE target_kind = 'job'
      AND target_id = $1
      AND status IN ('pending', 'running', 'canceling')
) AS has_active;

-- 3) 幂等写入 Execution（若槽位已被触发则跳过）
INSERT INTO executions (
    id, namespace_id, target_kind, target_id,
    trigger_kind, scheduled_time, status, params_json, traceparent
)
VALUES ($1, $2, 'job', $3, 'schedule', $4, $5, $6, $7)
ON CONFLICT (target_kind, target_id, scheduled_time)
    WHERE trigger_kind = 'schedule'
DO NOTHING
RETURNING id;

-- 4) 推进 next_fire_at 并释放认领（once 任务置 next_fire_at = NULL, enabled = FALSE）
UPDATE jobs
SET next_fire_at  = $2,
    last_fired_at = NOW(),
    claim_owner   = NULL,
    claim_until   = NULL,
    updated_at    = NOW()
WHERE id = $1;

-- 5) 若插入了 ready 的 TaskInstance，提交后通知调度器
SELECT pg_notify('schedar_task_ready', $target_group);
```

### 5.3 本地 Worker 感知的任务派发认领

```sql
-- 当某本地 Worker 有可用槽位时，按其 (group, executors, tags, worker_id) 精准认领
WITH picked AS (
    SELECT id
    FROM task_instances
    WHERE status = 'ready'
      AND cancel_requested_at IS NULL
      AND ready_at <= NOW()
      AND target_group = $1
      AND executor_type = ANY($2::text[])
      AND target_tags <@ $3::text[]
      AND (pinned_worker_id IS NULL OR pinned_worker_id = $4)
    ORDER BY priority DESC, ready_at ASC
    LIMIT $5
    FOR UPDATE SKIP LOCKED
)
UPDATE task_instances ti
SET status             = 'dispatched',
    attempt_count      = ti.attempt_count + 1,
    current_attempt_id = $6,            -- 若 LIMIT > 1，使用 unnest(ids, attempt_ids) 映射
    leased_worker_id   = $4,
    lease_expires_at   = NOW() + make_interval(secs => $7), -- dispatch_ack_timeout = 15s
    updated_at         = NOW()
FROM picked p
WHERE ti.id = p.id
RETURNING ti.*;
```

> 批量认领（`LIMIT > 1`）时，在应用层先按候选任务 ID 或逐条为每个任务生成独立 UUIDv7 `attempt_id`，并在同一事务内插入 `task_attempts` 记录。

### 5.4 批量心跳续租与取消/失联对账

```sql
-- 1) 更新 workers 心跳与槽位
UPDATE workers
SET used_slots          = $2,
    max_slots           = $3,
    metrics_json        = $4,
    connected_scheduler = $5,
    status              = CASE WHEN status = 'draining' THEN 'draining' ELSE 'online' END,
    last_heartbeat_at   = NOW(),
    updated_at          = NOW()
WHERE id = $1;

-- 2) 为合法且未被取消的活跃 attempt 续租
UPDATE task_instances
SET lease_expires_at = NOW() + make_interval(secs => $3), -- lease_ttl = 30s
    updated_at       = NOW()
WHERE current_attempt_id = ANY($1::uuid[])
  AND leased_worker_id = $2
  AND status IN ('dispatched', 'running')
  AND cancel_requested_at IS NULL;

-- 3) 反向找出需要撤销（cancel / lost / stale）的 attempt_id 返回给 Worker
SELECT a.id AS attempt_id,
       CASE
           WHEN ti.cancel_requested_at IS NOT NULL THEN 'canceled'
           WHEN ti.current_attempt_id <> a.id THEN 'lease_lost'
           WHEN ti.leased_worker_id <> $2 THEN 'lease_lost'
           ELSE 'stale'
       END AS revoke_reason
FROM unnest($1::uuid[]) AS req(attempt_id)
LEFT JOIN task_attempts a ON a.id = req.attempt_id
LEFT JOIN task_instances ti ON ti.id = a.task_instance_id
WHERE a.id IS NULL
   OR ti.current_attempt_id IS DISTINCT FROM a.id
   OR ti.leased_worker_id IS DISTINCT FROM $2
   OR ti.status NOT IN ('dispatched', 'running')
   OR ti.cancel_requested_at IS NOT NULL;
```

### 5.5 Lease Reaper 与 Retry-Wait 提升

```sql
-- A. 回收过期租约
WITH expired AS (
    SELECT id, current_attempt_id, attempt_count, max_attempts,
           cancel_requested_at, retry_backoff_ms, retry_backoff_factor, retry_max_backoff_ms
    FROM task_instances
    WHERE status IN ('dispatched', 'running')
      AND lease_expires_at < NOW()
    ORDER BY lease_expires_at ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
mark_attempts AS (
    UPDATE task_attempts a
    SET status        = 'lost',
        error_code    = 'LEASE_EXPIRED',
        error_message = 'worker heartbeat lease expired',
        finished_at   = NOW()
    FROM expired e
    WHERE a.id = e.current_attempt_id
      AND a.status IN ('dispatched', 'running')
)
UPDATE task_instances ti
SET status = CASE
        WHEN e.cancel_requested_at IS NOT NULL THEN 'canceled'
        WHEN e.attempt_count < e.max_attempts THEN 'retry_wait'
        ELSE 'failed'
    END,
    current_attempt_id = NULL,
    leased_worker_id   = NULL,
    lease_expires_at   = NULL,
    ready_at = CASE
        WHEN e.cancel_requested_at IS NULL AND e.attempt_count < e.max_attempts
        THEN NOW() + make_interval(
            secs => LEAST(
                (e.retry_backoff_ms * power(e.retry_backoff_factor, GREATEST(e.attempt_count - 1, 0))) / 1000.0,
                e.retry_max_backoff_ms / 1000.0
            )
        )
        ELSE ti.ready_at
    END,
    finished_at = CASE
        WHEN e.cancel_requested_at IS NOT NULL OR e.attempt_count >= e.max_attempts THEN NOW()
        ELSE NULL
    END,
    error_code = 'LEASE_EXPIRED',
    updated_at = NOW()
FROM expired e
WHERE ti.id = e.id
RETURNING ti.id, ti.execution_id, ti.status;

-- B. 将到期的 retry_wait 提升为 ready
WITH due_retries AS (
    SELECT id
    FROM task_instances
    WHERE status = 'retry_wait'
      AND ready_at <= NOW()
      AND cancel_requested_at IS NULL
    ORDER BY ready_at ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE task_instances ti
SET status     = 'ready',
    updated_at = NOW()
FROM due_retries r
WHERE ti.id = r.id
RETURNING ti.id, ti.target_group;
```

### 5.6 Fenced Task Result Commit（防脑裂终态回写）

```sql
-- 仅当 current_attempt_id 严格匹配时才允许更新；返回 0 行则判定为 stale attempt 并要求 Worker 清理
UPDATE task_instances
SET status = CASE
        WHEN $3 = 'succeeded' THEN 'succeeded'
        WHEN $3 = 'canceled'  THEN 'canceled'
        WHEN $3 = 'timed_out' THEN 'timed_out'
        WHEN cancel_requested_at IS NOT NULL THEN 'canceled'
        WHEN $3 = 'failed' AND attempt_count < max_attempts THEN 'retry_wait'
        ELSE 'failed'
    END,
    output_json        = $4,
    error_code         = $5,
    error_message      = $6,
    current_attempt_id = NULL,
    leased_worker_id   = NULL,
    lease_expires_at   = NULL,
    ready_at           = $7, -- 若转入 retry_wait，应用层填入退避后时间
    finished_at = CASE
        WHEN $3 = 'failed' AND cancel_requested_at IS NULL AND attempt_count < max_attempts THEN NULL
        ELSE NOW()
    END,
    updated_at         = NOW()
WHERE id = $1
  AND current_attempt_id = $2
  AND status IN ('dispatched', 'running')
RETURNING id, execution_id, status;
```

---

## 6. 数据保留、分区与日志归档策略

- **数据清理（Retention Cleaner）**：后台定时按配置保留天数（如 `executions` 默认 30 天，`task_log_chunks` 默认 7 天），采用**小批量分批删除**（如每批 `1000` 行 + 短暂休眠），避免长时间锁表和 WAL 暴涨。
- **大规模 PostgreSQL 分区建议**：对于日执行量超百万级的生产集群，建议对 `executions`、`task_instances`、`task_attempts` 与 `task_log_chunks` 按 `created_at` / `ts` 做 **Range 月度分区**，过期数据直接 `DROP TABLE` 瞬时回收空间。
- **日志体积控制与归档**：
  - 单次 `TaskAttempt` 数据库日志上限默认 **`10MB`**，单块建议 **`16KB`**；超出后停止写入并在末尾追加 `system` 截断提示，同时置 `task_attempts.log_truncated = TRUE`。
  - `v0.2` 支持在任务结束时将完整日志异步上传至对象存储（S3 / MinIO），回填 `task_attempts.log_uri`，并在短周期后清理数据库中的 `task_log_chunks` 热数据。
