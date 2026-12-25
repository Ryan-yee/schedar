# Schedar 开发规范与代码质量要求

- **状态**: Active（所有人类贡献者与 AI Agent 均须遵守）
- **适用范围**: Schedar 全部 Rust Crates、数据库迁移、Protobuf 协议、内嵌 Web UI 与测试代码
- **关联文档**: [仓库架构设计](./REPO_ARCHITECTURE.md)、[RFC-0001 核心架构](./rfcs/0001-architecture.md)、[RFC-0002 领域模型与 Schema](./rfcs/0002-domain-and-schema.md)、[RFC-0003 Worker gRPC 协议](./rfcs/0003-worker-grpc-protocol.md)

---

## 1. 文档定位与适用范围

Schedar 的技术文档分为两层：

- **RFC 系列（`docs/rfcs/`）**：定义“做什么”与“系统契约”——架构边界、状态机、数据库 Schema、gRPC 线协议与里程碑。
- **本文档（`docs/DEVELOPMENT.md`）**：定义“怎么写”与“质量底线”——Workspace 分层、SOLID 原则在 Rust 中的落地方式、错误处理、并发安全、分布式不变量、安全性、测试分层与提交前门禁。

当代码实现与本文档冲突时，须在 PR / Code Review 中显式说明理由或同步修订规范，禁止静默绕过。

---

## 2. Workspace 分层与单向依赖规范

Schedar 采用严格的分层单向依赖 DAG，禁止循环依赖或跨层直连：

```text
schedar (Composition Root: CLI 入口、依赖装配、服务启停)
 ├── schedar-api ──► schedar-storage ──► schedar-core
 │    └── (仅通过 SchedulerBridge trait 解耦)
 ├── schedar-scheduler ──► schedar-storage ──► schedar-core
 │    └── schedar-proto ──► schedar-core
 ├── schedar-worker ──► schedar-proto ──► schedar-core
 └── schedar-cli (schedarctl: 仅通过 HTTP REST/SSE API 交互)
```

| Crate | 允许职责 | 明确禁止 |
| :--- | :--- | :--- |
| `schedar-core` | 纯领域实体、枚举、状态机校验、Cron/重试退避数学计算、统一常量与领域错误 | 引入任何 I/O、数据库、HTTP、gRPC、`tokio` 运行时依赖 |
| `schedar-proto` | `worker.proto` 编译产物与 `schedar-core` 枚举间的类型转换 | 包含调度逻辑、存储逻辑或业务状态 |
| `schedar-storage` | 定义 `Storage` 抽象、`StorageBackend` 与 `PostgresStore`/`SqliteStore` 双后端实现及迁移 | 在业务热路径泄露数据库私有类型（如 `sqlx::Error`、`PgRow`） |
| `schedar-scheduler` | 触发引擎、派发器、租约回收器、本地 Worker 注册表、`ControlHub`/`LogHub`、gRPC 服务端 | 依赖 `schedar-api`、`schedar-worker` 或直接拼装 HTTP 响应 |
| `schedar-api` | REST/SSE 路由与处理器、DTO、OpenAPI、Prometheus 指标、静态 Web UI 托管、`SchedulerBridge` trait | 直接依赖 `schedar-scheduler` 内部类型或编写原生 SQL |
| `schedar-worker` | gRPC 客户端、连接状态机、槽位管理、日志脱敏缓冲、各类 Executor（Shell / HTTP 等） | 依赖 `schedar-storage` 或 `schedar-scheduler` |
| `schedar-cli` | `schedarctl` 命令行工具与 HTTP/SSE API 客户端 | 直连数据库或绕过 API 操作内部状态 |
| `schedar` | **Composition Root**：解析子命令、装配具体实现、绑定端口、管理优雅停机 | 堆积具体业务规则、SQL 或协议编解码细节 |

---

## 3. SOLID 原则在 Schedar（Rust）中的落地规范

Rust 没有传统 OOP 继承，SOLID 通过 **模块边界、Trait 抽象、组合（Composition）与泛型/Trait Object** 落地：

### 3.1 SRP — 单一职责原则（Single Responsibility）

每个模块、结构体与函数应当**只有一个变更原因**：

- Scheduler 内部严格拆分 `trigger`（定时预加载与触发）、`dispatcher`（任务认领与本地流派发）、`reaper`（超时租约回收与重试推进）、`worker_registry`（连接与槽位记账）、`hub`（内存唤醒与日志发布订阅）、`grpc_server`（线协议适配）。
- API handler 只做参数校验、调用存储/桥接抽象与响应映射，禁止内嵌 SQL 或调度循环。
- Executor 只负责单次任务执行、取消响应与结果采集，禁止感知重连、槽位或数据库状态。
- **体积参考红线**（非机械一刀切，但超出时应在评审中拆分内聚子模块）：
  - 单个生产函数建议 **≤ 60 行**；嵌套超过 3 层优先使用早返回（early return）或提取辅助函数。
  - 单个源文件建议 **≤ 500 行**（不含测试块；超过时按职责拆分文件）。
  - 单个 Crate 的内部目录组织、`lib.rs`/`main.rs` 薄入口要求与子模块拆分蓝图，统一遵循 [REPO_ARCHITECTURE.md 第 4 节](./REPO_ARCHITECTURE.md#4-单个-crate-内部目录组织规范)。

### 3.2 OCP — 开闭原则（Open / Closed）

对扩展开放、对修改关闭——新增能力优先通过实现 Trait 或注册表扩展，而不是不断膨胀中心 `match`：

- 新增执行器（`docker`、`k8s_job`、`grpc`、`sdk`）通过统一执行器接口与注册表接入，不改写 Worker 主循环。
- 新增存储后端通过实现 `Storage` Trait 接入，不修改 `schedar-scheduler` 或 `schedar-api`。
- Protobuf 协议（`schedar.worker.v1`）**仅允许增量演进字段与枚举项**，禁止复用已删除字段编号或修改既有字段语义；扩展能力通过 `capabilities` 协商。

### 3.3 LSP — 里氏替换原则（Liskov Substitution）

同一 Trait 的所有实现必须在**契约语义**上完全可互换，调用方绝不允许对具体实现做分支判断：

- `SqliteStore` 与 `PostgresStore` 对 `Storage` 的每一个方法必须保持一致语义：
  - 相同的幂等性保证（重复触发不产生重复 `Execution`）；
  - 相同的 Fencing 返回值语义（`attempt_id` 不匹配时返回 `false` / `None`）；
  - 相同的错误分类映射（`NotFound`、`Conflict`、`InvalidArgument`）；
  - 一致的排序规则与状态迁移校验。
- `SchedulerBridge` 的所有实现（`SchedulerHandleBridge`、`NoopBridge`、`TestBridge`）必须遵守相同的前置条件与可取消语义，禁止在某实现中意外阻塞或 `unimplemented!()`。

### 3.4 ISP — 接口隔离原则（Interface Segregation）

拒绝“上帝 Trait”——调用方只依赖它真正需要的方法集：

- `schedar-api` 只依赖精简的 `SchedulerBridge`（仅 5 个方法：唤醒、取消推送、日志订阅、完成订阅、就绪探针），而不依赖整个 `SchedulerService`。
- 随着 `v0.2` / `v0.3` 引入 Workflow、DAG 与 Secret，当 `Storage` 方法数超过 ~30 个时，应按内聚领域拆分为子 Trait（`NamespaceStore`、`JobStore`、`ExecutionStore`、`WorkerStore`、`LogStore`、`SecretStore`、`WorkflowStore`），再以 supertrait 汇总为 `Storage`，使消费者可按需约束泛型边界。

### 3.5 DIP — 依赖倒置原则（Dependency Inversion）

高层策略模块依赖抽象 Trait，底层实现也依赖同一抽象，具体装配集中在 Composition Root：

- `schedar-scheduler` 与 `schedar-api` 持有 `Arc<dyn Storage>`、`Arc<dyn SchedulerBridge>` 等抽象，绝不直接持有 `SqlitePool`、`PgPool` 或具体结构体。
- 具体类型实例化与依赖注入（例如 `StorageBackend::connect` + `SchedulerHandleBridge`）**只允许出现在 `crates/schedar`**（及对应集成测试中）。

---

## 4. Rust 代码质量与工程最佳实践

### 4.1 强类型与“非法状态不可表示”

- 领域状态、策略、执行器类型一律使用 Rust 枚举（统一 `#[serde(rename_all = "snake_case")]`，实现 `Display`/`FromStr`），禁止在业务代码中散落魔法字符串。
- 状态迁移必须经由 `schedar_core::state` 校验，禁止绕过状态机直接写入任意终态。
- 系统内部统一使用 `Uuid`（UUIDv7）与 `DateTime<Utc>`；仅在 SQLite 绑定或 Protobuf 边界转换为文本/Unix Epoch 毫秒。
- 避免“裸基本类型传参过长”：函数参数超过 4–5 个或存在多个同类型字段（如多个 `Uuid` / `i64`）时，优先封装为具名请求结构体（如 `CompleteTaskRequest`、`FireScheduleRequest`）。

### 4.2 错误处理与零 Panic 约束

- **生产代码禁用 Panic 原语**：非测试代码（排除 `#[cfg(test)]` 与 `tests/`）严禁出现 `.unwrap()`、`.expect()`、`panic!()`、`todo!()`、`unimplemented!()`。
- **库与二进制分层**：
  - 库 crate（`schedar-core`、`schedar-storage`、`schedar-scheduler`、`schedar-api`、`schedar-worker`）统一使用 `thiserror` 定义可匹配的结构化错误枚举。
  - 可执行 crate（`schedar`、`schedarctl`）在边界层使用 `anyhow` 附加上下文信息。
- **保留完整错误链**：网络/I/O 错误（如 HTTP 执行器请求失败）须保留底层 `std::error::Error::source()` 错误链，便于线上排障，禁止吞掉原始原因。
- **对外错误安全映射**：REST API 通过 `ApiError` 将内部错误映射为稳定的 HTTP 状态码与 `{ code, message }` JSON；禁止把原生 SQL、堆栈、文件路径或 Secret 泄露给客户端。
- 避免滥用 `#[allow(clippy::...)]`；确实无法在不破坏公共 API 的前提下修复时（如 `tonic::Status` 体积），须附注释说明原因。

### 4.3 Tokio 异步与并发规范

- **严禁阻塞异步工作线程**：禁止在 `async fn` 中执行阻塞文件 I/O、同步网络调用、`std::thread::sleep` 或重 CPU 计算；确需执行时移入 `tokio::task::spawn_blocking`。
- **严禁跨 `.await` 持有同步锁**：`std::sync::Mutex` / `RwLock` 只能在纯内存极短临界区内使用，且必须先释放守卫再 `.await`；如需跨 `.await` 持有，使用 `tokio::sync` 原语并警惕死锁顺序。
- **仅使用有界队列（Bounded Channels）**：禁止 `mpsc::unbounded_channel`；必须明确容量与背压/丢弃策略（例如日志队列满时丢弃并递增计数）。
- **控制面与数据面物理隔离**：Worker 与 Scheduler 间的控制帧（`Register`、`Heartbeat`、`DispatchAck`、`TaskCompleted`、`CancelTask`）与日志帧（`LogBatch`）必须走独立通道，严禁高频日志阻塞控制消息；注意终止前确保终态消息不会早于已刷盘日志到达而导致尾日志丢失。
- **结构化取消与有界优雅停机**：所有后台循环必须接收 `CancellationToken`，收到停机信号后在有限超时内完成排空（`GoAway` / `Drain`）与资源释放，禁止悬空（detached）且无法停止的 `tokio::spawn`。
- **避免锁抖动**：读取同一份受锁状态构造消息（如心跳的 `used_slots` 与 `active_attempt_ids`）应在**同一次加锁**内完成快照，保证内部一致性。

### 4.4 分布式正确性与数据不变量（红线）

任何涉及调度、派发、重试、取消、回收的改动都必须守住以下红线：

1. **计划触发幂等**：依赖 `(target_kind, target_id, scheduled_time)` 唯一性约束，多 Scheduler 并发触发同一时间槽绝不重复创建 `Execution`。
2. **Fencing Token 强校验**：所有 `TaskInstance` / `TaskAttempt` 状态推进、开始、完成、超时回收与拒绝回滚，都必须在 SQL 条件中校验 `current_attempt_id = $attempt_id`，防止过期 Worker 脑裂覆盖新状态。
3. **100% 参数化 SQL**：所有 SQL 必须使用绑定参数（`$1` / `?`），严禁字符串拼接用户输入。
4. **原子事务**：涉及多表联动的热路径（触发写 `Execution` + `TaskInstance` + 推进 `next_fire_at`；完成写 `TaskAttempt` + `TaskInstance` + `Execution`）必须在同一数据库事务中提交。
5. **索引友好与有界扫描**：抢占、回收、重试提升查询必须命中索引并携带 `LIMIT`；`PostgresStore` 使用 `FOR UPDATE SKIP LOCKED`。
6. **未注册连接拒绝**：gRPC 双向流服务端除 `RegisterRequest` 外，所有业务消息（含 `TaskStarted`、`LogBatch`、`Heartbeat`、`DispatchAck`、`TaskCompleted`、`Drain`）均须校验连接已完成注册且 `worker_id` 匹配。

### 4.5 安全与隐私规范

- **Secret 最小暴露**：密钥仅在派发瞬间按需解密注入内存，禁止落盘到任务参数表或日志表，禁止出现在 `tracing`、`Debug` 或错误消息中。
- **日志脱敏与截断**：Worker 日志缓冲默认同时脱敏原始密钥与 Base64 编码变体（替换为 `***REDACTED***`），并强制执行单次 Attempt 字节上限与系统截断提示。
- **认证参数归一化**：Bearer Token 等配置在比较前统一做空白裁剪（或使用常量时间比较），避免因换行/空格导致线上鉴权误拒。
- **子进程隔离与彻底回收**：Shell 执行器必须为子进程创建独立进程组（`setpgid`/`setsid`），取消时执行两阶段 `SIGTERM → grace_period → SIGKILL` 清理整个进程组，防止孙进程泄漏。

### 4.6 可观测性与内嵌 Web UI 规范

- **结构化日志**：库 crate 禁止使用 `println!` / `eprintln!`；统一使用 `tracing` 宏并附带关键关联字段（`scheduler_id`、`worker_id`、`job_id`、`execution_id`、`task_instance_id`、`attempt_id`）。
- **监控与探针**：维护 `/healthz`（存活）、`/readyz`（就绪）与 `/metrics`（Prometheus），避免高基数标签（禁止将 `execution_id`/`attempt_id` 作为 Metric label）。
- **内嵌 Web UI（`ui/dist/`）**：
  - 保持零外部 CDN 依赖，保证离线/内网单二进制开箱即用。
  - 所有来自后端的动态文本必须经过安全转义（优先 `textContent`），严禁未转义 `innerHTML` 造成 XSS。
  - 切换视图或关闭抽屉时显式关闭 `EventSource`（SSE），避免浏览器连接泄漏。
  - API 字段变更须同步更新 OpenAPI（`utoipa`）与前端调用，保持契约一致。

---

## 5. 测试分层与提交前质量门禁（Quality Gates）

### 5.1 四层测试金字塔

1. **单元测试（Unit）**：覆盖 `schedar-core` 状态机、Cron/DST 时区、退避公式，以及配置校验、错误链格式化、脱敏与截断逻辑；纯逻辑测试不得依赖网络或外部进程。
2. **存储契约测试（Storage Contract）**：验证 SQLite（以及 CI 中的 PostgreSQL）双后端对迁移、CRUD、并发幂等、Fencing 拒绝、租约回收、日志分块与统计的语义一致性。
3. **组件集成测试（Component）**：验证 `schedar-scheduler` 注册表/Hub/鉴权、`schedar-worker` Shell 与 HTTP 执行器、`schedar-api` 路由/OpenAPI/SSE 历史回填与去重、`schedar-cli` 客户端编解码。
4. **端到端冒烟测试（E2E）**：启动真实的 `schedar standalone`（gRPC + HTTP + SQLite + 内嵌 Worker），走通“建任务 → 触发 → 执行 → 实时日志 → 取消 → 优雅停机”全链路。

### 5.2 强制质量门禁

每次合并或里程碑提交前，以下检查必须全部通过（**0 错误、0 警告**）：

```bash
# 1. 代码格式
cargo fmt --all -- --check

# 2. 静态检查（视为错误）
cargo clippy --workspace --all-targets -- -D warnings

# 3. 全工作区测试
cargo test --workspace
```

> 注：若在受限沙盒中遇到本地回环 TCP（`127.0.0.1`）连接被拦截导致的测试失败，应仅针对对应回环集成测试单独放开本地网络复测，不得弱化、跳过或伪造测试断言。

此外，涉及接口、Schema 或协议变更时必须同步更新：

- `migrations/postgres/` 与 `migrations/sqlite/`（成对维护）
- `proto/schedar/worker/v1/worker.proto`（仅增量演进）
- OpenAPI Schema（`utoipa` 注解）
- 对应 RFC 文档（`docs/rfcs/`）

---

## 6. Code Review 自查清单

提交代码或评审 PR 时，逐项核对：

- [ ] **依赖方向正确**：没有违反第 2 节 Crate DAG 的反向或跨层依赖。
- [ ] **职责单一**：模块与函数边界清晰，未将 SQL、调度或 UI 逻辑混杂进不所属的层。
- [ ] **可替换与解耦**：高层模块依赖 Trait 而非具体后端；SQLite 与 PostgreSQL 语义一致。
- [ ] **零 Panic 生产代码**：非测试路径无 `.unwrap()` / `.expect()` / `panic!()` / `todo!()` / `unimplemented!()`。
- [ ] **错误链与脱敏**：底层错误原因可追踪；对外 API 错误与日志不泄露 SQL、路径或 Secret。
- [ ] **异步锁安全**：无阻塞 I/O 进入 async 线程；无同步锁守卫跨 `.await`；同一次状态快照单次加锁。
- [ ] **有界通道与隔离**：无 unbounded channel；控制帧与日志帧通道分离且终态不丢尾日志。
- [ ] **优雅停机**：新增后台任务绑定 `CancellationToken` 并在停机时有界收敛。
- [ ] **幂等与 Fencing**：触发依赖唯一槽位约束；Attempt 写入校验 `current_attempt_id`。
- [ ] **SQL 安全与性能**：100% 参数化绑定、必要事务原子性、热路径命中索引且带 `LIMIT`。
- [ ] **协议与文档同步**：改动 Proto/Schema/API 时同步更新双后端迁移、OpenAPI 与 RFC。
- [ ] **门禁全绿**：`cargo fmt --check`、`cargo clippy -- -D warnings`、`cargo test --workspace` 全部通过。
