# Schedar 仓库架构设计

- **状态**: Active
- **适用范围**: Schedar Monorepo 目录布局、Crate 边界、模块组织、运行时链路、静态嵌入与演进落点
- **关联文档**: [开发规范与代码质量要求](./DEVELOPMENT.md)、[RFC-0001 核心架构](./rfcs/0001-architecture.md)、[RFC-0002 领域模型与 Schema](./rfcs/0002-domain-and-schema.md)、[RFC-0003 Worker gRPC 协议](./rfcs/0003-worker-grpc-protocol.md)

---

## 1. 仓库级设计原则

1. **Monorepo Cargo Workspace + 严格分层**：领域模型、线协议、双后端存储、调度引擎、Worker Agent、控制面 API、管理 CLI 与内嵌 Web UI 位于同一 Workspace，共享 `[workspace.dependencies]`，在编译期完成跨模块契约校验，避免多仓版本漂移。
2. **跨语言/跨后端资产与代码解耦**：`proto/`、`migrations/`、`ui/dist/` 作为顶层独立目录存在，是构建与嵌入的**单一事实源（Single Source of Truth）**，既供 Rust 编译期消费，也方便后续独立生成多语言 SDK、运行外部数据库迁移或替换前端构建管线。
3. **单向依赖 DAG + 唯一组合根（Composition Root）**：核心库之间禁止循环依赖与反向耦合；所有具体实现装配（数据库驱动选择、`SchedulerHandle` 到 `SchedulerBridge` 的适配、端口绑定与优雅停机编排）收敛于唯一的 `crates/schedar`。

---

## 2. 顶层目录布局与职责

以下为当前仓库真实结构（右侧标记 `[预留]` 为 `v0.2+` 规划目录，尚未创建）：

```text
schedar/
├── Cargo.toml                  # Workspace 根配置与统一依赖版本锁
├── Cargo.lock
├── crates/                     # 8 个 Rust Crate（按分层组织）
│   ├── schedar/                # 统一二进制入口（Composition Root）：standalone / server / worker / migrate
│   ├── schedar-core/           # 纯领域模型、状态机、Cron/DST、退避算法、常量与错误
│   ├── schedar-proto/          # worker.proto 代码生成与 core 枚举双向转换
│   ├── schedar-storage/        # Storage Trait、StorageBackend 与 SQLite/PostgreSQL 实现
│   ├── schedar-scheduler/      # 触发引擎、派发器、租约回收器、Worker 注册表、Hub、gRPC 服务端
│   ├── schedar-worker/         # Worker 运行时、脱敏日志缓冲、Shell/HTTP 执行器
│   ├── schedar-api/            # Axum REST/SSE API、OpenAPI、Prometheus 指标、内嵌 UI 托管
│   └── schedar-cli/            # schedarctl 远程管理命令行工具
├── proto/                      # 跨语言 gRPC / Protobuf 契约单一事实源
│   └── schedar/worker/v1/
│       └── worker.proto
├── migrations/                 # 双后端独立演进的 SQL 迁移脚本（编译期嵌入）
│   ├── postgres/0001_init.sql
│   └── sqlite/0001_init.sql
├── ui/                         # Vite + React + TypeScript 前端工程（构建产物内嵌至 schedar-api）
│   ├── package.json
│   ├── tsconfig.json
│   ├── vite.config.ts          # dev proxy -> http://127.0.0.1:8080；outDir: dist
│   ├── index.html
│   ├── src/                    # api/ components/ hooks/ styles/ types/ utils/
│   └── dist/                   # 构建产物（rust-embed 嵌入单二进制）
├── docs/                       # 架构 RFC、仓库架构与开发规范
│   ├── README.md
│   ├── DEVELOPMENT.md
│   ├── REPO_ARCHITECTURE.md
│   └── rfcs/
│       ├── 0001-architecture.md
│       ├── 0002-domain-and-schema.md
│       └── 0003-worker-grpc-protocol.md
├── deploy/                     # [预留 v0.2] Dockerfile、Helm Chart、systemd unit、compose 示例
├── sdks/                       # [预留 v0.3] Go / Python / Java / Node.js 多语言 Worker SDK
├── benches/                    # [预留 v0.2] 触发吞吐与派发延迟基准测试
└── .github/workflows/          # [预留] CI 门禁、PG 集成测试与跨平台 Release 构建
```

### 新代码放置原则

- 跨后端/跨语言共享契约（表结构、线协议、UI 构建产物）→ 顶层 `migrations/`、`proto/`、`ui/`。
- 纯领域规则（无 I/O）→ `crates/schedar-core`。
- 某个组件独有的单元测试放对应模块 `#[cfg(test)]`；跨模块集成测试放对应 crate 的 `tests/`；跨进程/全链路 E2E 测试放 `crates/schedar/tests/`。
- 不为单一临时函数新建 crate，仅在出现独立部署边界或明确依赖隔离需求时拆分 crate。

---

## 3. Crate 依赖拓扑与外部依赖预算

```mermaid
flowchart TD
    UI["ui/dist/ (静态资源)"] -. "rust-embed" .-> API
    MIG["migrations/{postgres,sqlite}/"] -. "include_str!" .-> STORAGE
    PROTO_FILE["proto/schedar/worker/v1/worker.proto"] -. "tonic-build" .-> PROTO

    BIN["schedar (Composition Root)"] --> API["schedar-api"]
    BIN --> SCHED["schedar-scheduler"]
    BIN --> WORKER["schedar-worker"]
    BIN --> STORAGE["schedar-storage"]
    BIN --> PROTO["schedar-proto"]
    BIN --> CORE["schedar-core"]

    API --> STORAGE
    API --> CORE
    SCHED --> STORAGE
    SCHED --> PROTO
    SCHED --> CORE
    WORKER --> PROTO
    WORKER --> CORE
    STORAGE --> CORE
    PROTO --> CORE

    CLI["schedar-cli (schedarctl)"] -. "HTTP REST / SSE" .-> API
    CLI --> CORE
```

> 关键解耦点：`schedar-api` 不依赖 `schedar-scheduler`（仅通过 `SchedulerBridge` Trait 通信）；`schedar-worker` 不依赖 `schedar-storage` 或 `schedar-scheduler`（仅通过 gRPC 通信）；`schedar-cli` 仅通过 HTTP/SSE 与控制面交互。

### 外部依赖预算（保护编译速度与二进制体积）

| Crate | 允许的核心外部依赖 | 禁止引入 |
| :--- | :--- | :--- |
| `schedar-core` | `serde`、`serde_json`、`uuid`、`chrono`、`chrono-tz`、`croner`、`thiserror`、`utoipa`（仅 schema derive） | `tokio`、`sqlx`、`tonic`、`axum`、`reqwest` |
| `schedar-proto` | `prost`、`tonic`、`tonic-build`（build-dep） | `sqlx`、`axum`、`reqwest` |
| `schedar-storage` | `sqlx`、`tokio`、`async-trait`、`thiserror`、`tracing` | `tonic`、`axum`、`reqwest` |
| `schedar-scheduler` | `tokio`、`tokio-util`、`tonic`、`async-trait`、`thiserror`、`tracing` | `axum`、`reqwest`、`rust-embed` |
| `schedar-worker` | `tokio`、`tokio-util`、`tokio-stream`、`tonic`、`reqwest`、`aho-corasick`、`base64`、`libc`、`rand` | `sqlx`、`axum`（仅 dev-dep mock server）、`rust-embed` |
| `schedar-api` | `axum`、`tower`、`tower-http`、`utoipa`、`rust-embed`、`mime_guess`、`metrics*`、`futures` | `sqlx`、`tonic` |
| `schedar-cli` | `clap`、`reqwest`、`anyhow`、`tokio` | `sqlx`、`tonic`、`axum` |
| `schedar` | `clap`、`tokio`、`tokio-util`、`tonic`、`axum`、`anyhow`、`async-trait`、`tracing-subscriber` | 具体业务逻辑库 |

---

## 4. 单个 Crate 内部目录组织规范

本节定义每个 Crate 内部的文件组织与拆分要求，防止演进过程中退化为“千行上帝文件”。

### 4.1 通用 Crate 内部约定（适用于全部 8 个 Crate）

1. **薄入口原则（Thin Entrypoint）**：
   - `src/lib.rs` 仅放 Crate 文档注释、`mod` / `pub mod` 声明与精选 `pub use` 门面导出（建议 **≤ 60 行**）；禁止在 `lib.rs` 中堆积实现或转发样板代码。
   - `src/main.rs` 仅做参数解析、日志初始化与调用子命令模块（建议 **≤ 80 行**）；禁止在 `main.rs` 中写服务编排、网络适配器或业务代码。
2. **扁平优先、按阈值升格为子目录（Anti-God-File）**：
   - 内聚且非测试代码 ≤ 500 行的模块保持单文件 `src/<name>.rs`。
   - 单文件非测试代码超过 **~500 行**，或承载 **≥ 3 个独立子职责**时，必须升格为目录 `src/<name>/mod.rs` + 内聚子文件。
   - 目录模块统一采用 `foo/mod.rs` 风格（与现有 `executors/mod.rs` 一致），禁止在同一 Crate 内混用 `foo.rs` + `foo/`；`mod.rs` 仅负责子模块声明、共享类型与门面聚合。
3. **默认最小可见性**：仅对外契约标记 `pub` 并在 `lib.rs` 显式 re-export；Crate 内部协作统一使用 `pub(crate)` 或私有。
4. **统一标准文件名**：配置放 `config.rs`、错误放 `error.rs`、对外 DTO 放 `dto.rs`、抽象接口放 `traits.rs`（或 `traits/`）。
5. **测试目录规范**：
   - 白盒单测放对应源文件末尾 `#[cfg(test)] mod tests`；测试体超过 ~200 行可拆为同目录 `tests.rs` 并通过 `#[cfg(test)] mod tests;` 引入。
   - 黑盒集成/契约测试放 `crates/<name>/tests/*.rs`；共享测试夹具放 `tests/common/mod.rs`（避免 Cargo 将其误编译为独立测试二进制）。
   - 跨进程/全链路 E2E 测试集中放 `crates/schedar/tests/`。

### 4.2 8 个 Crate 的标准目标目录结构

以下为符合本规范的目标蓝图（标记 `[v0.2+]` 为后续演进槽位）：

```text
crates/schedar-core/
└── src/
    ├── lib.rs          # 薄门面导出
    ├── constants.rs    # 默认值与时间参数
    ├── error.rs        # CoreError
    ├── models.rs       # [v0.2+ 超阈值时拆为 models/{mod,job,workflow,execution,worker}.rs]
    ├── state.rs        # 三层状态机校验
    ├── schedule.rs     # Cron / DST 下次触发时间
    └── retry.rs        # 指数退避计算

crates/schedar-proto/
├── build.rs            # tonic-build（connect_stream 重命名）
└── src/
    ├── lib.rs          # 生成代码导出 + 薄门面
    └── convert.rs      # proto <-> schedar-core 双向转换

crates/schedar-storage/
├── src/
│   ├── lib.rs          # 薄门面导出
│   ├── error.rs        # StorageError（从 traits.rs 拆出，或与 traits/ 配套）
│   ├── backend.rs      # StorageBackend 枚举与 connect() 工厂
│   ├── common.rs       # 双后端共享编解码与辅助函数
│   ├── traits.rs       # [v0.2+ 超 ~30 方法时拆为 traits/{mod,job,execution,worker,log,secret,workflow}.rs]
│   ├── sqlite/         # SQLite 实现按领域拆分
│   │   ├── mod.rs      # SqliteStore 结构与连接池
│   │   ├── migrate.rs
│   │   ├── namespaces.rs
│   │   ├── jobs.rs
│   │   ├── executions.rs
│   │   ├── dispatch.rs
│   │   ├── workers.rs
│   │   └── logs.rs
│   └── postgres/       # PostgreSQL 实现与 sqlite/ 镜像对称
│       ├── mod.rs      # PostgresStore 结构与连接池
│       ├── migrate.rs
│       ├── namespaces.rs
│       ├── jobs.rs
│       ├── executions.rs
│       ├── dispatch.rs
│       ├── workers.rs
│       └── logs.rs
└── tests/
    ├── common/mod.rs   # 共享存储契约测试套件
    ├── sqlite_store.rs
    └── postgres_store.rs   # [v0.2+ CI Postgres 服务测试]

crates/schedar-scheduler/
├── src/
│   ├── lib.rs          # 薄门面导出
│   ├── config.rs       # SchedulerConfig
│   ├── error.rs        # SchedulerError
│   ├── service.rs      # SchedulerService / SchedulerHandle
│   ├── hub.rs          # ControlHub / LogHub
│   ├── worker_registry.rs
│   ├── trigger.rs
│   ├── dispatcher.rs
│   ├── reaper.rs
│   └── grpc/           # gRPC 服务端按职责拆分
│       ├── mod.rs      # WorkerGrpcService
│       ├── auth.rs     # Bearer / mTLS 鉴权
│       ├── stream.rs   # 双向流读写与连接生命周期
│       └── handlers.rs # Register / Heartbeat / DispatchAck / Log / Complete / Drain
└── tests/
    └── scheduler_tests.rs

crates/schedar-worker/
└── src/
    ├── lib.rs          # 薄门面导出
    ├── config.rs       # WorkerConfig
    ├── error.rs        # WorkerError
    ├── log_buffer.rs   # 脱敏、合批、截断、背压
    ├── runtime/        # WorkerAgent 按状态机阶段拆分
    │   ├── mod.rs      # WorkerAgent 主循环与退避
    │   ├── session.rs  # 建连、注册、心跳与对账
    │   ├── dispatch.rs # 任务受理、执行驱动与结果上报
    │   └── drain.rs    # 优雅排空与两阶段收尾
    └── executors/      # 执行器插件化目录
        ├── mod.rs      # ExecutorContext / ExecutionResult / 注册分发
        ├── shell.rs
        └── http.rs     # [v0.2+ 新增 docker.rs / k8s.rs / grpc.rs]

crates/schedar-api/
├── src/
│   ├── lib.rs          # 薄门面导出
│   ├── bridge.rs       # SchedulerBridge + NoopBridge
│   ├── state.rs        # AppState + Prometheus handle
│   ├── router.rs       # 路由与中间件
│   ├── dto.rs          # HTTP 请求/响应 DTO
│   ├── error.rs        # ApiError 统一映射
│   ├── openapi.rs      # utoipa OpenAPI 生成
│   ├── ui.rs           # rust-embed 静态资源托管
│   └── handlers/       # 按 API 资源分组拆分
│       ├── mod.rs
│       ├── health.rs   # /healthz /readyz /metrics /openapi.json /stats
│       ├── namespaces.rs
│       ├── jobs.rs
│       ├── executions.rs
│       ├── logs.rs     # REST 历史查询 + SSE 实时流
│       └── workers.rs
└── tests/
    ├── common/mod.rs   # MockStorage / TestBridge 夹具
    └── api_tests.rs

crates/schedar-cli/
└── src/
    ├── lib.rs          # 薄门面导出
    ├── main.rs         # schedarctl 入口
    ├── cli.rs          # clap 子命令定义
    ├── client.rs       # HTTP / SSE 客户端
    └── output.rs       # 表格 / JSON 渲染

crates/schedar/
├── src/
│   ├── main.rs         # 薄入口（解析参数、初始化日志、分发命令）
│   ├── cli.rs          # standalone / server / worker / migrate 参数定义
│   ├── bridge.rs       # SchedulerHandleBridge 适配器
│   ├── net.rs          # TcpListenerStream / normalize_loopback_addr
│   └── commands/       # 运行模式编排
│       ├── mod.rs
│       ├── standalone.rs
│       ├── server.rs
│       ├── worker.rs
│       └── migrate.rs
└── tests/
    └── standalone_e2e.rs
```

### 4.3 当前 v0.1 代码目录体检（已全部重构达标）

对照上述规范，v0.1 原先超标的 **7 处** 文件已全部完成拆分并验证通过：

| 原文件 | 原行数 | 重构后目录/文件 | 当前结果 |
| :--- | ---: | :--- | :--- |
| `crates/schedar-storage/src/sqlite.rs` | 2,325 | `src/sqlite/{mod,migrate,namespaces,jobs,schedule,executions,dispatch,workers,maintenance,logs,rows}.rs` | 最大单文件 444 行（已删原文件） |
| `crates/schedar-storage/src/postgres.rs` | 1,998 | `src/postgres/{mod,migrate,namespaces,jobs,schedule,executions,dispatch,workers,maintenance,logs,rows}.rs` | 最大单文件 375 行（已删原文件） |
| `crates/schedar-api/src/handlers.rs` | 903 | `src/handlers/{mod,health,namespaces,jobs,executions,logs,workers}.rs` | 最大单文件 405 行（已删原文件） |
| `crates/schedar-worker/src/runtime.rs` | 818 | `src/runtime/{mod,session,dispatch,drain}.rs` | 最大非测试 333 行（已删原文件） |
| `crates/schedar/src/main.rs` | 763 | `main.rs`（29L）+ `cli.rs` + `bridge.rs` + `net.rs` + `commands/` | 最大单文件 348 行 |
| `crates/schedar-scheduler/src/grpc_server.rs` | 687 | `src/grpc/{mod,auth,stream,handlers}.rs` | 最大单文件 475 行（已删原文件） |
| `crates/schedar-storage/src/lib.rs` | 273 | 将 `StorageBackend` 迁至 `src/backend.rs` | `lib.rs` 降至 14 行 |

> 同时已补齐：`schedar-proto/src/convert.rs`、`schedar-storage/src/error.rs`、`schedar-scheduler/src/{config,error}.rs`、`schedar-cli/src/output.rs`、`schedar-api/tests/common/mod.rs`。所有非测试源码文件均 ≤ 500 行，且非测试代码 `.unwrap()` / `.expect()` / `panic!()` / `todo!()` / `unimplemented!()` / `unbounded_channel` 均为 **0 处**。

---

## 5. 各 Crate 内部模块架构详解

### 5.1 `crates/schedar-core`
| 文件 | 职责 |
| :--- | :--- |
| `constants.rs` | 默认命名空间/分组、协议版本与统一时间参数（`prefetch_window`、`claim_ttl`、`dispatch_ack_timeout`、`heartbeat_interval`、`lease_ttl`、`cancel_grace_period`） |
| `models.rs` | 核心实体与枚举（`Namespace`、`Job`、`Execution`、`TaskInstance`、`TaskAttempt`、`TaskLogChunk`、`Worker`、`SchedulerNode`、`ClusterStats` 等） |
| `state.rs` | `Execution` / `TaskInstance` / `TaskAttempt` 三层状态机合法迁移校验 |
| `schedule.rs` | 基于 `croner` + `chrono-tz` 的 Cron / 一次性下次触发时间计算（含 DST 语义处理） |
| `retry.rs` | 指数退避与上限裁剪计算 |
| `error.rs` | 领域错误枚举（`CoreError`） |

### 5.2 `crates/schedar-proto`
| 文件 | 职责 |
| :--- | :--- |
| `build.rs` | 通过 `tonic-build` 编译 `proto/schedar/worker/v1/worker.proto`；因客户端 `connect` 与 Tonic 建连方法重名，仅将生成客户端流方法重命名为 `connect_stream`（线路径仍为 `/schedar.worker.v1.WorkerService/Connect`） |
| `lib.rs` | 导出 `v1` 生成类型及与 `schedar-core` 枚举间的 `From` / `TryFrom` 转换 |

### 5.3 `crates/schedar-storage`
| 文件 | 职责 |
| :--- | :--- |
| `traits.rs` | 抽象 `Storage` Trait、错误类型（`StorageError`）与具名请求/响应 DTO |
| `common.rs` | 双后端共用的枚举编解码、JSON 解析与时间转换辅助函数 |
| `sqlite.rs` | `SqliteStore` 实现与嵌入 `migrations/sqlite/` 的迁移执行器 |
| `postgres.rs` | `PostgresStore` 实现（`FOR UPDATE SKIP LOCKED`）与嵌入 `migrations/postgres/` 的迁移执行器 |
| `lib.rs` | `StorageBackend` 枚举与按 URL scheme 分发的 `connect(database_url)` 工厂 |

### 5.4 `crates/schedar-scheduler`
| 文件 | 职责 |
| :--- | :--- |
| `service.rs` | `SchedulerService` 生命周期编排、`SchedulerConfig` 与可克隆控制句柄 `SchedulerHandle` |
| `trigger.rs` | 两级触发引擎：周期预加载到期计划 + 内存 `DelayQueue` 精确定时触发 |
| `dispatcher.rs` | 本地流派发循环：按本节点在线 Worker 槽位/能力认领 `ready` 任务并零跳直推 |
| `reaper.rs` | 超时租约回收、到期重试晋升与 `scheduler_nodes` 心跳续租 |
| `worker_registry.rs` | `LocalWorkerRegistry`：维护本节点直连 Worker 出站流、槽位预留/释放/对账与 `GoAway` 广播 |
| `hub.rs` | `ControlHub`（任务唤醒与取消推流）与 `LogHub`（按 `attempt_id` 的实时日志与终态广播） |
| `grpc_server.rs` | `WorkerGrpcService` 双向流服务端与 Bearer Token 鉴权 |

### 5.5 `crates/schedar-worker`
| 文件 | 职责 |
| :--- | :--- |
| `config.rs` | `WorkerConfig` 参数定义与启动校验 |
| `error.rs` | `WorkerError` 结构化错误 |
| `runtime.rs` | `WorkerAgent`：重连退避、注册、心跳与活跃任务对账、派发受理/拒绝、取消路由、优雅排空 |
| `log_buffer.rs` | `SecretRedactor`（`aho-corasick` 原文 + Base64 脱敏）、分块合批、字节上限截断与背压丢弃计数 |
| `executors/mod.rs` | 统一执行器上下文（`ExecutorContext`）、结果（`ExecutionResult`）与分发入口 |
| `executors/shell.rs` | Shell / Command 执行器：环境变量注入、独立进程组隔离、超时与两阶段 `SIGTERM → SIGKILL` |
| `executors/http.rs` | HTTP 执行器：方法/请求头/JSON 体校验、期望状态码判定、完整错误链保留与响应脱敏捕获 |

### 5.6 `crates/schedar-api`
| 文件 | 职责 |
| :--- | :--- |
| `bridge.rs` | 解耦控制面的 `SchedulerBridge` Trait 与测试用 `NoopBridge` |
| `state.rs` | `AppState`（`Arc<dyn Storage>`、`Arc<dyn SchedulerBridge>`、Prometheus handle） |
| `router.rs` | Axum 路由注册、CORS / Trace 中间件与 SPA fallback 边界（`/api/*` 404 返回 JSON） |
| `handlers.rs` | 探针、统计、Namespace、Job CRUD/触发、Execution 查询/取消、Worker 列表与 SSE 实时日志（历史回填 + 去重 + 终态收尾） |
| `dto.rs` | HTTP 请求/响应 DTO 与查询参数结构体 |
| `error.rs` | `ApiError` 到 HTTP 状态码与 `{ code, message }` 的统一映射 |
| `openapi.rs` | 基于 `utoipa` 自动生成 `/api/v1/openapi.json` |
| `ui.rs` | `rust-embed` 托管 `../../ui/dist` 与 MIME 类型推断 |

### 5.7 `crates/schedar-cli`
| 文件 | 职责 |
| :--- | :--- |
| `client.rs` | `SchedarClient`：封装 REST 请求、URL 编码与 SSE 日志流消费 |
| `cli.rs` | `clap` 子命令（`jobs`、`executions`、`workers`、`logs`）与表格/JSON 输出 |
| `main.rs` | `schedarctl` 二进制入口 |

### 5.8 `crates/schedar`
| 文件 | 职责 |
| :--- | :--- |
| `main.rs` | **Composition Root**：实现 `SchedulerHandleBridge`、TCP 监听器流包装、回环地址归一化，并编排 `standalone` / `server` / `worker` / `migrate` 四种运行模式与 `Ctrl-C`/`SIGTERM` 优雅停机 |

---

## 6. 核心跨模块运行链路

```mermaid
sequenceDiagram
    participant T as trigger.rs
    participant DB as schedar-storage
    participant D as dispatcher.rs
    participant G as grpc_server.rs
    participant W as WorkerAgent (runtime.rs)
    participant E as Executor + log_buffer
    participant API as schedar-api (SSE/REST)

    Note over T,E: 1. 定时触发与零跳派发
    T->>DB: claim_due_jobs() -> fire_job_schedule()
    T->>D: ControlHub::notify_task_ready()
    D->>DB: claim_ready_tasks_for_worker()
    D->>G: LocalWorkerRegistry::push(DispatchTask)
    G->>W: gRPC DispatchTask
    W-->>G: DispatchAck(accepted) + TaskStarted
    W->>E: 执行任务

    Note over E,API: 2. 实时日志与终态
    E->>W: 脱敏/分块 LogBatch（独立有界队列）
    W-->>G: gRPC LogBatch
    G->>DB: append_log_chunks()
    G->>API: LogHub::publish_log_chunks() -> SSE

    Note over API,E: 3. 取消与自愈
    API->>DB: request_cancel_execution()
    API->>G: SchedulerBridge::dispatch_cancel()
    G->>W: gRPC CancelTask(grace_period_ms)
    W->>E: SIGTERM -> grace -> SIGKILL
```

### 四种运行模式的装配差异

| 子命令 | 进程内组件 | 典型用途 |
| :--- | :--- | :--- |
| `schedar standalone` | SQLite/PG + `SchedulerService` + Tonic gRPC + Axum HTTP/UI + 内嵌 `WorkerAgent` | 本地体验、单机部署、端到端验证 |
| `schedar server` | PostgreSQL/SQLite + `SchedulerService` + Tonic gRPC + Axum HTTP/UI | 生产 HA 控制面集群（多副本水平扩展） |
| `schedar worker` | 独立 `WorkerAgent`（连接远端 Scheduler gRPC） | 业务执行节点、弹性扩缩容执行池 |
| `schedar migrate` | `StorageBackend::connect` + `migrate()` + `ensure_default_namespace()` | 发布前数据库 schema 迁移（InitContainer / CI） |

---

## 7. 构建、静态嵌入与交付架构

Schedar 的交付目标是**零外部运行时文件的单二进制**：

1. **Protobuf 代码生成**：`proto/schedar/worker/v1/worker.proto` → `crates/schedar-proto/build.rs`（`tonic-build`）→ 编译期生成 gRPC client/server。
2. **SQL 迁移嵌入**：`migrations/postgres/*.sql` 与 `migrations/sqlite/*.sql` → `include_str!` + `MigrationSource` 嵌入 `schedar-storage`（不依赖 `sqlx::migrate!` 编译期连库宏，离线构建友好）。
3. **Web UI 嵌入**：`ui/dist/**` → `rust-embed` 编译期打包进 `schedar-api`（零 CDN、离线即用）。
4. **最终产物**：`schedar`（服务端 + Agent + 迁移 + UI 一体化二进制）与 `schedarctl`（轻量远程管理 CLI）。

---

## 8. 功能演进落点地图（v0.1 → v0.2 → v0.3）

在不破坏既有 Crate DAG 与分层边界的前提下，后续特性按以下位置演进：

| 里程碑 | 特性 | 主要落点 |
| :--- | :--- | :--- |
| `v0.2` | PostgreSQL `LISTEN/NOTIFY` 跨节点唤醒与取消 | `schedar-storage/src/postgres.rs`、`schedar-scheduler/src/{dispatcher,reaper}.rs` |
| `v0.2` | 广播（Broadcast）与静态分片（Sharding）展开 | `schedar-core`（模型/校验）、`schedar-storage`（展开事务）、`schedar-scheduler/src/trigger.rs` |
| `v0.2` | Secret 信封加密与派发期注入 | `migrations/`、`schedar-storage`（`SecretStore` 子 Trait）、`schedar-scheduler/src/dispatcher.rs`、`schedar-api` |
| `v0.2` | mTLS、RBAC、API Key | `schedar-scheduler/src/grpc_server.rs`、`schedar-api` 中间件、`schedar-worker/src/runtime.rs` |
| `v0.2` | Docker / K8s Job / gRPC 执行器 | `schedar-worker/src/executors/{docker,k8s,grpc}.rs`（通过执行器注册表接入） |
| `v0.2` | OpenTelemetry 分布式追踪 | `schedar`（OTLP 初始化）、`schedar-api`、`schedar-scheduler`、`schedar-worker`（`traceparent` 透传） |
| `v0.3` | MapReduce 动态子任务与 DAG 工作流引擎 | `schedar-core`（DAG 校验）、`schedar-storage`（`WorkflowStore`）、`schedar-scheduler/src/dag.rs`（新增）、`proto/`（`SpawnSubtasks` 已预留） |
| `v0.3` | 多语言 Worker SDK | 顶层 `sdks/{go,python,node,java}/`，统一消费 `proto/schedar/worker/v1/worker.proto` |
| `v0.3` | 部署清单与性能基准 | 顶层 `deploy/`、`benches/`、`.github/workflows/` |
