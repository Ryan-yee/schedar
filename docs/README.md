# Schedar 设计文档

**Schedar** 是一个使用 Rust 编写的开源、生产就绪分布式作业调度系统，面向 **Cron / 一次性定时、广播 / 分片 / MapReduce、DAG 工作流** 场景。核心目标是以**单二进制开箱即用、低资源占用、语言无关、原生高可用**的方式，替代部署沉重或生态强绑定的传统调度平台。

## RFC 目录

| 文档 | 状态 | 覆盖范围 | 里程碑 |
| :--- | :--- | :--- | :--- |
| [RFC-0001: 核心架构与演进设计](./rfcs/0001-architecture.md) | Draft / 待评审 | 系统定位、整体架构、两级触发与本地流派发、租约/Fencing、HA 故障矩阵、安全与可观测性、Rust Workspace 规划 | `v0.1` – `v0.3` |
| [RFC-0002: 领域模型、状态机与数据库 Schema](./rfcs/0002-domain-and-schema.md) | Draft / 待评审 | 核心实体 ER、三层状态机、Broadcast/Shard/MapReduce/DAG 展开规则、PostgreSQL 完整 DDL、SQLite 适配、热路径 SQL、归档策略 | `v0.1` – `v0.3` |
| [RFC-0003: Scheduler ↔ Worker gRPC 双向流协议](./rfcs/0003-worker-grpc-protocol.md) | Draft / 待评审 | 单流多路复用协议、连接生命周期、完整 `worker.proto` 定义、槽位拒绝语义、两阶段取消、日志背压/脱敏/截断、重连与任务领养 | `v0.1` – `v0.3` |
| [开发规范与代码质量要求 (DEVELOPMENT.md)](./DEVELOPMENT.md) | Active | Workspace 分层 DAG、SOLID 原则落地、Rust 质量与零 Panic 约束、Tokio 并发规范、分布式红线、安全、测试分层与门禁 | 全版本 |
| [仓库架构设计 (REPO_ARCHITECTURE.md)](./REPO_ARCHITECTURE.md) | Active | Monorepo 顶层布局、8-Crate 依赖拓扑与依赖预算、模块映射、核心运行链路、静态嵌入交付与 v0.1–v0.3 演进落点 | 全版本 |

## 核心设计不变量（Core Invariants）

所有实现与后续 RFC 必须共同遵守以下不变量：

| 不变量 | 约定 |
| :--- | :--- |
| **无状态控制面** | Scheduler 节点不持有不可重建的持久状态；生产 HA 依赖 PostgreSQL，不引入 ZooKeeper / etcd / 自研 Raft |
| **统一执行管线** | `Job`（单任务）与 `Workflow`（DAG）共用 `Execution → TaskInstance → TaskAttempt` 三层执行模型，不维护两套内核 |
| **全局 ID 策略** | 所有业务主键统一使用时间有序的 **UUIDv7**，避免跨表关联冲突并提升 B-Tree 局部性 |
| **At-least-once + Fencing** | 任务派发为至少一次语义；每次执行分配唯一 `attempt_id`，所有状态与结果回写均校验 `current_attempt_id = $attempt_id`，杜绝脑裂双写 |
| **零跳本地流派发** | 每台 Scheduler 仅认领可由**自身已连接 Worker** 执行的 `ready` 任务，直接经本地 gRPC 流下发，避免 Scheduler 间二次转发 |
| **双后端隔离演进** | `schedar-storage` 定义统一 `Storage` trait，分别维护 `migrations/postgres/` 与 `migrations/sqlite/`，不做有损 SQL 自动翻译 |
| **协议向后兼容** | Worker 协议采用 `proto3`（`schedar.worker.v1`），仅允许增量演进字段，并通过能力协商（`capabilities`）与 `go_away` 支持滚动升级 |

## 统一默认时间参数

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `prefetch_window` | `5s` | 触发器预加载未来到期任务的时间窗口 |
| `claim_ttl` | `15s` | Scheduler 对待触发计划的短期认领租约 |
| `dispatch_ack_timeout` | `15s` | 派发任务后等待 Worker 返回 `DispatchAck` 的超时时间 |
| `heartbeat_interval` | `10s` | Worker 心跳上报周期 |
| `lease_ttl` | `30s` | `dispatched` / `running` 任务的数据库租约有效期 |
| `cancel_grace_period` | `10s` | 两阶段取消中从 `SIGTERM` 到 `SIGKILL` 的宽限时间 |

## 评审说明

以上文档当前处于 **Draft / 待评审** 状态。评审通过后，将按照 RFC-0001 中的 Workspace 划分初始化 Rust 工程骨架，优先落地 `v0.1` 单二进制最小闭环。
