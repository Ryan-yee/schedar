# Schedar

**Schedar** 是一个使用 Rust 编写的开源分布式作业调度系统，面向 **Cron / 一次性定时** 与多执行器任务编排场景，以**单二进制开箱即用、低资源占用、零外部 CDN 内嵌 Web UI、原生高可用演进能力**为设计目标。

> 当前版本：**`v0.1.0`**（核心调度、Worker、双后端存储、REST/SSE API、CLI 与内嵌 UI 最小闭环）。

---

## v0.1 核心特性

- **单二进制开箱即用**：提供 `standalone`（控制面 + 内嵌 Worker）、`server`（纯控制面）、`worker`（独立执行节点）、`migrate`（数据库迁移）四种运行模式。
- **双存储后端**：通过 `schedar-storage` 统一 `Storage` trait 隔离演进，编译期嵌入 SQLite 与 PostgreSQL 独立迁移脚本，零外部运行时文件依赖。
- **定时调度与执行模型**：支持 Cron（含 `chrono-tz` 时区与 DST 语义）、一次性（`once`）与手动触发（`none`），基于 `Execution → TaskInstance → TaskAttempt` 三层状态机与 `current_attempt_id` Fencing Token 校验保证幂等与防脑裂。
- **gRPC 双向流 Worker**：基于 `schedar.worker.v1` 单流多路复用协议实现零跳本地流派发、可选 Bearer Token 鉴权、心跳与槽位对账、断线重连退避、优雅排空（`GoAway` / `Drain`）与超时租约回收。
- **内置执行器与日志脱敏**：支持 `shell`（独立进程组隔离与两阶段 `SIGTERM → SIGKILL` 取消）和 `http` 执行器；日志缓冲支持 `aho-corasick` 原文与 Base64 密钥脱敏（`***REDACTED***`）、分块合批与字节上限截断。
- **可观测性与控制面 API**：提供 Axum REST API、SSE 实时日志流（历史回填 + 去重 + 终态收尾）、自动生成的 OpenAPI（`/api/v1/openapi.json`）、Prometheus 指标（`/metrics`）以及 `/healthz`、`/readyz` 探针。
- **零 CDN 内嵌 Web UI 与 CLI**：通过 `rust-embed` 内嵌离线可用的管理界面，并附带 `schedarctl` 命令行客户端。

---

## 快速开始

### 1. 一键启动单机模式（`standalone`）

```bash
cargo run --bin schedar -- standalone
```

默认配置：
- HTTP / Web UI：`http://127.0.0.1:8080`
- OpenAPI Schema：`http://127.0.0.1:8080/api/v1/openapi.json`
- gRPC Worker 端点：`http://127.0.0.1:50051`
- 数据库：`sqlite://./schedar.db?mode=rwc`

### 2. 分离部署模式（`migrate` / `server` / `worker`）

```bash
# 执行数据库迁移并确保 default 命名空间存在
cargo run --bin schedar -- migrate \
  --database-url postgres://user:pass@127.0.0.1:5432/schedar

# 启动控制面（HTTP + gRPC + Scheduler）
cargo run --bin schedar -- server \
  --database-url postgres://user:pass@127.0.0.1:5432/schedar \
  --http-addr 0.0.0.0:8080 \
  --grpc-addr 0.0.0.0:50051 \
  --worker-token change-me

# 启动独立 Worker 节点
cargo run --bin schedar -- worker \
  --server http://127.0.0.1:50051 \
  --worker-key worker-01 \
  --group default \
  --max-slots 8 \
  --executors shell,http \
  --token change-me
```

### 3. 使用 `schedarctl` 与 REST API

```bash
# 创建 Shell 任务
curl -sS -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "hello-shell",
    "schedule_kind": "none",
    "executor_type": "shell",
    "executor_config": { "script": "echo hello-schedar" }
  }'

# 查看任务与 Worker
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 jobs list
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 workers list

# 手动触发、查看执行详情、取消与查看/跟踪日志
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 jobs trigger <job-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions list
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions get <execution-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 logs <attempt-id>
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 logs <attempt-id> --follow
cargo run --bin schedarctl -- --server http://127.0.0.1:8080 executions cancel <execution-id>
```

所有 CLI 命令均支持 `--json` 输出原始 JSON，也可通过 `SCHEDAR_SERVER` 环境变量指定控制面地址。

---

## Workspace 架构

仓库采用严格单向依赖的分层 Monorepo Workspace，共包含 8 个 Crate：

| Crate | 职责 |
| :--- | :--- |
| `schedar-core` | 纯领域模型、枚举、三层状态机、Cron/DST 计算、重试退避与统一常量（零 I/O） |
| `schedar-proto` | `proto/schedar/worker/v1/worker.proto` 代码生成与 `schedar-core` 枚举双向转换 |
| `schedar-storage` | `Storage` trait、`StorageBackend` 与 SQLite / PostgreSQL 双后端实现及内嵌迁移 |
| `schedar-scheduler` | 触发引擎、本地流派发器、租约回收器、Worker 注册表、`ControlHub`/`LogHub` 与 gRPC 服务端 |
| `schedar-worker` | Worker 连接状态机、槽位对账、脱敏日志缓冲、`shell` 与 `http` 执行器 |
| `schedar-api` | Axum REST/SSE API、OpenAPI、Prometheus 指标、`SchedulerBridge` 与 `rust-embed` 内嵌 UI |
| `schedar-cli` | `schedarctl` 远程管理命令行客户端（仅通过 HTTP/SSE 交互） |
| `schedar` | Composition Root：依赖装配、端口绑定与 `standalone` / `server` / `worker` / `migrate` 优雅停机 |

顶层共享契约与资产目录：
- `proto/`：gRPC / Protobuf 契约单一事实源
- `migrations/`：`postgres/` 与 `sqlite/` 独立演进的 SQL 迁移脚本
- `ui/`：**Vite + React + TypeScript** 前端工程（开发期 `npm run dev` 热更新并代理 `/api`；构建产物输出至 `ui/dist/`，经 `rust-embed` 内嵌进单二进制）

### 前端开发（可选）

普通使用与 `cargo build` 无需安装 Node.js（仓库已包含预构建的 `ui/dist/`）。如需修改 Web UI：

```bash
cd ui && npm install
npm run dev      # 启动 Vite 开发服务器（代理 /api、/healthz、/readyz、/metrics 到 http://127.0.0.1:8080）
npm run build    # TypeScript 检查并构建到 ui/dist/，随后执行 cargo build --bin schedar 重新内嵌
```

---

## Docker 部署

```bash
docker build -t schedar:local .
docker run --rm -p 8080:8080 -p 50051:50051 -v schedar-data:/var/lib/schedar schedar:local
```

---

## 发布流程（GitHub Release）

仓库已配置 GitHub Actions CI（[`.github/workflows/ci.yml`](./.github/workflows/ci.yml)）与自动发布流水线（[`.github/workflows/release.yml`](./.github/workflows/release.yml)）：

1. 更新 `Cargo.toml` 中的 `[workspace.package] version` 与 [`CHANGELOG.md`](./CHANGELOG.md) 中对应版本章节；
2. 推送 SemVer 标签触发自动发布：

```bash
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin main --tags
```

流水线会自动校验标签与版本一致性、构建嵌入前端、交叉/原生编译 Linux 与 macOS（`amd64` / `arm64`）二进制压缩包与 `SHA256SUMS.txt`、发布 GitHub Release，并推送多架构容器镜像至 GHCR。

---

## 文档索引

- [文档总览 (`docs/README.md`)](./docs/README.md)
- [仓库架构设计 (`docs/REPO_ARCHITECTURE.md`)](./docs/REPO_ARCHITECTURE.md)
- [开发规范与代码质量要求 (`docs/DEVELOPMENT.md`)](./docs/DEVELOPMENT.md)
- [变更日志 (`CHANGELOG.md`)](./CHANGELOG.md)
- [RFC-0001: 核心架构与演进设计](./docs/rfcs/0001-architecture.md)
- [RFC-0002: 领域模型、状态机与数据库 Schema](./docs/rfcs/0002-domain-and-schema.md)
- [RFC-0003: Scheduler ↔ Worker gRPC 双向流协议](./docs/rfcs/0003-worker-grpc-protocol.md)

---

## License

[Apache-2.0](./LICENSE)
