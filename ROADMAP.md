# Roadmap

This document outlines the direction and planned milestones for **Schedar**.

> Current release: **`v0.3.1`**
>
> Items beyond `v0.3.x` are directional and subject to reprioritization based on production usage and community feedback.

---

## Guiding Principles

All roadmap work preserves Schedar's core architectural invariants (see [Architecture Overview](./docs/architecture.md)):

- **Single-binary simplicity**: Standalone SQLite mode works out of the box with zero external dependencies and an embedded, offline-capable Web UI.
- **Stateless multi-node HA**: Control-plane nodes hold no unrecoverable local state. Production HA relies strictly on PostgreSQL—no ZooKeeper, etcd, or custom Raft clusters.
- **Zero-hop local push dispatch**: Schedulers claim ready tasks only for their directly connected gRPC workers and push them immediately over bidirectional streams.
- **Symmetric dual storage**: SQLite and PostgreSQL share a unified storage contract with independently maintained migrations and identical fencing/idempotency semantics.

---

## Shipped Milestones

Full release notes are maintained in [`CHANGELOG.md`](./CHANGELOG.md).

- [x] **`v0.1.0` — Core Engine & Single-Binary Loop**
  - Single-binary deployment modes (`standalone`, `server`, `worker`, `migrate`), two-stage trigger engine (`DelayQueue` + DB prefetch), Cron/DST and one-shot triggers, `allow`/`forbid` concurrency, `current_attempt_id` fencing, gRPC bidirectional worker protocol, `shell`/`http` executors with secret redaction, SSE live logs, `schedarctl`, OpenAPI 3.1, Prometheus `/metrics`, and embedded Vite + React Web UI.
- [x] **`v0.2.0` — Production HA, Security & Observability**
  - PostgreSQL `LISTEN/NOTIFY` cross-node wakeup and cancellation, stale worker offline sweeping, `broadcast`/`shard`/`map_reduce` dispatch modes, full misfire (`ignore`/`fire_once`/`fire_all`) and concurrency (`replace`/`queue`) policies, AES-256-GCM envelope-encrypted secrets, optional RBAC/API keys/audit logs, worker gRPC TLS/mTLS, `grpc`/`docker`/`k8s_job` executors, transactional outbox alerts (`webhook`/`feishu`/`slack`/`dingtalk`), W3C `traceparent` + OTLP/HTTP trace export, and `file://`/`s3://` NDJSON cold log archiving.
- [x] **`v0.3.x` — DAG Workflows, Operations & Multi-Language SDKs**
  - DAG workflow engine with immutable `workflow_versions`, UI-invariant SHA-256 checksums, conditional fan-in edges, `skipped` cascades, and declarative `dynamic_map` (ForEach) sliding concurrency windows.
  - Execution rerun (`from_failed`/`from_nodes` with output reuse), DST-aware batch backfills, persisted `TaskProgress`, HMAC-SHA256 inbound webhook triggers, cross-workflow terminal event triggers, online worker drain/resume, and `--retention-days` history GC.
  - Interactive SVG DAG editor, live execution topology drawer, task progress bars, `Backfills`/`Triggers` views, and 6 official Worker SDKs (Rust, Go, Python, Java, C++, C#) verified by a unified conformance suite (see [Multi-Language SDKs](./docs/sdks.md)).

---

## `v0.4` — Production Readiness, Multi-Tenant Governance & GitOps *(Next)*

The focus of `v0.4` shifts from expanding core primitives to making Schedar operationally rock-solid for multi-team production deployments.

### Stateless HA & Cloud-Native Delivery
- [ ] **Sticky-less cross-node SSE log streaming**: Broadcast live log chunks across control-plane replicas via PostgreSQL `LISTEN/NOTIFY` (with DB tail fallback) so any `schedar server` behind a load balancer can stream active attempts.
- [ ] **Official deployment manifests under `deploy/`**:
  - Helm Chart supporting `migrate` Job/InitContainer, multi-replica `server`, independent `worker` Deployment, HPA/PDB, and Prometheus `ServiceMonitor`.
  - Production Docker Compose setup (PostgreSQL + multiple servers + workers) and `systemd` unit files.
  - Pre-built Grafana dashboard JSON covering scheduling lag, dispatch latency, worker saturation, and alert deliveries.
- [ ] **Benchmark suite (`benches/`)**: Reproducible benchmarks for trigger lag, dispatch latency, and large DAG expansion throughput on both SQLite and PostgreSQL.
- [ ] **Observability completeness**: Add remaining Prometheus metrics (`schedar_dispatch_latency_seconds`, `schedar_executions_total`, `schedar_task_attempts_total`), log keyword search, and retention policy visibility in the Web UI.

### Multi-Tenant Security & Governance
- [ ] **Namespace-scoped RBAC**: Bind API keys and principals to specific namespaces so `viewer`, `operator`, and `admin` roles are isolated per team/project.
- [ ] **SSO / OIDC integration**: Connect the Web UI and `schedarctl` to enterprise identity providers (Keycloak, Okta, GitHub, Feishu, etc.) with claim-to-role and namespace mapping.
- [ ] **Secret master key rotation**: Support multi-version master keys for decryption and online re-encryption via `schedar rotate-key`.

### GitOps & Declarative Configuration
- [ ] **Declarative resource schemas**: Define Jobs, Workflows, Alert Channels, and Triggers in version-controlled YAML/TOML manifests.
- [ ] **Declarative CLI workflow**: Add `schedarctl apply -f`, `schedarctl diff`, and `schedarctl export` to enable Git-reviewed CI/CD management.

### Architecture & Codebase Modularity
- [ ] **Decompose the `Storage` trait**: Split `Storage` into domain-focused sub-traits (`NamespaceStore`, `JobStore`, `WorkflowStore`, `ExecutionStore`, `WorkerStore`, `SecretStore`, `AlertStore`, `BackfillStore`) following the Interface Segregation Principle.
- [ ] **Modularize oversized source files**: Break up large files (`crates/schedar-storage/src/sqlite/workflows.rs`, `crates/schedar-storage/src/postgres/workflows.rs`, `crates/schedar-core/src/dag.rs`, `ui/src/components/DagEditor.tsx`, and `ui/src/components/JobModal.tsx`) into cohesive submodules to lower contributor friction.

---

## `v0.5` — Advanced Orchestration & Ecosystem

### Smarter Dispatch & Concurrency Controls
- [ ] **Worker load-balancing strategies**: Support least-loaded, round-robin, and resource-aware placement instead of filling candidate workers sequentially.
- [ ] **Named concurrency pools & rate limits**: Share concurrency caps across jobs and workflows (for example, protecting a shared database or third-party API).
- [ ] **Task-level operational controls**: Manually skip, mark succeeded, or retry an individual task instance without rerunning the entire execution.

### Advanced Workflow Primitives
- [ ] **Holiday / blackout calendars**: Exclude business holidays or maintenance windows from Cron schedules.
- [ ] **SLA threshold alerting**: Emit warnings when executions exceed expected duration without force-killing them via `timeout_ms`.
- [ ] **Approval & signal wait nodes**: Pause DAG execution pending human approval or an external callback signal.
- [ ] **Sub-workflow composition**: Reuse versioned workflows as callable nodes inside parent DAGs.

### Ecosystem & Integrations
- [ ] **Official TypeScript / Node.js Worker SDK**: Add a 7th official SDK verified against the shared 6-test conformance suite.
- [ ] **External KMS backends**: Integrate HashiCorp Vault, AWS KMS, and GCP KMS for envelope encryption key management.

---

## Non-Goals

To keep Schedar focused and lightweight, the following remain intentionally out of scope:

- **Cluster compute/resource scheduling**: CPU/GPU/memory bin-packing and pod placement are delegated to Kubernetes, Slurm, or similar orchestrators.
- **Durable code-replay execution**: Unlike Temporal or Restate, Schedar tracks state at `Execution`, `TaskInstance`, and `TaskAttempt` boundaries rather than replaying deterministic workflow code.
- **Sub-millisecond high-QPS message queuing**: Schedar optimizes for durable second-to-day job scheduling and DAG orchestration, not 100k+ QPS in-memory queue throughput.

---

## Feedback & Contributions

If you have use cases, RFC proposals, or want to help build any item on this roadmap, see [`CONTRIBUTING.md`](./CONTRIBUTING.md) and open an issue or discussion on GitHub.
