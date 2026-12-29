//! Unified async `Storage` trait, DTOs, and error types for Schedar v0.1.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    AlertChannel, AlertChannelKind, AlertDelivery, AlertDeliveryStatus, AlertEventKind, ApiKey,
    AuditLog, Backfill, BackfillOrder, ClusterStats, ConcurrencyPolicy, DagDefinition,
    DispatchMode, Execution, ExecutionStatus, ExecutorType, Job, LogStream, MisfirePolicy,
    Namespace, RerunMode, Role, ScheduleKind, SchedulerNode, SecretMetadata, SecretRecord,
    TargetKind, TaskAttempt, TaskAttemptStatus, TaskInstance, TaskInstanceStatus, TaskLogChunk,
    TriggerKind, WebhookTrigger, Worker, WorkerStatus, Workflow, WorkflowTrigger,
    WorkflowTriggerStatus, WorkflowVersion,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use crate::error::{StorageError, StorageResult};

// ============================================================================
// Request / Filter / Result DTOs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateNamespace {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateJob {
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub enabled: bool,

    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub run_at: Option<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,

    pub executor_type: ExecutorType,
    pub executor_config: serde_json::Value,
    pub default_params: serde_json::Value,
    pub secret_refs: Vec<String>,
    pub dispatch_mode: DispatchMode,
    pub shard_total: i32,
    pub target_group: String,
    pub target_tags: Vec<String>,
    pub priority: i32,
    pub timeout_ms: i64,
    pub max_attempts: i32,
    pub retry_backoff_ms: i64,
    pub retry_backoff_factor: f64,
    pub retry_max_backoff_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateJob {
    pub description: Option<String>,
    pub enabled: Option<bool>,

    pub schedule_kind: Option<ScheduleKind>,
    /// Outer `Option`: `None` = keep existing, `Some(val)` = set column to `val`.
    pub cron_expr: Option<Option<String>>,
    pub timezone: Option<String>,
    pub run_at: Option<Option<DateTime<Utc>>>,
    pub next_fire_at: Option<Option<DateTime<Utc>>>,
    pub misfire_policy: Option<MisfirePolicy>,
    pub misfire_grace_ms: Option<i32>,
    pub max_misfire_catchup: Option<i32>,
    pub concurrency_policy: Option<ConcurrencyPolicy>,

    pub executor_type: Option<ExecutorType>,
    pub executor_config: Option<serde_json::Value>,
    pub default_params: Option<serde_json::Value>,
    pub secret_refs: Option<Vec<String>>,
    pub dispatch_mode: Option<DispatchMode>,
    pub shard_total: Option<i32>,
    pub target_group: Option<String>,
    pub target_tags: Option<Vec<String>>,
    pub priority: Option<i32>,
    pub timeout_ms: Option<i64>,
    pub max_attempts: Option<i32>,
    pub retry_backoff_ms: Option<i64>,
    pub retry_backoff_factor: Option<f64>,
    pub retry_max_backoff_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobFilter {
    pub namespace_id: Option<Uuid>,
    pub enabled: Option<bool>,
    pub name_contains: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// Subset of `jobs` fields returned by `claim_due_jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedJob {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub next_fire_at: DateTime<Utc>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FireScheduleRequest {
    pub job_id: Uuid,
    pub expected_next_fire_at: DateTime<Utc>,
    /// Scheduled slots to fire; empty signals `MisfirePolicy::Ignore` advance-only.
    pub scheduled_times: Vec<DateTime<Utc>>,
    pub new_next_fire_at: Option<DateTime<Utc>>,
    /// When `true` (e.g. `ScheduleKind::Once`), sets `enabled = false` and clears `next_fire_at`.
    pub disable_job: bool,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FireScheduleResult {
    Fired {
        executions: Vec<Execution>,
        tasks: Vec<TaskInstance>,
        canceled_attempts: Vec<CancelAffectedTask>,
    },
    SkippedMisfire {
        next_fire_at: Option<DateTime<Utc>>,
    },
    SkippedConcurrency {
        next_fire_at: Option<DateTime<Utc>>,
    },
    AlreadyFired {
        next_fire_at: Option<DateTime<Utc>>,
    },
    NotDueOrDisabled,
    StaleNextFireAt,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExecutionFilter {
    pub namespace_id: Option<Uuid>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    pub status: Option<ExecutionStatus>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionDetail {
    pub execution: Execution,
    pub tasks: Vec<TaskInstance>,
    pub attempts: Vec<TaskAttempt>,
}

/// Active attempt impacted by `request_cancel_execution` so the scheduler can push `CancelTask`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelAffectedTask {
    pub worker_id: Option<Uuid>,
    pub attempt_id: Uuid,
    pub task_instance_id: Uuid,
}

/// Claimed task bundled with its newly created `TaskAttempt` and execution metadata for gRPC push.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchedTaskRecord {
    pub task_instance: TaskInstance,
    pub attempt: TaskAttempt,
    pub namespace_name: String,
    pub traceparent: Option<String>,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteTaskRequest {
    pub task_instance_id: Uuid,
    pub attempt_id: Uuid,
    /// Terminal attempt status (`Succeeded`, `Failed`, `Canceled`, or `TimedOut`).
    pub status: TaskAttemptStatus,
    pub exit_code: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub output_json: Option<serde_json::Value>,
    pub metrics_json: Option<serde_json::Value>,
    pub finished_at: DateTime<Utc>,
    /// Pre-computed next `ready_at` timestamp when transitioning to `retry_wait`.
    pub retry_ready_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkflow {
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub enabled: bool,

    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub run_at: Option<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,

    pub dag: DagDefinition,
    pub created_by: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWorkflow {
    pub description: Option<String>,
    pub enabled: Option<bool>,

    pub schedule_kind: Option<ScheduleKind>,
    pub cron_expr: Option<Option<String>>,
    pub timezone: Option<String>,
    pub run_at: Option<Option<DateTime<Utc>>>,
    pub next_fire_at: Option<Option<DateTime<Utc>>>,
    pub misfire_policy: Option<MisfirePolicy>,
    pub misfire_grace_ms: Option<i32>,
    pub max_misfire_catchup: Option<i32>,
    pub concurrency_policy: Option<ConcurrencyPolicy>,

    pub dag: Option<DagDefinition>,
    pub updated_by: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowFilter {
    pub namespace_id: Option<Uuid>,
    pub enabled: Option<bool>,
    pub name_contains: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDetail {
    pub workflow: Workflow,
    pub active_version: WorkflowVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedWorkflow {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub next_fire_at: DateTime<Utc>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FireWorkflowScheduleRequest {
    pub workflow_id: Uuid,
    pub expected_next_fire_at: DateTime<Utc>,
    pub scheduled_times: Vec<DateTime<Utc>>,
    pub new_next_fire_at: Option<DateTime<Utc>>,
    pub disable_workflow: bool,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerWorkflowRequest {
    pub workflow_id: Uuid,
    pub params_json: serde_json::Value,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerunExecutionRequest {
    pub execution_id: Uuid,
    pub mode: RerunMode,
    pub nodes: Vec<String>,
    pub params_override: Option<serde_json::Value>,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBackfill {
    pub namespace_id: Uuid,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    pub order_dir: BackfillOrder,
    pub max_active_runs: i32,
    pub reprocess_existing: bool,
    pub params_override: serde_json::Value,
    pub slots: Vec<DateTime<Utc>>,
    pub created_by: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackfillFilter {
    pub namespace_id: Option<Uuid>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWebhookTrigger {
    pub namespace_id: Uuid,
    pub name: String,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub token_prefix: String,
    pub token_hash: String,
    pub signing_secret: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct WebhookTriggerRecord {
    pub trigger: WebhookTrigger,
    pub signing_secret: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWebhookTrigger {
    pub name: Option<String>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    /// `None` preserves existing secret; `Some(None)` clears it; `Some(Some(s))` updates it.
    pub signing_secret: Option<Option<String>>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkflowTrigger {
    pub namespace_id: Uuid,
    pub name: String,
    pub source_kind: TargetKind,
    pub source_id: Uuid,
    pub on_status: WorkflowTriggerStatus,
    pub target_workflow_id: Uuid,
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWorkflowTrigger {
    pub name: Option<String>,
    pub source_kind: Option<TargetKind>,
    pub source_id: Option<Uuid>,
    pub on_status: Option<WorkflowTriggerStatus>,
    pub target_workflow_id: Option<Uuid>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcPurgeStats {
    pub deleted_executions: u64,
    pub deleted_alert_deliveries: u64,
    pub deleted_audit_logs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteTaskResult {
    pub task_instance_id: Uuid,
    pub execution_id: Uuid,
    pub task_status: TaskInstanceStatus,
    pub execution_status: ExecutionStatus,
    pub spawned_reduce: bool,
    pub activated_tasks: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubtaskSpecInput {
    pub node_key: String,
    pub params_json: serde_json::Value,
    pub executor_config: Option<serde_json::Value>,
    pub priority: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnSubtasksRequest {
    pub parent_task_instance_id: Uuid,
    pub parent_attempt_id: Uuid,
    pub batch_id: String,
    pub subtasks: Vec<SubtaskSpecInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnSubtasksResult {
    pub created_task_instance_ids: Vec<Uuid>,
    pub deduplicated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterWorkerRequest {
    pub worker_key: String,
    pub worker_group: String,
    pub hostname: String,
    pub ip_addr: String,
    pub tags: Vec<String>,
    pub executors: Vec<ExecutorType>,
    pub capabilities: Vec<String>,
    pub version: String,
    pub max_slots: i32,
    pub used_slots: i32,
    pub connected_scheduler: String,
    pub active_attempt_ids: Vec<Uuid>,
    pub lease_ttl_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevokeReason {
    Canceled,
    LeaseLost,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeAttempt {
    pub attempt_id: Uuid,
    pub task_instance_id: Option<Uuid>,
    pub reason: RevokeReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapExpiredResult {
    pub task_instance_id: Uuid,
    pub attempt_id: Option<Uuid>,
    pub execution_id: Uuid,
    pub task_status: TaskInstanceStatus,
    pub execution_status: ExecutionStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotedRetry {
    pub task_instance_id: Uuid,
    pub target_group: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewLogChunk {
    pub seq: i64,
    pub stream: LogStream,
    pub data: Vec<u8>,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelNotifyReason {
    UserCanceled,
    ConcurrencyReplaced,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageEvent {
    TaskReady {
        target_group: String,
    },
    CancelTask {
        worker_id: Option<Uuid>,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        reason: CancelNotifyReason,
    },
    LogAppended {
        attempt_id: Uuid,
        min_seq: i64,
        max_seq: i64,
        /// Inline decoded chunks when the batch fit within the PG `NOTIFY` payload limit;
        /// `None` signals subscribers to fetch `[min_seq..=max_seq]` from the database.
        chunks: Option<Vec<TaskLogChunk>>,
    },
    AttemptDone {
        attempt_id: Uuid,
        status: TaskAttemptStatus,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertSchedulerNodeRequest {
    pub id: String,
    pub advertise_addr: String,
    pub status: WorkerStatus,
    pub version: String,
}

#[derive(Debug, Clone)]
pub struct UpsertSecret {
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub key_version: i32,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RotateSecretCiphertext {
    pub secret_id: Uuid,
    pub expected_key_version: i32,
    pub new_key_version: i32,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateApiKey {
    pub name: String,
    pub key_prefix: String,
    pub key_hash: String,
    pub role: Role,
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub created_by: String,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewAuditLog {
    pub namespace_id: Option<Uuid>,
    pub actor: String,
    pub role: Role,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub detail_json: serde_json::Value,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuditLogFilter {
    pub namespace_id: Option<Uuid>,
    pub action: Option<String>,
    pub resource_type: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateAlertChannel {
    pub namespace_id: Uuid,
    pub name: String,
    pub kind: AlertChannelKind,
    pub enabled: bool,
    pub events: Vec<AlertEventKind>,
    pub config_json: serde_json::Value,
    pub max_retries: i32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateAlertChannel {
    pub name: Option<String>,
    pub kind: Option<AlertChannelKind>,
    pub enabled: Option<bool>,
    pub events: Option<Vec<AlertEventKind>>,
    pub config_json: Option<serde_json::Value>,
    pub max_retries: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AlertDeliveryFilter {
    pub namespace_id: Option<Uuid>,
    pub channel_id: Option<Uuid>,
    pub status: Option<AlertDeliveryStatus>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedAlertDelivery {
    pub delivery: AlertDelivery,
    pub channel: AlertChannel,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteAlertDeliveryRequest {
    pub delivery_id: Uuid,
    pub succeeded: bool,
    pub http_status: Option<i32>,
    pub error_message: Option<String>,
}

// ============================================================================
// Unified Storage Trait
// ============================================================================

#[async_trait]
pub trait Storage: Send + Sync + 'static {
    // --- Schema & Namespaces ---

    async fn migrate(&self) -> StorageResult<()>;

    async fn ensure_default_namespace(&self) -> StorageResult<Namespace>;

    async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>>;

    async fn create_namespace(&self, req: CreateNamespace) -> StorageResult<Namespace>;

    async fn get_namespace_by_name(&self, name: &str) -> StorageResult<Option<Namespace>>;

    // --- Jobs ---

    async fn create_job(&self, req: CreateJob) -> StorageResult<Job>;

    async fn get_job(&self, job_id: Uuid) -> StorageResult<Option<Job>>;

    async fn list_jobs(&self, filter: JobFilter) -> StorageResult<Vec<Job>>;

    async fn update_job(&self, job_id: Uuid, req: UpdateJob) -> StorageResult<Job>;

    async fn delete_job(&self, job_id: Uuid) -> StorageResult<bool>;

    async fn set_job_enabled(
        &self,
        job_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Job>;

    // --- Trigger Engine ---

    async fn claim_due_jobs(
        &self,
        scheduler_id: &str,
        prefetch_window_secs: i64,
        claim_ttl_secs: i64,
        limit: i64,
    ) -> StorageResult<Vec<ClaimedJob>>;

    /// Atomically fires scheduled job slots with misfire/concurrency policy enforcement
    /// (`allow`/`forbid`/`replace`/`queue`), idempotent slot insertion, broadcast/shard
    /// `TaskInstance` expansion, and `next_fire_at` advance.
    async fn fire_job_schedule(
        &self,
        req: FireScheduleRequest,
    ) -> StorageResult<FireScheduleResult>;

    /// Manually triggers a job, creating an `Execution` and initial `ready` `TaskInstance`s.
    async fn trigger_job_manual(
        &self,
        job_id: Uuid,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)>;

    // --- Executions ---

    async fn get_execution(&self, execution_id: Uuid) -> StorageResult<Option<Execution>>;

    async fn list_executions(&self, filter: ExecutionFilter) -> StorageResult<Vec<Execution>>;

    async fn get_execution_detail(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Option<ExecutionDetail>>;

    /// Marks an execution as canceling/canceled and returns active attempts to notify via gRPC.
    async fn request_cancel_execution(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Vec<CancelAffectedTask>>;

    // --- Task Dispatch & Fencing ---

    #[allow(clippy::too_many_arguments)]
    async fn claim_ready_tasks_for_worker(
        &self,
        worker_id: Uuid,
        scheduler_id: &str,
        worker_group: &str,
        executors: &[ExecutorType],
        tags: &[String],
        limit: i64,
        dispatch_ack_timeout_secs: i64,
    ) -> StorageResult<Vec<DispatchedTaskRecord>>;

    /// Rolls a worker-rejected task back to `ready` without consuming `attempt_count`.
    async fn reject_dispatched_task(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
    ) -> StorageResult<bool>;

    /// Marks a dispatched task/attempt as `running`, fenced by `current_attempt_id`.
    async fn mark_task_started(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        started_at: DateTime<Utc>,
    ) -> StorageResult<bool>;

    /// Commits a terminal attempt result fenced by `current_attempt_id`.
    /// Handles `retry_wait` vs terminal task state and updates the parent `Execution` status.
    /// Returns `None` if fenced out (stale attempt or already terminal).
    async fn complete_task_attempt(
        &self,
        req: CompleteTaskRequest,
    ) -> StorageResult<Option<CompleteTaskResult>>;

    // --- Workers ---

    /// Upserts a worker registration and adopts valid `active_attempt_ids`.
    /// Returns `(worker, revoke_attempt_ids)`.
    async fn upsert_worker_register(
        &self,
        req: RegisterWorkerRequest,
    ) -> StorageResult<(Worker, Vec<Uuid>)>;

    #[allow(clippy::too_many_arguments)]
    async fn heartbeat_worker(
        &self,
        worker_id: Uuid,
        scheduler_id: &str,
        used_slots: i32,
        max_slots: i32,
        metrics_json: serde_json::Value,
        active_attempt_ids: &[Uuid],
        lease_ttl_secs: i64,
    ) -> StorageResult<Vec<RevokeAttempt>>;

    async fn set_worker_status(
        &self,
        worker_id: Uuid,
        status: WorkerStatus,
    ) -> StorageResult<Option<Worker>>;

    async fn list_workers(&self) -> StorageResult<Vec<Worker>>;

    /// Marks `online`/`draining` workers whose heartbeat is older than `stale_after_secs` as `offline`.
    /// Returns the IDs of workers transitioned to `offline`.
    async fn mark_stale_workers_offline(&self, stale_after_secs: i64) -> StorageResult<Vec<Uuid>>;

    /// Subscribes to cross-node push events (e.g. PostgreSQL `LISTEN/NOTIFY`).
    /// Returns `Ok(None)` for backends that rely solely on polling.
    async fn subscribe_events(
        &self,
    ) -> StorageResult<Option<tokio::sync::mpsc::Receiver<StorageEvent>>> {
        Ok(None)
    }

    // --- Lease Reaper & Retries ---

    /// Transitions expired `dispatched`/`running` tasks to `retry_wait`/`failed`/`canceled`,
    /// marks their attempts as `lost`, and updates parent `Execution` status.
    async fn reap_expired_leases(&self, limit: i64) -> StorageResult<Vec<ReapExpiredResult>>;

    /// Promotes due `retry_wait` tasks back to `ready`.
    async fn promote_due_retries(&self, limit: i64) -> StorageResult<Vec<PromotedRetry>>;

    // --- Logs ---

    /// Persists log chunks idempotently for an attempt and returns the highest acknowledged `seq`.
    async fn append_log_chunks(
        &self,
        attempt_id: Uuid,
        chunks: &[NewLogChunk],
    ) -> StorageResult<i64>;

    async fn list_log_chunks(
        &self,
        attempt_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StorageResult<Vec<TaskLogChunk>>;

    // --- Cluster Metadata & Stats ---

    async fn upsert_scheduler_node(
        &self,
        req: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode>;

    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats>;

    // --- Secrets ---

    async fn upsert_secret(&self, _req: UpsertSecret) -> StorageResult<SecretMetadata> {
        Err(StorageError::Internal(
            "secrets are not supported by this storage implementation".into(),
        ))
    }

    async fn list_secrets(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<SecretMetadata>> {
        Ok(Vec::new())
    }

    async fn delete_secret(&self, _namespace_id: Uuid, _name: &str) -> StorageResult<bool> {
        Ok(false)
    }

    async fn get_secrets_by_names(
        &self,
        _namespace_id: Uuid,
        _names: &[String],
    ) -> StorageResult<Vec<SecretRecord>> {
        Ok(Vec::new())
    }

    async fn list_secrets_for_rotation(
        &self,
        _target_version: i32,
        _after_id: Option<Uuid>,
        _limit: i64,
    ) -> StorageResult<Vec<SecretRecord>> {
        Ok(Vec::new())
    }

    async fn rotate_secret_ciphertext(&self, _req: RotateSecretCiphertext) -> StorageResult<bool> {
        Ok(false)
    }

    // --- API Keys ---

    async fn create_api_key(&self, _req: CreateApiKey) -> StorageResult<ApiKey> {
        Err(StorageError::Internal(
            "api keys are not supported by this storage implementation".into(),
        ))
    }

    async fn list_api_keys(&self) -> StorageResult<Vec<ApiKey>> {
        Ok(Vec::new())
    }

    async fn revoke_api_key(&self, _id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn authenticate_api_key(&self, _key_hash: &str) -> StorageResult<Option<ApiKey>> {
        Ok(None)
    }

    // --- Audit Logs ---

    async fn append_audit_log(&self, _req: NewAuditLog) -> StorageResult<AuditLog> {
        Err(StorageError::Internal(
            "audit logs are not supported by this storage implementation".into(),
        ))
    }

    async fn list_audit_logs(&self, _filter: AuditLogFilter) -> StorageResult<Vec<AuditLog>> {
        Ok(Vec::new())
    }

    // --- Execution Event Alerts ---

    async fn create_alert_channel(&self, _req: CreateAlertChannel) -> StorageResult<AlertChannel> {
        Err(StorageError::Internal(
            "alert channels are not supported by this storage implementation".into(),
        ))
    }

    async fn get_alert_channel(&self, _channel_id: Uuid) -> StorageResult<Option<AlertChannel>> {
        Ok(None)
    }

    async fn list_alert_channels(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<AlertChannel>> {
        Ok(Vec::new())
    }

    async fn update_alert_channel(
        &self,
        _channel_id: Uuid,
        _req: UpdateAlertChannel,
    ) -> StorageResult<AlertChannel> {
        Err(StorageError::Internal(
            "alert channels are not supported by this storage implementation".into(),
        ))
    }

    async fn delete_alert_channel(&self, _channel_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn list_alert_deliveries(
        &self,
        _filter: AlertDeliveryFilter,
    ) -> StorageResult<Vec<AlertDelivery>> {
        Ok(Vec::new())
    }

    async fn claim_due_alert_deliveries(
        &self,
        _limit: i64,
        _lease_secs: i64,
    ) -> StorageResult<Vec<ClaimedAlertDelivery>> {
        Ok(Vec::new())
    }

    async fn complete_alert_delivery(
        &self,
        _req: CompleteAlertDeliveryRequest,
    ) -> StorageResult<bool> {
        Ok(false)
    }

    // --- Dynamic MapReduce ---

    async fn spawn_subtasks(
        &self,
        _req: SpawnSubtasksRequest,
    ) -> StorageResult<SpawnSubtasksResult> {
        Err(StorageError::Internal(
            "dynamic MapReduce subtasks are not supported by this storage implementation".into(),
        ))
    }

    // --- Workflows (DAG) ---

    async fn create_workflow(&self, _req: CreateWorkflow) -> StorageResult<WorkflowDetail> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn get_workflow(&self, _workflow_id: Uuid) -> StorageResult<Option<WorkflowDetail>> {
        Ok(None)
    }

    async fn list_workflows(&self, _filter: WorkflowFilter) -> StorageResult<Vec<Workflow>> {
        Ok(Vec::new())
    }

    async fn list_workflow_versions(
        &self,
        _workflow_id: Uuid,
    ) -> StorageResult<Vec<WorkflowVersion>> {
        Ok(Vec::new())
    }

    async fn update_workflow(
        &self,
        _workflow_id: Uuid,
        _req: UpdateWorkflow,
    ) -> StorageResult<WorkflowDetail> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn delete_workflow(&self, _workflow_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn set_workflow_enabled(
        &self,
        _workflow_id: Uuid,
        _enabled: bool,
        _next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Workflow> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn claim_due_workflows(
        &self,
        _scheduler_id: &str,
        _prefetch_window_secs: i64,
        _claim_ttl_secs: i64,
        _limit: i64,
    ) -> StorageResult<Vec<ClaimedWorkflow>> {
        Ok(Vec::new())
    }

    async fn fire_workflow_schedule(
        &self,
        _req: FireWorkflowScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn trigger_workflow_manual(
        &self,
        _req: TriggerWorkflowRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    // --- Log Archiving ---

    async fn get_task_attempt(&self, _attempt_id: Uuid) -> StorageResult<Option<TaskAttempt>> {
        Ok(None)
    }

    async fn list_archivable_attempts(
        &self,
        _finished_before: DateTime<Utc>,
        _limit: i64,
    ) -> StorageResult<Vec<TaskAttempt>> {
        Ok(Vec::new())
    }

    async fn mark_attempt_logs_archived(
        &self,
        _attempt_id: Uuid,
        _log_uri: &str,
    ) -> StorageResult<bool> {
        Ok(false)
    }

    // --- v0.3-S2: Rerun, Task Progress, Backfills, Triggers, GC ---

    async fn rerun_execution(
        &self,
        _req: RerunExecutionRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        Err(StorageError::Internal(
            "execution rerun is not supported by this storage implementation".into(),
        ))
    }

    async fn update_task_progress(
        &self,
        _task_instance_id: Uuid,
        _attempt_id: Uuid,
        _percent: i32,
        _message: &str,
    ) -> StorageResult<bool> {
        Ok(false)
    }

    async fn create_backfill(&self, _req: CreateBackfill) -> StorageResult<Backfill> {
        Err(StorageError::Internal(
            "backfills are not supported by this storage implementation".into(),
        ))
    }

    async fn get_backfill(&self, _backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        Ok(None)
    }

    async fn list_backfills(&self, _filter: BackfillFilter) -> StorageResult<Vec<Backfill>> {
        Ok(Vec::new())
    }

    async fn cancel_backfill(&self, _backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        Ok(None)
    }

    async fn advance_active_backfills(&self, _limit: i64) -> StorageResult<usize> {
        Ok(0)
    }

    async fn create_webhook_trigger(
        &self,
        _req: CreateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        Err(StorageError::Internal(
            "webhook triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn get_webhook_trigger(&self, _trigger_id: Uuid) -> StorageResult<Option<WebhookTrigger>> {
        Ok(None)
    }

    async fn update_webhook_trigger(
        &self,
        _trigger_id: Uuid,
        _req: UpdateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        Err(StorageError::Internal(
            "webhook triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn list_webhook_triggers(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WebhookTrigger>> {
        Ok(Vec::new())
    }

    async fn delete_webhook_trigger(&self, _trigger_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn lookup_webhook_trigger_by_hash(
        &self,
        _token_hash: &str,
    ) -> StorageResult<Option<WebhookTriggerRecord>> {
        Ok(None)
    }

    async fn trigger_job_with_kind(
        &self,
        job_id: Uuid,
        _trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        self.trigger_job_manual(job_id, params_json, traceparent)
            .await
    }

    async fn trigger_workflow_with_kind(
        &self,
        workflow_id: Uuid,
        _trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        self.trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id,
            params_json,
            traceparent,
        })
        .await
    }

    async fn create_workflow_trigger(
        &self,
        _req: CreateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        Err(StorageError::Internal(
            "workflow triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn get_workflow_trigger(
        &self,
        _trigger_id: Uuid,
    ) -> StorageResult<Option<WorkflowTrigger>> {
        Ok(None)
    }

    async fn update_workflow_trigger(
        &self,
        _trigger_id: Uuid,
        _req: UpdateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        Err(StorageError::Internal(
            "workflow triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn list_workflow_triggers(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WorkflowTrigger>> {
        Ok(Vec::new())
    }

    async fn delete_workflow_trigger(&self, _trigger_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn purge_expired_history(
        &self,
        _cutoff: DateTime<Utc>,
        _batch_size: i64,
    ) -> StorageResult<GcPurgeStats> {
        Ok(GcPurgeStats::default())
    }
}
