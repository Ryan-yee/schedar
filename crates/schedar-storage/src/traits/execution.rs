//! Execution lifecycle, task dispatch/fencing, logs, archiving, and GC storage sub-trait.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    Execution, ExecutionStatus, ExecutorType, LogStream, RerunMode, TargetKind, TaskAttempt,
    TaskAttemptStatus, TaskInstance, TaskInstanceStatus, TaskLogChunk,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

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
pub struct RerunExecutionRequest {
    pub execution_id: Uuid,
    pub mode: RerunMode,
    pub nodes: Vec<String>,
    pub params_override: Option<serde_json::Value>,
    pub traceparent: Option<String>,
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

#[async_trait]
pub trait ExecutionStore: Send + Sync + 'static {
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

    async fn rerun_execution(
        &self,
        _req: RerunExecutionRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        Err(StorageError::Internal(
            "execution rerun is not supported by this storage implementation".into(),
        ))
    }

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

    // --- Dynamic MapReduce & Progress ---

    async fn spawn_subtasks(
        &self,
        _req: SpawnSubtasksRequest,
    ) -> StorageResult<SpawnSubtasksResult> {
        Err(StorageError::Internal(
            "dynamic MapReduce subtasks are not supported by this storage implementation".into(),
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

    // --- Lease Reaper & Retries ---

    /// Transitions expired `dispatched`/`running` tasks to `retry_wait`/`failed`/`canceled`,
    /// marks their attempts as `lost`, and updates parent `Execution` status.
    async fn reap_expired_leases(&self, limit: i64) -> StorageResult<Vec<ReapExpiredResult>>;

    /// Promotes due `retry_wait` tasks back to `ready`.
    async fn promote_due_retries(&self, limit: i64) -> StorageResult<Vec<PromotedRetry>>;

    // --- Logs & Archiving ---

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

    // --- Retention GC ---

    async fn purge_expired_history(
        &self,
        _cutoff: DateTime<Utc>,
        _batch_size: i64,
    ) -> StorageResult<GcPurgeStats> {
        Ok(GcPurgeStats::default())
    }
}
