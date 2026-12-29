//! Worker registry, scheduler nodes, and cross-node push events storage sub-trait.

use async_trait::async_trait;
use schedar_core::{
    ExecutorType, SchedulerNode, TaskAttemptStatus, TaskLogChunk, Worker, WorkerStatus,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageResult;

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

#[async_trait]
pub trait WorkerStore: Send + Sync + 'static {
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

    async fn upsert_scheduler_node(
        &self,
        req: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode>;

    /// Subscribes to cross-node push events (e.g. PostgreSQL `LISTEN/NOTIFY`).
    /// Returns `Ok(None)` for backends that rely solely on polling.
    async fn subscribe_events(
        &self,
    ) -> StorageResult<Option<tokio::sync::mpsc::Receiver<StorageEvent>>> {
        Ok(None)
    }
}
