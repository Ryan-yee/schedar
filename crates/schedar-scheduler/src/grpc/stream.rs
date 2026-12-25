//! Bidirectional gRPC stream driver and inbound message dispatcher.

use std::sync::Arc;

use schedar_core::new_id;
use schedar_proto::v1;
use schedar_proto::v1::worker_service_server::WorkerService;
use schedar_storage::Storage;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::grpc::auth::validate_bearer_token;
use crate::grpc::handlers::{
    handle_dispatch_ack, handle_drain, handle_heartbeat, handle_log_batch, handle_register,
    handle_task_completed, handle_task_started, send_reply,
};
use crate::grpc::{GrpcConfig, WorkerGrpcService};
use crate::hub::ControlHub;
use crate::worker_registry::WorkerOutbound;

const OUTBOUND_CHANNEL_CAPACITY: usize = 256;

#[tonic::async_trait]
impl WorkerService for WorkerGrpcService {
    type ConnectStream = ReceiverStream<Result<v1::SchedulerMessage, Status>>;

    #[allow(clippy::result_large_err)]
    async fn connect(
        &self,
        request: Request<Streaming<v1::WorkerMessage>>,
    ) -> Result<Response<Self::ConnectStream>, Status> {
        validate_bearer_token(request.metadata(), self.config.worker_token.as_deref())?;

        let mut inbound = request.into_inner();
        let (tx, rx) =
            mpsc::channel::<Result<v1::SchedulerMessage, Status>>(OUTBOUND_CHANNEL_CAPACITY);

        let storage = Arc::clone(&self.storage);
        let hub = self.hub.clone();
        let config = self.config.clone();

        tokio::spawn(async move {
            let conn_id = new_id();
            let mut registered_worker_id: Option<Uuid> = None;

            loop {
                let next = match inbound.message().await {
                    Ok(Some(msg)) => msg,
                    Ok(None) => {
                        tracing::info!(
                            worker_id = ?registered_worker_id,
                            "worker gRPC stream closed cleanly"
                        );
                        break;
                    }
                    Err(err) => {
                        tracing::warn!(
                            worker_id = ?registered_worker_id,
                            error = %err,
                            "worker gRPC stream terminated with error"
                        );
                        break;
                    }
                };

                let Some(payload) = next.payload else {
                    continue;
                };

                dispatch_worker_message(
                    &*storage,
                    &hub,
                    &config,
                    &tx,
                    conn_id,
                    &mut registered_worker_id,
                    payload,
                )
                .await;
            }

            // Cleanly remove worker from local dispatch registry while leaving DB task leases
            // intact so the worker can seamlessly reconnect and adopt active attempts.
            if let Some(worker_id) = registered_worker_id {
                let removed = hub.workers().unregister(worker_id, conn_id).await;
                tracing::info!(worker_id = %worker_id, removed, "worker disconnected");
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

pub(crate) async fn dispatch_worker_message(
    storage: &dyn Storage,
    hub: &ControlHub,
    config: &GrpcConfig,
    tx: &WorkerOutbound,
    conn_id: Uuid,
    registered_worker_id: &mut Option<Uuid>,
    payload: v1::worker_message::Payload,
) {
    match payload {
        v1::worker_message::Payload::Register(req) => {
            if let Some(worker_id) = handle_register(storage, hub, config, tx, conn_id, req).await {
                *registered_worker_id = Some(worker_id);
            }
        }
        v1::worker_message::Payload::Heartbeat(hb) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_heartbeat(storage, hub, config, tx, worker_id, hb).await;
            } else {
                tracing::warn!("ignoring Heartbeat from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::DispatchAck(ack) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_dispatch_ack(storage, hub, worker_id, ack).await;
            } else {
                tracing::warn!("ignoring DispatchAck from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::TaskStarted(started) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_task_started(storage, tx, worker_id, started).await;
            } else {
                tracing::warn!("ignoring TaskStarted from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::TaskProgress(progress) => {
            if let Some(worker_id) = *registered_worker_id {
                tracing::debug!(
                    worker_id = %worker_id,
                    attempt_id = %progress.attempt_id,
                    task_instance_id = %progress.task_instance_id,
                    percent = progress.percent,
                    message = %progress.message,
                    "task progress"
                );
            } else {
                tracing::warn!("ignoring TaskProgress from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::LogBatch(batch) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_log_batch(storage, hub, tx, worker_id, batch).await;
            } else {
                tracing::warn!("ignoring LogBatch from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::TaskCompleted(done) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_task_completed(storage, hub, tx, worker_id, done).await;
            } else {
                tracing::warn!("ignoring TaskCompleted from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::Drain(drain) => {
            if let Some(worker_id) = *registered_worker_id {
                handle_drain(storage, hub, tx, worker_id, drain).await;
            } else {
                tracing::warn!("ignoring Drain from unregistered worker stream");
            }
        }
        v1::worker_message::Payload::SpawnSubtasks(spawn) => {
            if registered_worker_id.is_none() {
                tracing::warn!("ignoring SpawnSubtasks from unregistered worker stream");
                return;
            }
            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                    batch_id: spawn.batch_id,
                    accepted: false,
                    error_message: "SpawnSubtasks is not supported in v0.1".to_string(),
                    created_task_instance_ids: Vec::new(),
                }),
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use schedar_core::{
        new_id, ClusterStats, Execution, ExecutorType, Job, Namespace, SchedulerNode, TaskInstance,
        TaskLogChunk, Worker, WorkerStatus,
    };
    use schedar_proto::v1;
    use schedar_storage::{
        CancelAffectedTask, ClaimedJob, CompleteTaskRequest, CompleteTaskResult, CreateJob,
        CreateNamespace, DispatchedTaskRecord, ExecutionDetail, ExecutionFilter,
        FireScheduleRequest, FireScheduleResult, JobFilter, NewLogChunk, PromotedRetry,
        ReapExpiredResult, RegisterWorkerRequest, RevokeAttempt, Storage, StorageError,
        StorageResult, UpdateJob, UpsertSchedulerNodeRequest,
    };
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use super::dispatch_worker_message;
    use crate::grpc::GrpcConfig;
    use crate::hub::ControlHub;
    use crate::worker_registry::LocalWorkerRegistry;

    #[derive(Default)]
    struct SpyStorage {
        mark_started_calls: AtomicUsize,
        append_logs_calls: AtomicUsize,
    }

    #[async_trait]
    impl Storage for SpyStorage {
        async fn migrate(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn ensure_default_namespace(&self) -> StorageResult<Namespace> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>> {
            Ok(vec![])
        }
        async fn create_namespace(&self, _: CreateNamespace) -> StorageResult<Namespace> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn get_namespace_by_name(&self, _: &str) -> StorageResult<Option<Namespace>> {
            Ok(None)
        }
        async fn create_job(&self, _: CreateJob) -> StorageResult<Job> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn get_job(&self, _: Uuid) -> StorageResult<Option<Job>> {
            Ok(None)
        }
        async fn list_jobs(&self, _: JobFilter) -> StorageResult<Vec<Job>> {
            Ok(vec![])
        }
        async fn update_job(&self, _: Uuid, _: UpdateJob) -> StorageResult<Job> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn delete_job(&self, _: Uuid) -> StorageResult<bool> {
            Ok(false)
        }
        async fn set_job_enabled(
            &self,
            _: Uuid,
            _: bool,
            _: Option<DateTime<Utc>>,
        ) -> StorageResult<Job> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn claim_due_jobs(
            &self,
            _: &str,
            _: i64,
            _: i64,
            _: i64,
        ) -> StorageResult<Vec<ClaimedJob>> {
            Ok(vec![])
        }
        async fn fire_job_schedule(
            &self,
            _: FireScheduleRequest,
        ) -> StorageResult<FireScheduleResult> {
            Ok(FireScheduleResult::NotDueOrDisabled)
        }
        async fn trigger_job_manual(
            &self,
            _: Uuid,
            _: serde_json::Value,
            _: Option<String>,
        ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn get_execution(&self, _: Uuid) -> StorageResult<Option<Execution>> {
            Ok(None)
        }
        async fn list_executions(&self, _: ExecutionFilter) -> StorageResult<Vec<Execution>> {
            Ok(vec![])
        }
        async fn get_execution_detail(&self, _: Uuid) -> StorageResult<Option<ExecutionDetail>> {
            Ok(None)
        }
        async fn request_cancel_execution(
            &self,
            _: Uuid,
        ) -> StorageResult<Vec<CancelAffectedTask>> {
            Ok(vec![])
        }
        async fn claim_ready_tasks_for_worker(
            &self,
            _: Uuid,
            _: &str,
            _: &str,
            _: &[ExecutorType],
            _: &[String],
            _: i64,
            _: i64,
        ) -> StorageResult<Vec<DispatchedTaskRecord>> {
            Ok(vec![])
        }
        async fn reject_dispatched_task(&self, _: Uuid, _: Uuid) -> StorageResult<bool> {
            Ok(true)
        }
        async fn mark_task_started(
            &self,
            _: Uuid,
            _: Uuid,
            _: DateTime<Utc>,
        ) -> StorageResult<bool> {
            self.mark_started_calls.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }
        async fn complete_task_attempt(
            &self,
            _: CompleteTaskRequest,
        ) -> StorageResult<Option<CompleteTaskResult>> {
            Ok(None)
        }
        async fn upsert_worker_register(
            &self,
            _: RegisterWorkerRequest,
        ) -> StorageResult<(Worker, Vec<Uuid>)> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn heartbeat_worker(
            &self,
            _: Uuid,
            _: &str,
            _: i32,
            _: i32,
            _: serde_json::Value,
            _: &[Uuid],
            _: i64,
        ) -> StorageResult<Vec<RevokeAttempt>> {
            Ok(vec![])
        }
        async fn set_worker_status(
            &self,
            _: Uuid,
            _: WorkerStatus,
        ) -> StorageResult<Option<Worker>> {
            Ok(None)
        }
        async fn list_workers(&self) -> StorageResult<Vec<Worker>> {
            Ok(vec![])
        }
        async fn mark_stale_workers_offline(&self, _: i64) -> StorageResult<Vec<Uuid>> {
            Ok(vec![])
        }
        async fn reap_expired_leases(&self, _: i64) -> StorageResult<Vec<ReapExpiredResult>> {
            Ok(vec![])
        }
        async fn promote_due_retries(&self, _: i64) -> StorageResult<Vec<PromotedRetry>> {
            Ok(vec![])
        }
        async fn append_log_chunks(&self, _: Uuid, chunks: &[NewLogChunk]) -> StorageResult<i64> {
            self.append_logs_calls.fetch_add(1, Ordering::SeqCst);
            Ok(chunks.last().map(|c| c.seq).unwrap_or(0))
        }
        async fn list_log_chunks(
            &self,
            _: Uuid,
            _: Option<i64>,
            _: i64,
        ) -> StorageResult<Vec<TaskLogChunk>> {
            Ok(vec![])
        }
        async fn upsert_scheduler_node(
            &self,
            _: UpsertSchedulerNodeRequest,
        ) -> StorageResult<SchedulerNode> {
            Err(StorageError::Internal("unused".into()))
        }
        async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
            Ok(ClusterStats::default())
        }
    }

    fn test_config() -> GrpcConfig {
        GrpcConfig {
            scheduler_id: "sched-test".to_string(),
            worker_token: None,
            heartbeat_interval_secs: 5,
            lease_ttl_secs: 15,
        }
    }

    #[tokio::test]
    async fn ignores_unregistered_task_started_and_log_batch() {
        let storage = SpyStorage::default();
        let hub = ControlHub::new(LocalWorkerRegistry::new());
        let config = test_config();
        let (tx, mut rx) = mpsc::channel(8);
        let conn_id = new_id();
        let mut registered_worker_id = None;
        let attempt_id = new_id();
        let task_instance_id = new_id();

        dispatch_worker_message(
            &storage,
            &hub,
            &config,
            &tx,
            conn_id,
            &mut registered_worker_id,
            v1::worker_message::Payload::TaskStarted(v1::TaskStarted {
                task_instance_id: task_instance_id.to_string(),
                attempt_id: attempt_id.to_string(),
                started_at_ms: Utc::now().timestamp_millis(),
            }),
        )
        .await;

        dispatch_worker_message(
            &storage,
            &hub,
            &config,
            &tx,
            conn_id,
            &mut registered_worker_id,
            v1::worker_message::Payload::LogBatch(v1::LogBatch {
                attempt_id: attempt_id.to_string(),
                seq_start: 1,
                chunks: vec![v1::LogChunk {
                    seq: 1,
                    stream: v1::LogStream::Stdout as i32,
                    data: b"should be ignored\n".to_vec(),
                    timestamp_ms: Utc::now().timestamp_millis(),
                }],
            }),
        )
        .await;

        assert_eq!(storage.mark_started_calls.load(Ordering::SeqCst), 0);
        assert_eq!(storage.append_logs_calls.load(Ordering::SeqCst), 0);
        assert!(rx.try_recv().is_err());

        // Once registered, both messages are processed normally.
        registered_worker_id = Some(new_id());

        dispatch_worker_message(
            &storage,
            &hub,
            &config,
            &tx,
            conn_id,
            &mut registered_worker_id,
            v1::worker_message::Payload::TaskStarted(v1::TaskStarted {
                task_instance_id: task_instance_id.to_string(),
                attempt_id: attempt_id.to_string(),
                started_at_ms: Utc::now().timestamp_millis(),
            }),
        )
        .await;

        dispatch_worker_message(
            &storage,
            &hub,
            &config,
            &tx,
            conn_id,
            &mut registered_worker_id,
            v1::worker_message::Payload::LogBatch(v1::LogBatch {
                attempt_id: attempt_id.to_string(),
                seq_start: 1,
                chunks: vec![v1::LogChunk {
                    seq: 1,
                    stream: v1::LogStream::Stdout as i32,
                    data: b"accepted\n".to_vec(),
                    timestamp_ms: Utc::now().timestamp_millis(),
                }],
            }),
        )
        .await;

        assert_eq!(storage.mark_started_calls.load(Ordering::SeqCst), 1);
        assert_eq!(storage.append_logs_calls.load(Ordering::SeqCst), 1);
        let reply = rx
            .try_recv()
            .expect("expected LogAck reply")
            .expect("ok msg");
        assert!(matches!(
            reply.payload,
            Some(v1::scheduler_message::Payload::LogAck(ack)) if ack.acked_seq == 1
        ));
    }
}
