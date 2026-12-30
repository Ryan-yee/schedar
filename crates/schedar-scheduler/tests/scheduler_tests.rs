use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use schedar_core::{
    new_id, ClusterStats, Execution, ExecutorType, Job, LogStream, Namespace, SchedulerNode,
    TaskAttempt, TaskAttemptStatus, TaskInstance, TaskInstanceStatus, TaskLogChunk, TaskRole,
    Worker, WorkerStatus,
};
use schedar_proto::v1;
use schedar_scheduler::dispatcher::build_dispatch_message;
use schedar_scheduler::events::run_event_listener_loop;
use schedar_scheduler::{
    validate_bearer_token, ControlHub, LocalWorkerRegistry, PushError, SchedulerConfig,
    SchedulerService,
};
use schedar_storage::{
    AlertStore, BackfillStore, CancelAffectedTask, CancelNotifyReason, ClaimedJob,
    CompleteTaskRequest, CompleteTaskResult, CreateJob, CreateNamespace, DispatchedTaskRecord,
    ExecutionDetail, ExecutionFilter, ExecutionStore, FireScheduleRequest, FireScheduleResult,
    JobFilter, JobStore, NamespaceStore, NewLogChunk, PromotedRetry, ReapExpiredResult,
    RegisterWorkerRequest, RevokeAttempt, SecretStore, Storage, StorageError, StorageEvent,
    StorageResult, UpdateJob, UpsertSchedulerNodeRequest, WorkerStore, WorkflowStore,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::metadata::{MetadataMap, MetadataValue};
use uuid::Uuid;

fn make_worker(worker_key: &str, max_slots: i32, used_slots: i32, status: WorkerStatus) -> Worker {
    let now = Utc::now();
    Worker {
        id: new_id(),
        worker_key: worker_key.to_string(),
        worker_group: "default".to_string(),
        hostname: "host-1".to_string(),
        ip_addr: "127.0.0.1".to_string(),
        tags: vec!["linux".to_string()],
        executors: vec![ExecutorType::Shell, ExecutorType::Http],
        capabilities: vec!["exec:shell".to_string()],
        version: "0.1.0".to_string(),
        max_slots,
        used_slots,
        status,
        connected_scheduler: Some("sched-1".to_string()),
        last_heartbeat_at: now,
        metrics_json: serde_json::json!({}),
        registered_at: now,
        updated_at: now,
    }
}

/// Minimal no-op `Storage` mock for testing `SchedulerService` lifecycle and `handle()`.
struct MockStorage;

#[async_trait]
impl NamespaceStore for MockStorage {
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
    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
        Ok(ClusterStats::default())
    }
}

#[async_trait]
impl JobStore for MockStorage {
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
        _: Option<chrono::DateTime<Utc>>,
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
    async fn fire_job_schedule(&self, _: FireScheduleRequest) -> StorageResult<FireScheduleResult> {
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
}

#[async_trait]
impl ExecutionStore for MockStorage {
    async fn get_execution(&self, _: Uuid) -> StorageResult<Option<Execution>> {
        Ok(None)
    }
    async fn list_executions(&self, _: ExecutionFilter) -> StorageResult<Vec<Execution>> {
        Ok(vec![])
    }
    async fn get_execution_detail(&self, _: Uuid) -> StorageResult<Option<ExecutionDetail>> {
        Ok(None)
    }
    async fn request_cancel_execution(&self, _: Uuid) -> StorageResult<Vec<CancelAffectedTask>> {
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
        _: chrono::DateTime<Utc>,
    ) -> StorageResult<bool> {
        Ok(true)
    }
    async fn complete_task_attempt(
        &self,
        _: CompleteTaskRequest,
    ) -> StorageResult<Option<CompleteTaskResult>> {
        Ok(None)
    }
    async fn reap_expired_leases(&self, _: i64) -> StorageResult<Vec<ReapExpiredResult>> {
        Ok(vec![])
    }
    async fn promote_due_retries(&self, _: i64) -> StorageResult<Vec<PromotedRetry>> {
        Ok(vec![])
    }
    async fn append_log_chunks(&self, _: Uuid, chunks: &[NewLogChunk]) -> StorageResult<i64> {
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
}

#[async_trait]
impl WorkerStore for MockStorage {
    async fn upsert_worker_register(
        &self,
        req: RegisterWorkerRequest,
    ) -> StorageResult<(Worker, Vec<Uuid>)> {
        Ok((
            make_worker(
                &req.worker_key,
                req.max_slots,
                req.used_slots,
                WorkerStatus::Online,
            ),
            vec![],
        ))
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
    async fn set_worker_status(&self, _: Uuid, _: WorkerStatus) -> StorageResult<Option<Worker>> {
        Ok(None)
    }
    async fn list_workers(&self) -> StorageResult<Vec<Worker>> {
        Ok(vec![])
    }
    async fn mark_stale_workers_offline(&self, _: i64) -> StorageResult<Vec<Uuid>> {
        Ok(vec![])
    }
    async fn upsert_scheduler_node(
        &self,
        req: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode> {
        let now = Utc::now();
        Ok(SchedulerNode {
            id: req.id,
            advertise_addr: req.advertise_addr,
            status: req.status,
            version: req.version,
            started_at: now,
            last_heartbeat_at: now,
        })
    }
}

impl WorkflowStore for MockStorage {}
impl SecretStore for MockStorage {}
impl AlertStore for MockStorage {}
impl BackfillStore for MockStorage {}

#[tokio::test]
async fn registry_slot_accounting_and_reconciliation() {
    let registry = LocalWorkerRegistry::new();
    let worker = make_worker("w-1", 4, 0, WorkerStatus::Online);
    let conn_id = new_id();
    let (tx, mut rx) = mpsc::channel(16);

    registry.register(conn_id, &worker, tx).await;
    assert_eq!(registry.connected_count().await, 1);
    assert_eq!(registry.get(worker.id).await.unwrap().available_slots(), 4);

    // Reserve 2 slots anonymously, then release 1.
    assert_eq!(registry.reserve_slots(worker.id, 2).await, 2);
    assert_eq!(registry.get(worker.id).await.unwrap().available_slots(), 2);
    registry.release_slot(worker.id).await;
    assert_eq!(registry.get(worker.id).await.unwrap().available_slots(), 3);

    // Commit remaining reservation to a concrete attempt ID.
    let attempt_1 = new_id();
    registry.commit_reserved_attempt(worker.id, attempt_1).await;
    let snap = registry.get(worker.id).await.unwrap();
    assert_eq!(snap.reserved_slots, 0);
    assert_eq!(snap.pending_attempts, 1);
    assert_eq!(snap.available_slots(), 3);

    // Heartbeat reports attempt_1 as active with used_slots = 1; must NOT double-count!
    registry
        .update_heartbeat(worker.id, 1, 4, &[attempt_1])
        .await;
    let snap = registry.get(worker.id).await.unwrap();
    assert_eq!(snap.pending_attempts, 0);
    assert_eq!(snap.used_slots, 1);
    assert_eq!(snap.available_slots(), 3);

    // Release attempt_1 after heartbeat decrements used_slots immediately.
    registry.release_attempt(worker.id, attempt_1).await;
    assert_eq!(registry.get(worker.id).await.unwrap().available_slots(), 4);

    // Draining worker is excluded from dispatch candidates.
    registry.set_draining(worker.id, true).await;
    assert!(registry.list_dispatch_candidates().await.is_empty());

    // Stale disconnect with wrong conn_id must not remove active connection.
    assert!(!registry.unregister(worker.id, new_id()).await);
    assert_eq!(registry.connected_count().await, 1);

    // send_go_away_all delivers GoAway frame.
    let sent = registry.send_go_away_all("restart", 750).await;
    assert_eq!(sent, 1);
    let msg = rx.recv().await.unwrap().unwrap();
    match msg.payload.unwrap() {
        v1::scheduler_message::Payload::GoAway(ga) => {
            assert_eq!(ga.reason, "restart");
            assert_eq!(ga.reconnect_delay_ms, 750);
        }
        other => panic!("expected GoAway, got {other:?}"),
    }

    // Matching conn_id removes worker cleanly.
    assert!(registry.unregister(worker.id, conn_id).await);
    assert_eq!(registry.connected_count().await, 0);
    assert!(matches!(
        registry
            .push_to_worker(
                worker.id,
                v1::SchedulerMessage {
                    message_id: "m".into(),
                    timestamp_ms: 0,
                    payload: None,
                },
            )
            .await,
        Err(PushError::NotConnected(_))
    ));
}

#[tokio::test]
async fn control_hub_pubsub_and_cancel() {
    let workers = LocalWorkerRegistry::new();
    let worker = make_worker("w-hub", 2, 0, WorkerStatus::Online);
    let (tx, mut rx) = mpsc::channel(8);
    workers.register(new_id(), &worker, tx).await;

    let hub = ControlHub::new(workers);
    let attempt_id = new_id();
    let task_id = new_id();

    let mut log_rx = hub.subscribe_logs(attempt_id).await;
    let mut done_rx = hub.subscribe_task_done(attempt_id).await;

    let chunk = TaskLogChunk {
        attempt_id,
        seq: 1,
        stream: LogStream::Stdout,
        data: b"hello schedar\n".to_vec(),
        ts: Utc::now(),
    };
    hub.publish_log_chunks(attempt_id, std::slice::from_ref(&chunk))
        .await;
    let received = log_rx.recv().await.unwrap();
    assert_eq!(received, chunk);

    hub.publish_task_done(attempt_id, TaskAttemptStatus::Succeeded)
        .await;
    assert_eq!(done_rx.recv().await.unwrap(), TaskAttemptStatus::Succeeded);

    // Dropping receivers allows cleanup_idle_channels to reclaim entries.
    drop(log_rx);
    drop(done_rx);
    hub.log_hub().cleanup_idle_channels().await;

    // Task ready notify stores a permit for single dispatcher consumer.
    hub.notify_task_ready();
    tokio::time::timeout(Duration::from_millis(50), hub.notify_ready().notified())
        .await
        .expect("notify_task_ready should wake notifier");

    // notify_cancel sends CancelTask to local worker stream.
    hub.notify_cancel(
        worker.id,
        task_id,
        attempt_id,
        v1::CancelReason::UserCanceled,
    )
    .await
    .unwrap();
    let msg = rx.recv().await.unwrap().unwrap();
    match msg.payload.unwrap() {
        v1::scheduler_message::Payload::CancelTask(cancel) => {
            assert_eq!(cancel.attempt_id, attempt_id.to_string());
            assert_eq!(cancel.task_instance_id, task_id.to_string());
            assert_eq!(cancel.reason, v1::CancelReason::UserCanceled as i32);
        }
        other => panic!("expected CancelTask, got {other:?}"),
    }
}

#[test]
fn bearer_token_auth_validation() {
    let empty_meta = MetadataMap::new();
    // No token configured -> always allow.
    assert!(validate_bearer_token(&empty_meta, None).is_ok());
    assert!(validate_bearer_token(&empty_meta, Some("")).is_ok());

    // Token configured, missing header -> unauthenticated.
    assert!(validate_bearer_token(&empty_meta, Some("secret-123")).is_err());

    let mut wrong_scheme = MetadataMap::new();
    wrong_scheme.insert(
        "authorization",
        MetadataValue::from_static("Basic secret-123"),
    );
    assert!(validate_bearer_token(&wrong_scheme, Some("secret-123")).is_err());

    let mut wrong_token = MetadataMap::new();
    wrong_token.insert(
        "authorization",
        MetadataValue::from_static("Bearer wrong-tok"),
    );
    assert!(validate_bearer_token(&wrong_token, Some("secret-123")).is_err());

    let mut valid_meta = MetadataMap::new();
    valid_meta.insert(
        "authorization",
        MetadataValue::from_static("Bearer secret-123"),
    );
    assert!(validate_bearer_token(&valid_meta, Some("secret-123")).is_ok());

    let mut valid_lower = MetadataMap::new();
    valid_lower.insert(
        "authorization",
        MetadataValue::from_static("bearer secret-123"),
    );
    assert!(validate_bearer_token(&valid_lower, Some("secret-123")).is_ok());
}

#[test]
fn build_dispatch_message_maps_all_fields() {
    let now = Utc::now();
    let ti_id = new_id();
    let exec_id = new_id();
    let ns_id = new_id();
    let attempt_id = new_id();

    let record = DispatchedTaskRecord {
        task_instance: TaskInstance {
            id: ti_id,
            execution_id: exec_id,
            namespace_id: ns_id,
            node_key: "main".to_string(),
            parent_task_id: None,
            spawn_batch_id: None,
            task_role: TaskRole::Normal,
            shard_index: 0,
            shard_total: 1,
            pinned_worker_id: None,
            executor_type: ExecutorType::Shell,
            executor_config: serde_json::json!({"command": "echo hi"}),
            params_json: serde_json::json!({"env": "test"}),
            secret_refs: vec![],
            target_group: "default".to_string(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 45_000,
            status: TaskInstanceStatus::Dispatched,
            attempt_count: 1,
            max_attempts: 3,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 60_000,
            current_attempt_id: Some(attempt_id),
            leased_worker_id: Some(new_id()),
            lease_expires_at: Some(now),
            ready_at: now,
            cancel_requested_at: None,
            output_json: None,
            error_code: None,
            error_message: None,
            progress_percent: 0,
            progress_message: String::new(),
            reused_from_attempt_id: None,
            started_at: None,
            finished_at: None,
            created_at: now,
            updated_at: now,
        },
        attempt: TaskAttempt {
            id: attempt_id,
            task_instance_id: ti_id,
            execution_id: exec_id,
            attempt_no: 1,
            worker_id: Some(new_id()),
            scheduler_id: "sched-1".to_string(),
            status: TaskAttemptStatus::Dispatched,
            exit_code: None,
            error_code: None,
            error_message: None,
            output_json: None,
            metrics_json: None,
            log_uri: None,
            log_bytes: 0,
            log_truncated: false,
            lease_expires_at: Some(now),
            dispatched_at: now,
            started_at: None,
            finished_at: None,
        },
        namespace_name: "default".to_string(),
        traceparent: Some("00-abc-def-01".to_string()),
        idempotency_key: format!("{ti_id}:1"),
    };

    let msg = build_dispatch_message(record, std::collections::HashMap::new());
    match msg.payload.unwrap() {
        v1::scheduler_message::Payload::DispatchTask(dt) => {
            assert_eq!(dt.task_instance_id, ti_id.to_string());
            assert_eq!(dt.execution_id, exec_id.to_string());
            assert_eq!(dt.attempt_id, attempt_id.to_string());
            assert_eq!(dt.attempt_no, 1);
            assert_eq!(dt.namespace, "default");
            assert_eq!(dt.node_key, "main");
            assert_eq!(dt.task_role, v1::TaskRole::Normal as i32);
            assert_eq!(dt.executor_type, v1::ExecutorType::Shell as i32);
            assert_eq!(dt.timeout_ms, 45_000);
            assert_eq!(dt.traceparent, "00-abc-def-01");
            assert_eq!(dt.idempotency_key, format!("{ti_id}:1"));
            assert!(dt.executor_config_json.contains("echo hi"));
            assert!(dt.params_json.contains("test"));
        }
        other => panic!("expected DispatchTask, got {other:?}"),
    }
}

#[tokio::test]
async fn scheduler_service_starts_and_shuts_down_cleanly() {
    let storage: Arc<dyn Storage> = Arc::new(MockStorage);
    let cfg = SchedulerConfig {
        trigger_poll_interval: Duration::from_millis(50),
        dispatch_poll_interval: Duration::from_millis(50),
        reaper_interval: Duration::from_millis(50),
        scheduler_heartbeat_interval: Duration::from_millis(200),
        ..Default::default()
    };

    let service = SchedulerService::new(storage, cfg);
    let handle = service.handle();
    let _grpc = service.grpc_service();
    assert!(!handle.is_ready());

    let shutdown = CancellationToken::new();
    let task = tokio::spawn(service.run(shutdown.clone()));

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(handle.is_ready());

    shutdown.cancel();
    task.await.unwrap().unwrap();
    assert!(!handle.is_ready());
}

struct EventMockStorage {
    rx: tokio::sync::Mutex<Option<mpsc::Receiver<StorageEvent>>>,
    logs: tokio::sync::Mutex<Vec<TaskLogChunk>>,
    log_reads: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl NamespaceStore for EventMockStorage {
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
    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
        Ok(ClusterStats::default())
    }
}

#[async_trait]
impl JobStore for EventMockStorage {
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
        _: Option<chrono::DateTime<Utc>>,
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
    async fn fire_job_schedule(&self, _: FireScheduleRequest) -> StorageResult<FireScheduleResult> {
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
}

#[async_trait]
impl ExecutionStore for EventMockStorage {
    async fn get_execution(&self, _: Uuid) -> StorageResult<Option<Execution>> {
        Ok(None)
    }
    async fn list_executions(&self, _: ExecutionFilter) -> StorageResult<Vec<Execution>> {
        Ok(vec![])
    }
    async fn get_execution_detail(&self, _: Uuid) -> StorageResult<Option<ExecutionDetail>> {
        Ok(None)
    }
    async fn request_cancel_execution(&self, _: Uuid) -> StorageResult<Vec<CancelAffectedTask>> {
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
        Ok(false)
    }
    async fn mark_task_started(
        &self,
        _: Uuid,
        _: Uuid,
        _: chrono::DateTime<Utc>,
    ) -> StorageResult<bool> {
        Ok(false)
    }
    async fn complete_task_attempt(
        &self,
        _: CompleteTaskRequest,
    ) -> StorageResult<Option<CompleteTaskResult>> {
        Ok(None)
    }
    async fn reap_expired_leases(&self, _: i64) -> StorageResult<Vec<ReapExpiredResult>> {
        Ok(vec![])
    }
    async fn promote_due_retries(&self, _: i64) -> StorageResult<Vec<PromotedRetry>> {
        Ok(vec![])
    }
    async fn append_log_chunks(&self, _: Uuid, chunks: &[NewLogChunk]) -> StorageResult<i64> {
        Ok(chunks.last().map(|c| c.seq).unwrap_or(0))
    }
    async fn list_log_chunks(
        &self,
        attempt_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StorageResult<Vec<TaskLogChunk>> {
        self.log_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let min_seq = after_seq.unwrap_or(0);
        let guard = self.logs.lock().await;
        Ok(guard
            .iter()
            .filter(|c| c.attempt_id == attempt_id && c.seq > min_seq)
            .take(limit.max(0) as usize)
            .cloned()
            .collect())
    }
}

#[async_trait]
impl WorkerStore for EventMockStorage {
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
    async fn set_worker_status(&self, _: Uuid, _: WorkerStatus) -> StorageResult<Option<Worker>> {
        Ok(None)
    }
    async fn list_workers(&self) -> StorageResult<Vec<Worker>> {
        Ok(vec![])
    }
    async fn mark_stale_workers_offline(&self, _: i64) -> StorageResult<Vec<Uuid>> {
        Ok(vec![])
    }
    async fn subscribe_events(&self) -> StorageResult<Option<mpsc::Receiver<StorageEvent>>> {
        Ok(self.rx.lock().await.take())
    }
    async fn upsert_scheduler_node(
        &self,
        _: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode> {
        Err(StorageError::Internal("unused".into()))
    }
}

impl WorkflowStore for EventMockStorage {}
impl SecretStore for EventMockStorage {}
impl AlertStore for EventMockStorage {}
impl BackfillStore for EventMockStorage {}

#[tokio::test]
async fn event_listener_wakes_dispatcher_and_forwards_local_cancels() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let storage: Arc<dyn Storage> = Arc::new(EventMockStorage {
        rx: tokio::sync::Mutex::new(Some(ev_rx)),
        logs: tokio::sync::Mutex::new(vec![]),
        log_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    let registry = LocalWorkerRegistry::new();
    let hub = ControlHub::new(registry.clone());
    let worker = make_worker("w-ev-1", 4, 1, WorkerStatus::Online);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    registry.register(new_id(), &worker, out_tx).await;

    let shutdown = CancellationToken::new();
    let notify = hub.notify_ready();
    let loop_task = tokio::spawn(run_event_listener_loop(storage, hub, shutdown.clone()));

    // 1. TaskReady wakes the dispatcher notify handle.
    let notified = notify.notified();
    ev_tx
        .send(StorageEvent::TaskReady {
            target_group: "default".to_string(),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .unwrap();

    // 2. CancelTask for an unknown remote worker is safely ignored.
    ev_tx
        .send(StorageEvent::CancelTask {
            worker_id: Some(new_id()),
            task_instance_id: new_id(),
            attempt_id: new_id(),
            reason: CancelNotifyReason::UserCanceled,
        })
        .await
        .unwrap();

    // 3. CancelTask for a local worker delivers CancelTask(ConcurrencyReplaced).
    let ti_id = new_id();
    let attempt_id = new_id();
    ev_tx
        .send(StorageEvent::CancelTask {
            worker_id: Some(worker.id),
            task_instance_id: ti_id,
            attempt_id,
            reason: CancelNotifyReason::ConcurrencyReplaced,
        })
        .await
        .unwrap();

    let msg = tokio::time::timeout(Duration::from_secs(2), out_rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match msg.payload.unwrap() {
        v1::scheduler_message::Payload::CancelTask(c) => {
            assert_eq!(c.task_instance_id, ti_id.to_string());
            assert_eq!(c.attempt_id, attempt_id.to_string());
            assert_eq!(c.reason, v1::CancelReason::ConcurrencyReplaced as i32);
        }
        other => panic!("expected CancelTask, got {other:?}"),
    }

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn event_listener_routes_inline_and_pointer_logs_and_attempt_done() {
    let (ev_tx, ev_rx) = mpsc::channel(16);
    let attempt_id = new_id();
    let now = Utc::now();
    let pointer_chunk = TaskLogChunk {
        attempt_id,
        seq: 2,
        stream: schedar_core::LogStream::Stderr,
        data: b"fetched from db\n".to_vec(),
        ts: now,
    };
    let mock = Arc::new(EventMockStorage {
        rx: tokio::sync::Mutex::new(Some(ev_rx)),
        logs: tokio::sync::Mutex::new(vec![pointer_chunk.clone()]),
        log_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    let storage: Arc<dyn Storage> = mock.clone();
    let hub = ControlHub::new(LocalWorkerRegistry::new());
    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(run_event_listener_loop(
        storage,
        hub.clone(),
        shutdown.clone(),
    ));

    // 1. Without subscribers, pointer-only LogAppended must NOT trigger a DB read.
    ev_tx
        .send(StorageEvent::LogAppended {
            attempt_id,
            min_seq: 2,
            max_seq: 2,
            chunks: None,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(mock.log_reads.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 2. Subscribe and send inline LogAppended, pointer-only LogAppended, and AttemptDone.
    let mut log_rx = hub.subscribe_logs(attempt_id).await;
    let mut done_rx = hub.subscribe_task_done(attempt_id).await;

    let inline_chunk = TaskLogChunk {
        attempt_id,
        seq: 1,
        stream: schedar_core::LogStream::Stdout,
        data: b"inline chunk\n".to_vec(),
        ts: now,
    };
    ev_tx
        .send(StorageEvent::LogAppended {
            attempt_id,
            min_seq: 1,
            max_seq: 1,
            chunks: Some(vec![inline_chunk.clone()]),
        })
        .await
        .unwrap();
    let got1 = tokio::time::timeout(Duration::from_secs(2), log_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got1.seq, 1);
    assert_eq!(got1.data, b"inline chunk\n".to_vec());

    ev_tx
        .send(StorageEvent::LogAppended {
            attempt_id,
            min_seq: 2,
            max_seq: 2,
            chunks: None,
        })
        .await
        .unwrap();
    let got2 = tokio::time::timeout(Duration::from_secs(2), log_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got2.seq, 2);
    assert_eq!(got2.data, b"fetched from db\n".to_vec());
    assert_eq!(mock.log_reads.load(std::sync::atomic::Ordering::SeqCst), 1);

    ev_tx
        .send(StorageEvent::AttemptDone {
            attempt_id,
            status: TaskAttemptStatus::Succeeded,
        })
        .await
        .unwrap();
    let got_done = tokio::time::timeout(Duration::from_secs(2), done_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got_done, TaskAttemptStatus::Succeeded);

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn alert_dispatcher_delivers_webhook_and_records_success() {
    use std::sync::Mutex as StdMutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(StdMutex::new(String::new()));
    let received_clone = Arc::clone(&received);

    let server = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            *received_clone.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await;
        }
    });

    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();

    store
        .create_alert_channel(schedar_storage::CreateAlertChannel {
            namespace_id: ns.id,
            name: "test-hook".to_string(),
            kind: schedar_core::AlertChannelKind::Webhook,
            enabled: true,
            events: vec![schedar_core::AlertEventKind::ExecutionFailed],
            config_json: serde_json::json!({
                "url": format!("http://{addr}/hook"),
                "secret": "hook-secret"
            }),
            max_retries: 2,
        })
        .await
        .unwrap();

    // Trigger broadcast job with 0 eligible workers -> immediate ExecutionFailed outbox row.
    let job = store
        .create_job(CreateJob {
            namespace_id: ns.id,
            name: "bc-fail".to_string(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".to_string(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo hi" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Broadcast,
            shard_total: 1,
            target_group: "empty".to_string(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();

    store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let cfg = schedar_scheduler::alerts::AlertDispatcherConfig::default();
    let delivered = schedar_scheduler::alerts::dispatch_due_alerts(&store, &client, &cfg).await;
    assert_eq!(delivered, 1);

    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
    let raw = received.lock().unwrap().clone();
    assert!(
        raw.to_ascii_lowercase()
            .contains("x-schedar-signature-256: sha256="),
        "raw: {raw}"
    );
    assert!(raw.contains("bc-fail"), "raw: {raw}");

    let deliveries = store
        .list_alert_deliveries(schedar_storage::AlertDeliveryFilter {
            namespace_id: Some(ns.id),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(
        deliveries[0].status,
        schedar_core::AlertDeliveryStatus::Succeeded
    );
    assert_eq!(deliveries[0].last_http_status, Some(200));
}
