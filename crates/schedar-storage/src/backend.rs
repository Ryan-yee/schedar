//! Concrete storage backend selector and URL-based factory.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    AlertChannel, AlertDelivery, ApiKey, AuditLog, Backfill, ClusterStats, Execution, ExecutorType,
    Job, Namespace, SchedulerNode, SecretMetadata, SecretRecord, TaskAttempt, TaskInstance,
    TaskLogChunk, TriggerKind, WebhookTrigger, Worker, WorkerStatus, Workflow, WorkflowTrigger,
    WorkflowVersion,
};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};
use crate::postgres::PostgresStore;
use crate::sqlite::SqliteStore;
use crate::traits::{
    AlertDeliveryFilter, AlertStore, AuditLogFilter, BackfillFilter, BackfillStore,
    CancelAffectedTask, ClaimedAlertDelivery, ClaimedJob, ClaimedWorkflow,
    CompleteAlertDeliveryRequest, CompleteTaskRequest, CompleteTaskResult, CreateAlertChannel,
    CreateApiKey, CreateBackfill, CreateJob, CreateNamespace, CreateWebhookTrigger, CreateWorkflow,
    CreateWorkflowTrigger, DispatchedTaskRecord, ExecutionDetail, ExecutionFilter, ExecutionStore,
    FireScheduleRequest, FireScheduleResult, FireWorkflowScheduleRequest, GcPurgeStats, JobFilter,
    JobStore, NamespaceStore, NewAuditLog, NewLogChunk, PromotedRetry, ReapExpiredResult,
    RegisterWorkerRequest, RerunExecutionRequest, RevokeAttempt, RotateSecretCiphertext,
    SecretStore, SpawnSubtasksRequest, SpawnSubtasksResult, Storage, StorageEvent,
    TriggerWorkflowRequest, UpdateAlertChannel, UpdateJob, UpdateWebhookTrigger, UpdateWorkflow,
    UpdateWorkflowTrigger, UpsertSchedulerNodeRequest, UpsertSecret, WebhookTriggerRecord,
    WorkerStore, WorkflowDetail, WorkflowFilter, WorkflowStore,
};

/// Concrete storage backend selected from a database URL scheme.
#[derive(Clone)]
pub enum StorageBackend {
    Sqlite(SqliteStore),
    Postgres(PostgresStore),
}

impl StorageBackend {
    /// Connects to either a `sqlite://` / `sqlite:` or `postgres://` / `postgresql://` URL.
    pub async fn connect(database_url: &str) -> StorageResult<Self> {
        let lower = database_url.trim().to_ascii_lowercase();
        if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            Ok(Self::Postgres(PostgresStore::connect(database_url).await?))
        } else if lower.starts_with("sqlite:") || lower == ":memory:" {
            Ok(Self::Sqlite(SqliteStore::connect(database_url).await?))
        } else {
            Err(StorageError::InvalidArgument(format!(
                "unsupported database URL scheme: `{database_url}` (expected sqlite: or postgres://)"
            )))
        }
    }

    pub fn into_arc(self) -> Arc<dyn Storage> {
        match self {
            Self::Sqlite(store) => Arc::new(store),
            Self::Postgres(store) => Arc::new(store),
        }
    }
}

/// Connects to the database backend matching `database_url` and returns a concrete handle.
pub async fn connect(database_url: &str) -> StorageResult<StorageBackend> {
    StorageBackend::connect(database_url).await
}

macro_rules! delegate {
    ($self:expr, $store:ident => $body:expr) => {
        match $self {
            StorageBackend::Sqlite($store) => $body,
            StorageBackend::Postgres($store) => $body,
        }
    };
}

#[async_trait]
impl NamespaceStore for StorageBackend {
    async fn migrate(&self) -> StorageResult<()> {
        delegate!(self, s => s.migrate().await)
    }

    async fn ensure_default_namespace(&self) -> StorageResult<Namespace> {
        delegate!(self, s => s.ensure_default_namespace().await)
    }

    async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>> {
        delegate!(self, s => s.list_namespaces().await)
    }

    async fn create_namespace(&self, req: CreateNamespace) -> StorageResult<Namespace> {
        delegate!(self, s => s.create_namespace(req).await)
    }

    async fn get_namespace_by_name(&self, name: &str) -> StorageResult<Option<Namespace>> {
        delegate!(self, s => s.get_namespace_by_name(name).await)
    }

    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
        delegate!(self, s => s.get_cluster_stats().await)
    }
}

#[async_trait]
impl JobStore for StorageBackend {
    async fn create_job(&self, req: CreateJob) -> StorageResult<Job> {
        delegate!(self, s => s.create_job(req).await)
    }

    async fn get_job(&self, job_id: Uuid) -> StorageResult<Option<Job>> {
        delegate!(self, s => s.get_job(job_id).await)
    }

    async fn list_jobs(&self, filter: JobFilter) -> StorageResult<Vec<Job>> {
        delegate!(self, s => s.list_jobs(filter).await)
    }

    async fn update_job(&self, job_id: Uuid, req: UpdateJob) -> StorageResult<Job> {
        delegate!(self, s => s.update_job(job_id, req).await)
    }

    async fn delete_job(&self, job_id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.delete_job(job_id).await)
    }

    async fn set_job_enabled(
        &self,
        job_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Job> {
        delegate!(self, s => s.set_job_enabled(job_id, enabled, next_fire_at).await)
    }

    async fn claim_due_jobs(
        &self,
        scheduler_id: &str,
        prefetch_window_secs: i64,
        claim_ttl_secs: i64,
        limit: i64,
    ) -> StorageResult<Vec<ClaimedJob>> {
        delegate!(self, s => s.claim_due_jobs(scheduler_id, prefetch_window_secs, claim_ttl_secs, limit).await)
    }

    async fn fire_job_schedule(
        &self,
        req: FireScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        delegate!(self, s => s.fire_job_schedule(req).await)
    }

    async fn trigger_job_manual(
        &self,
        job_id: Uuid,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        delegate!(self, s => s.trigger_job_manual(job_id, params_json, traceparent).await)
    }

    async fn trigger_job_with_kind(
        &self,
        job_id: Uuid,
        trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        delegate!(self, s => s.trigger_job_with_kind(job_id, trigger_kind, params_json, traceparent).await)
    }
}

#[async_trait]
impl WorkflowStore for StorageBackend {
    async fn create_workflow(&self, req: CreateWorkflow) -> StorageResult<WorkflowDetail> {
        delegate!(self, s => s.create_workflow(req).await)
    }

    async fn get_workflow(&self, workflow_id: Uuid) -> StorageResult<Option<WorkflowDetail>> {
        delegate!(self, s => s.get_workflow(workflow_id).await)
    }

    async fn list_workflows(&self, filter: WorkflowFilter) -> StorageResult<Vec<Workflow>> {
        delegate!(self, s => s.list_workflows(filter).await)
    }

    async fn list_workflow_versions(
        &self,
        workflow_id: Uuid,
    ) -> StorageResult<Vec<WorkflowVersion>> {
        delegate!(self, s => s.list_workflow_versions(workflow_id).await)
    }

    async fn update_workflow(
        &self,
        workflow_id: Uuid,
        req: UpdateWorkflow,
    ) -> StorageResult<WorkflowDetail> {
        delegate!(self, s => s.update_workflow(workflow_id, req).await)
    }

    async fn delete_workflow(&self, workflow_id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.delete_workflow(workflow_id).await)
    }

    async fn set_workflow_enabled(
        &self,
        workflow_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Workflow> {
        delegate!(self, s => s.set_workflow_enabled(workflow_id, enabled, next_fire_at).await)
    }

    async fn claim_due_workflows(
        &self,
        scheduler_id: &str,
        prefetch_window_secs: i64,
        claim_ttl_secs: i64,
        limit: i64,
    ) -> StorageResult<Vec<ClaimedWorkflow>> {
        delegate!(self, s => s.claim_due_workflows(scheduler_id, prefetch_window_secs, claim_ttl_secs, limit).await)
    }

    async fn fire_workflow_schedule(
        &self,
        req: FireWorkflowScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        delegate!(self, s => s.fire_workflow_schedule(req).await)
    }

    async fn trigger_workflow_manual(
        &self,
        req: TriggerWorkflowRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        delegate!(self, s => s.trigger_workflow_manual(req).await)
    }

    async fn trigger_workflow_with_kind(
        &self,
        workflow_id: Uuid,
        trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        delegate!(self, s => s.trigger_workflow_with_kind(workflow_id, trigger_kind, params_json, traceparent).await)
    }

    async fn create_webhook_trigger(
        &self,
        req: CreateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        delegate!(self, s => s.create_webhook_trigger(req).await)
    }

    async fn get_webhook_trigger(&self, trigger_id: Uuid) -> StorageResult<Option<WebhookTrigger>> {
        delegate!(self, s => s.get_webhook_trigger(trigger_id).await)
    }

    async fn update_webhook_trigger(
        &self,
        trigger_id: Uuid,
        req: UpdateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        delegate!(self, s => s.update_webhook_trigger(trigger_id, req).await)
    }

    async fn list_webhook_triggers(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WebhookTrigger>> {
        delegate!(self, s => s.list_webhook_triggers(namespace_id).await)
    }

    async fn delete_webhook_trigger(&self, trigger_id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.delete_webhook_trigger(trigger_id).await)
    }

    async fn lookup_webhook_trigger_by_hash(
        &self,
        token_hash: &str,
    ) -> StorageResult<Option<WebhookTriggerRecord>> {
        delegate!(self, s => s.lookup_webhook_trigger_by_hash(token_hash).await)
    }

    async fn create_workflow_trigger(
        &self,
        req: CreateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        delegate!(self, s => s.create_workflow_trigger(req).await)
    }

    async fn get_workflow_trigger(
        &self,
        trigger_id: Uuid,
    ) -> StorageResult<Option<WorkflowTrigger>> {
        delegate!(self, s => s.get_workflow_trigger(trigger_id).await)
    }

    async fn update_workflow_trigger(
        &self,
        trigger_id: Uuid,
        req: UpdateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        delegate!(self, s => s.update_workflow_trigger(trigger_id, req).await)
    }

    async fn list_workflow_triggers(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WorkflowTrigger>> {
        delegate!(self, s => s.list_workflow_triggers(namespace_id).await)
    }

    async fn delete_workflow_trigger(&self, trigger_id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.delete_workflow_trigger(trigger_id).await)
    }
}

#[async_trait]
impl ExecutionStore for StorageBackend {
    async fn get_execution(&self, execution_id: Uuid) -> StorageResult<Option<Execution>> {
        delegate!(self, s => s.get_execution(execution_id).await)
    }

    async fn list_executions(&self, filter: ExecutionFilter) -> StorageResult<Vec<Execution>> {
        delegate!(self, s => s.list_executions(filter).await)
    }

    async fn get_execution_detail(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Option<ExecutionDetail>> {
        delegate!(self, s => s.get_execution_detail(execution_id).await)
    }

    async fn request_cancel_execution(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Vec<CancelAffectedTask>> {
        delegate!(self, s => s.request_cancel_execution(execution_id).await)
    }

    async fn rerun_execution(
        &self,
        req: RerunExecutionRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        delegate!(self, s => s.rerun_execution(req).await)
    }

    async fn claim_ready_tasks_for_worker(
        &self,
        worker_id: Uuid,
        scheduler_id: &str,
        worker_group: &str,
        executors: &[ExecutorType],
        tags: &[String],
        limit: i64,
        dispatch_ack_timeout_secs: i64,
    ) -> StorageResult<Vec<DispatchedTaskRecord>> {
        delegate!(self, s => s.claim_ready_tasks_for_worker(
            worker_id, scheduler_id, worker_group, executors, tags, limit, dispatch_ack_timeout_secs
        ).await)
    }

    async fn reject_dispatched_task(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
    ) -> StorageResult<bool> {
        delegate!(self, s => s.reject_dispatched_task(task_instance_id, attempt_id).await)
    }

    async fn mark_task_started(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        started_at: DateTime<Utc>,
    ) -> StorageResult<bool> {
        delegate!(self, s => s.mark_task_started(task_instance_id, attempt_id, started_at).await)
    }

    async fn complete_task_attempt(
        &self,
        req: CompleteTaskRequest,
    ) -> StorageResult<Option<CompleteTaskResult>> {
        delegate!(self, s => s.complete_task_attempt(req).await)
    }

    async fn spawn_subtasks(
        &self,
        req: SpawnSubtasksRequest,
    ) -> StorageResult<SpawnSubtasksResult> {
        delegate!(self, s => s.spawn_subtasks(req).await)
    }

    async fn update_task_progress(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        percent: i32,
        message: &str,
    ) -> StorageResult<bool> {
        delegate!(self, s => s.update_task_progress(task_instance_id, attempt_id, percent, message).await)
    }

    async fn reap_expired_leases(&self, limit: i64) -> StorageResult<Vec<ReapExpiredResult>> {
        delegate!(self, s => s.reap_expired_leases(limit).await)
    }

    async fn promote_due_retries(&self, limit: i64) -> StorageResult<Vec<PromotedRetry>> {
        delegate!(self, s => s.promote_due_retries(limit).await)
    }

    async fn append_log_chunks(
        &self,
        attempt_id: Uuid,
        chunks: &[NewLogChunk],
    ) -> StorageResult<i64> {
        delegate!(self, s => s.append_log_chunks(attempt_id, chunks).await)
    }

    async fn list_log_chunks(
        &self,
        attempt_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StorageResult<Vec<TaskLogChunk>> {
        delegate!(self, s => s.list_log_chunks(attempt_id, after_seq, limit).await)
    }

    async fn get_task_attempt(&self, attempt_id: Uuid) -> StorageResult<Option<TaskAttempt>> {
        delegate!(self, s => s.get_task_attempt(attempt_id).await)
    }

    async fn list_archivable_attempts(
        &self,
        finished_before: DateTime<Utc>,
        limit: i64,
    ) -> StorageResult<Vec<TaskAttempt>> {
        delegate!(self, s => s.list_archivable_attempts(finished_before, limit).await)
    }

    async fn mark_attempt_logs_archived(
        &self,
        attempt_id: Uuid,
        log_uri: &str,
    ) -> StorageResult<bool> {
        delegate!(self, s => s.mark_attempt_logs_archived(attempt_id, log_uri).await)
    }

    async fn purge_expired_history(
        &self,
        cutoff: DateTime<Utc>,
        batch_size: i64,
    ) -> StorageResult<GcPurgeStats> {
        delegate!(self, s => s.purge_expired_history(cutoff, batch_size).await)
    }
}

#[async_trait]
impl WorkerStore for StorageBackend {
    async fn upsert_worker_register(
        &self,
        req: RegisterWorkerRequest,
    ) -> StorageResult<(Worker, Vec<Uuid>)> {
        delegate!(self, s => s.upsert_worker_register(req).await)
    }

    async fn heartbeat_worker(
        &self,
        worker_id: Uuid,
        scheduler_id: &str,
        used_slots: i32,
        max_slots: i32,
        metrics_json: serde_json::Value,
        active_attempt_ids: &[Uuid],
        lease_ttl_secs: i64,
    ) -> StorageResult<Vec<RevokeAttempt>> {
        delegate!(self, s => s.heartbeat_worker(
            worker_id, scheduler_id, used_slots, max_slots, metrics_json, active_attempt_ids, lease_ttl_secs
        ).await)
    }

    async fn set_worker_status(
        &self,
        worker_id: Uuid,
        status: WorkerStatus,
    ) -> StorageResult<Option<Worker>> {
        delegate!(self, s => s.set_worker_status(worker_id, status).await)
    }

    async fn list_workers(&self) -> StorageResult<Vec<Worker>> {
        delegate!(self, s => s.list_workers().await)
    }

    async fn mark_stale_workers_offline(&self, stale_after_secs: i64) -> StorageResult<Vec<Uuid>> {
        delegate!(self, s => s.mark_stale_workers_offline(stale_after_secs).await)
    }

    async fn upsert_scheduler_node(
        &self,
        req: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode> {
        delegate!(self, s => s.upsert_scheduler_node(req).await)
    }

    async fn subscribe_events(
        &self,
    ) -> StorageResult<Option<tokio::sync::mpsc::Receiver<StorageEvent>>> {
        delegate!(self, s => s.subscribe_events().await)
    }
}

#[async_trait]
impl SecretStore for StorageBackend {
    async fn upsert_secret(&self, req: UpsertSecret) -> StorageResult<SecretMetadata> {
        delegate!(self, s => s.upsert_secret(req).await)
    }

    async fn list_secrets(&self, namespace_id: Option<Uuid>) -> StorageResult<Vec<SecretMetadata>> {
        delegate!(self, s => s.list_secrets(namespace_id).await)
    }

    async fn delete_secret(&self, namespace_id: Uuid, name: &str) -> StorageResult<bool> {
        delegate!(self, s => s.delete_secret(namespace_id, name).await)
    }

    async fn get_secrets_by_names(
        &self,
        namespace_id: Uuid,
        names: &[String],
    ) -> StorageResult<Vec<SecretRecord>> {
        delegate!(self, s => s.get_secrets_by_names(namespace_id, names).await)
    }

    async fn list_secrets_for_rotation(
        &self,
        target_version: i32,
        after_id: Option<Uuid>,
        limit: i64,
    ) -> StorageResult<Vec<SecretRecord>> {
        delegate!(self, s => s.list_secrets_for_rotation(target_version, after_id, limit).await)
    }

    async fn rotate_secret_ciphertext(&self, req: RotateSecretCiphertext) -> StorageResult<bool> {
        delegate!(self, s => s.rotate_secret_ciphertext(req).await)
    }

    async fn create_api_key(&self, req: CreateApiKey) -> StorageResult<ApiKey> {
        delegate!(self, s => s.create_api_key(req).await)
    }

    async fn list_api_keys(&self) -> StorageResult<Vec<ApiKey>> {
        delegate!(self, s => s.list_api_keys().await)
    }

    async fn revoke_api_key(&self, id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.revoke_api_key(id).await)
    }

    async fn authenticate_api_key(&self, key_hash: &str) -> StorageResult<Option<ApiKey>> {
        delegate!(self, s => s.authenticate_api_key(key_hash).await)
    }

    async fn append_audit_log(&self, req: NewAuditLog) -> StorageResult<AuditLog> {
        delegate!(self, s => s.append_audit_log(req).await)
    }

    async fn list_audit_logs(&self, filter: AuditLogFilter) -> StorageResult<Vec<AuditLog>> {
        delegate!(self, s => s.list_audit_logs(filter).await)
    }
}

#[async_trait]
impl AlertStore for StorageBackend {
    async fn create_alert_channel(&self, req: CreateAlertChannel) -> StorageResult<AlertChannel> {
        delegate!(self, s => s.create_alert_channel(req).await)
    }

    async fn get_alert_channel(&self, channel_id: Uuid) -> StorageResult<Option<AlertChannel>> {
        delegate!(self, s => s.get_alert_channel(channel_id).await)
    }

    async fn list_alert_channels(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<AlertChannel>> {
        delegate!(self, s => s.list_alert_channels(namespace_id).await)
    }

    async fn update_alert_channel(
        &self,
        channel_id: Uuid,
        req: UpdateAlertChannel,
    ) -> StorageResult<AlertChannel> {
        delegate!(self, s => s.update_alert_channel(channel_id, req).await)
    }

    async fn delete_alert_channel(&self, channel_id: Uuid) -> StorageResult<bool> {
        delegate!(self, s => s.delete_alert_channel(channel_id).await)
    }

    async fn list_alert_deliveries(
        &self,
        filter: AlertDeliveryFilter,
    ) -> StorageResult<Vec<AlertDelivery>> {
        delegate!(self, s => s.list_alert_deliveries(filter).await)
    }

    async fn claim_due_alert_deliveries(
        &self,
        limit: i64,
        lease_secs: i64,
    ) -> StorageResult<Vec<ClaimedAlertDelivery>> {
        delegate!(self, s => s.claim_due_alert_deliveries(limit, lease_secs).await)
    }

    async fn complete_alert_delivery(
        &self,
        req: CompleteAlertDeliveryRequest,
    ) -> StorageResult<bool> {
        delegate!(self, s => s.complete_alert_delivery(req).await)
    }
}

#[async_trait]
impl BackfillStore for StorageBackend {
    async fn create_backfill(&self, req: CreateBackfill) -> StorageResult<Backfill> {
        delegate!(self, s => s.create_backfill(req).await)
    }

    async fn get_backfill(&self, backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        delegate!(self, s => s.get_backfill(backfill_id).await)
    }

    async fn list_backfills(&self, filter: BackfillFilter) -> StorageResult<Vec<Backfill>> {
        delegate!(self, s => s.list_backfills(filter).await)
    }

    async fn cancel_backfill(&self, backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        delegate!(self, s => s.cancel_backfill(backfill_id).await)
    }

    async fn advance_active_backfills(&self, limit: i64) -> StorageResult<usize> {
        delegate!(self, s => s.advance_active_backfills(limit).await)
    }
}
