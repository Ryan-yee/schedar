//! SQLite backend implementing `Storage` for Schedar v0.1.

mod alerts;
mod backfills;
mod dispatch;
mod executions;
mod jobs;
mod logs;
mod maintenance;
mod mapreduce;
mod migrate;
mod namespaces;
mod rows;
mod schedule;
mod security;
mod triggers;
mod workers;
mod workflows;

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    AlertChannel, AlertDelivery, ApiKey, AuditLog, Backfill, ClusterStats, Execution, ExecutorType,
    Job, Namespace, SchedulerNode, SecretMetadata, SecretRecord, TaskAttempt, TaskInstance,
    TaskLogChunk, TriggerKind, WebhookTrigger, Worker, WorkerStatus, Workflow, WorkflowTrigger,
    WorkflowVersion,
};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{Sqlite, Transaction};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};
use crate::traits::{
    AlertDeliveryFilter, AlertStore, AuditLogFilter, BackfillFilter, BackfillStore,
    CancelAffectedTask, ClaimedAlertDelivery, ClaimedJob, ClaimedWorkflow,
    CompleteAlertDeliveryRequest, CompleteTaskRequest, CompleteTaskResult, CreateAlertChannel,
    CreateApiKey, CreateBackfill, CreateJob, CreateNamespace, CreateWebhookTrigger, CreateWorkflow,
    CreateWorkflowTrigger, DispatchedTaskRecord, ExecutionDetail, ExecutionFilter, ExecutionStore,
    FireScheduleRequest, FireScheduleResult, FireWorkflowScheduleRequest, GcPurgeStats, JobFilter,
    JobStore, NamespaceStore, NewAuditLog, NewLogChunk, PromotedRetry, ReapExpiredResult,
    RegisterWorkerRequest, RerunExecutionRequest, RevokeAttempt, RotateSecretCiphertext,
    SecretStore, SpawnSubtasksRequest, SpawnSubtasksResult, TriggerWorkflowRequest,
    UpdateAlertChannel, UpdateJob, UpdateWebhookTrigger, UpdateWorkflow, UpdateWorkflowTrigger,
    UpsertSchedulerNodeRequest, UpsertSecret, WebhookTriggerRecord, WorkerStore, WorkflowDetail,
    WorkflowFilter, WorkflowStore,
};

#[derive(Clone)]
pub struct SqliteStore {
    write_pool: SqlitePool,
    read_pool: SqlitePool,
}

impl SqliteStore {
    /// Connects to a SQLite database with WAL, `synchronous=NORMAL`, `foreign_keys=ON`,
    /// and `busy_timeout=5000`.
    pub async fn connect(database_url: &str) -> StorageResult<Self> {
        let is_memory = is_sqlite_memory_url(database_url);
        let opts = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_millis(5000));

        let write_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts.clone())
            .await?;

        let read_pool = if is_memory {
            write_pool.clone()
        } else {
            SqlitePoolOptions::new()
                .max_connections(4)
                .connect_with(opts)
                .await?
        };

        Ok(Self {
            write_pool,
            read_pool,
        })
    }

    pub fn write_pool(&self) -> &SqlitePool {
        &self.write_pool
    }

    pub fn read_pool(&self) -> &SqlitePool {
        &self.read_pool
    }

    pub(super) async fn begin_immediate(&self) -> StorageResult<Transaction<'_, Sqlite>> {
        Ok(self.write_pool.begin_with("BEGIN IMMEDIATE").await?)
    }
}

fn is_sqlite_memory_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower == "sqlite::memory:"
        || lower == ":memory:"
        || lower.starts_with("sqlite::memory:?")
        || lower.contains("mode=memory")
}

pub(super) fn map_sqlite_conflict(err: sqlx::Error, context: &str) -> StorageError {
    if let sqlx::Error::Database(ref db_err) = err {
        if db_err.is_unique_violation() {
            return StorageError::Conflict(format!("{context}: {db_err}"));
        }
    }
    StorageError::Database(err)
}

#[async_trait]
impl NamespaceStore for SqliteStore {
    async fn migrate(&self) -> StorageResult<()> {
        migrate::migrate(self).await
    }

    async fn ensure_default_namespace(&self) -> StorageResult<Namespace> {
        namespaces::ensure_default_namespace(self).await
    }

    async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>> {
        namespaces::list_namespaces(self).await
    }

    async fn create_namespace(&self, req: CreateNamespace) -> StorageResult<Namespace> {
        namespaces::create_namespace(self, req).await
    }

    async fn get_namespace_by_name(&self, name: &str) -> StorageResult<Option<Namespace>> {
        namespaces::get_namespace_by_name(self, name).await
    }

    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
        maintenance::get_cluster_stats(self).await
    }
}

#[async_trait]
impl JobStore for SqliteStore {
    async fn create_job(&self, req: CreateJob) -> StorageResult<Job> {
        jobs::create_job(self, req).await
    }

    async fn get_job(&self, job_id: Uuid) -> StorageResult<Option<Job>> {
        jobs::get_job(self, job_id).await
    }

    async fn list_jobs(&self, filter: JobFilter) -> StorageResult<Vec<Job>> {
        jobs::list_jobs(self, filter).await
    }

    async fn update_job(&self, job_id: Uuid, req: UpdateJob) -> StorageResult<Job> {
        jobs::update_job(self, job_id, req).await
    }

    async fn delete_job(&self, job_id: Uuid) -> StorageResult<bool> {
        jobs::delete_job(self, job_id).await
    }

    async fn set_job_enabled(
        &self,
        job_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Job> {
        jobs::set_job_enabled(self, job_id, enabled, next_fire_at).await
    }

    async fn claim_due_jobs(
        &self,
        scheduler_id: &str,
        prefetch_window_secs: i64,
        claim_ttl_secs: i64,
        limit: i64,
    ) -> StorageResult<Vec<ClaimedJob>> {
        schedule::claim_due_jobs(
            self,
            scheduler_id,
            prefetch_window_secs,
            claim_ttl_secs,
            limit,
        )
        .await
    }

    async fn fire_job_schedule(
        &self,
        req: FireScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        schedule::fire_job_schedule(self, req).await
    }

    async fn trigger_job_manual(
        &self,
        job_id: Uuid,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        schedule::trigger_job_manual(self, job_id, params_json, traceparent).await
    }

    async fn trigger_job_with_kind(
        &self,
        job_id: Uuid,
        trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        schedule::trigger_job_with_kind(self, job_id, trigger_kind, params_json, traceparent).await
    }
}

#[async_trait]
impl WorkflowStore for SqliteStore {
    async fn create_workflow(&self, req: CreateWorkflow) -> StorageResult<WorkflowDetail> {
        workflows::create_workflow(self, req).await
    }

    async fn get_workflow(&self, workflow_id: Uuid) -> StorageResult<Option<WorkflowDetail>> {
        workflows::get_workflow(self, workflow_id).await
    }

    async fn list_workflows(&self, filter: WorkflowFilter) -> StorageResult<Vec<Workflow>> {
        workflows::list_workflows(self, filter).await
    }

    async fn list_workflow_versions(
        &self,
        workflow_id: Uuid,
    ) -> StorageResult<Vec<WorkflowVersion>> {
        workflows::list_workflow_versions(self, workflow_id).await
    }

    async fn update_workflow(
        &self,
        workflow_id: Uuid,
        req: UpdateWorkflow,
    ) -> StorageResult<WorkflowDetail> {
        workflows::update_workflow(self, workflow_id, req).await
    }

    async fn delete_workflow(&self, workflow_id: Uuid) -> StorageResult<bool> {
        workflows::delete_workflow(self, workflow_id).await
    }

    async fn set_workflow_enabled(
        &self,
        workflow_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Workflow> {
        workflows::set_workflow_enabled(self, workflow_id, enabled, next_fire_at).await
    }

    async fn claim_due_workflows(
        &self,
        scheduler_id: &str,
        prefetch_window_secs: i64,
        claim_ttl_secs: i64,
        limit: i64,
    ) -> StorageResult<Vec<ClaimedWorkflow>> {
        workflows::claim_due_workflows(
            self,
            scheduler_id,
            prefetch_window_secs,
            claim_ttl_secs,
            limit,
        )
        .await
    }

    async fn fire_workflow_schedule(
        &self,
        req: FireWorkflowScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        workflows::fire_workflow_schedule(self, req).await
    }

    async fn trigger_workflow_manual(
        &self,
        req: TriggerWorkflowRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        workflows::trigger_workflow_manual(self, req).await
    }

    async fn trigger_workflow_with_kind(
        &self,
        workflow_id: Uuid,
        trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        workflows::trigger_workflow_with_kind(
            self,
            workflow_id,
            trigger_kind,
            params_json,
            traceparent,
        )
        .await
    }

    async fn create_webhook_trigger(
        &self,
        req: CreateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        triggers::create_webhook_trigger(self, req).await
    }

    async fn get_webhook_trigger(&self, trigger_id: Uuid) -> StorageResult<Option<WebhookTrigger>> {
        triggers::get_webhook_trigger(self, trigger_id).await
    }

    async fn update_webhook_trigger(
        &self,
        trigger_id: Uuid,
        req: UpdateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        triggers::update_webhook_trigger(self, trigger_id, req).await
    }

    async fn list_webhook_triggers(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WebhookTrigger>> {
        triggers::list_webhook_triggers(self, namespace_id).await
    }

    async fn delete_webhook_trigger(&self, trigger_id: Uuid) -> StorageResult<bool> {
        triggers::delete_webhook_trigger(self, trigger_id).await
    }

    async fn lookup_webhook_trigger_by_hash(
        &self,
        token_hash: &str,
    ) -> StorageResult<Option<WebhookTriggerRecord>> {
        triggers::lookup_webhook_trigger_by_hash(self, token_hash).await
    }

    async fn create_workflow_trigger(
        &self,
        req: CreateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        triggers::create_workflow_trigger(self, req).await
    }

    async fn get_workflow_trigger(
        &self,
        trigger_id: Uuid,
    ) -> StorageResult<Option<WorkflowTrigger>> {
        triggers::get_workflow_trigger(self, trigger_id).await
    }

    async fn update_workflow_trigger(
        &self,
        trigger_id: Uuid,
        req: UpdateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        triggers::update_workflow_trigger(self, trigger_id, req).await
    }

    async fn list_workflow_triggers(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WorkflowTrigger>> {
        triggers::list_workflow_triggers(self, namespace_id).await
    }

    async fn delete_workflow_trigger(&self, trigger_id: Uuid) -> StorageResult<bool> {
        triggers::delete_workflow_trigger(self, trigger_id).await
    }
}

#[async_trait]
impl ExecutionStore for SqliteStore {
    async fn get_execution(&self, execution_id: Uuid) -> StorageResult<Option<Execution>> {
        executions::get_execution(self, execution_id).await
    }

    async fn list_executions(&self, filter: ExecutionFilter) -> StorageResult<Vec<Execution>> {
        executions::list_executions(self, filter).await
    }

    async fn get_execution_detail(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Option<ExecutionDetail>> {
        executions::get_execution_detail(self, execution_id).await
    }

    async fn request_cancel_execution(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Vec<CancelAffectedTask>> {
        executions::request_cancel_execution(self, execution_id).await
    }

    async fn rerun_execution(
        &self,
        req: RerunExecutionRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        workflows::rerun_execution(self, req).await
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
        dispatch::claim_ready_tasks_for_worker(
            self,
            worker_id,
            scheduler_id,
            worker_group,
            executors,
            tags,
            limit,
            dispatch_ack_timeout_secs,
        )
        .await
    }

    async fn reject_dispatched_task(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
    ) -> StorageResult<bool> {
        dispatch::reject_dispatched_task(self, task_instance_id, attempt_id).await
    }

    async fn mark_task_started(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        started_at: DateTime<Utc>,
    ) -> StorageResult<bool> {
        dispatch::mark_task_started(self, task_instance_id, attempt_id, started_at).await
    }

    async fn complete_task_attempt(
        &self,
        req: CompleteTaskRequest,
    ) -> StorageResult<Option<CompleteTaskResult>> {
        dispatch::complete_task_attempt(self, req).await
    }

    async fn spawn_subtasks(
        &self,
        req: SpawnSubtasksRequest,
    ) -> StorageResult<SpawnSubtasksResult> {
        mapreduce::spawn_subtasks(self, req).await
    }

    async fn update_task_progress(
        &self,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        percent: i32,
        message: &str,
    ) -> StorageResult<bool> {
        dispatch::update_task_progress(self, task_instance_id, attempt_id, percent, message).await
    }

    async fn reap_expired_leases(&self, limit: i64) -> StorageResult<Vec<ReapExpiredResult>> {
        maintenance::reap_expired_leases(self, limit).await
    }

    async fn promote_due_retries(&self, limit: i64) -> StorageResult<Vec<PromotedRetry>> {
        maintenance::promote_due_retries(self, limit).await
    }

    async fn append_log_chunks(
        &self,
        attempt_id: Uuid,
        chunks: &[NewLogChunk],
    ) -> StorageResult<i64> {
        logs::append_log_chunks(self, attempt_id, chunks).await
    }

    async fn list_log_chunks(
        &self,
        attempt_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StorageResult<Vec<TaskLogChunk>> {
        logs::list_log_chunks(self, attempt_id, after_seq, limit).await
    }

    async fn get_task_attempt(&self, attempt_id: Uuid) -> StorageResult<Option<TaskAttempt>> {
        logs::get_task_attempt(self, attempt_id).await
    }

    async fn list_archivable_attempts(
        &self,
        finished_before: DateTime<Utc>,
        limit: i64,
    ) -> StorageResult<Vec<TaskAttempt>> {
        logs::list_archivable_attempts(self, finished_before, limit).await
    }

    async fn mark_attempt_logs_archived(
        &self,
        attempt_id: Uuid,
        log_uri: &str,
    ) -> StorageResult<bool> {
        logs::mark_attempt_logs_archived(self, attempt_id, log_uri).await
    }

    async fn purge_expired_history(
        &self,
        cutoff: DateTime<Utc>,
        batch_size: i64,
    ) -> StorageResult<GcPurgeStats> {
        maintenance::purge_expired_history(self, cutoff, batch_size).await
    }
}

#[async_trait]
impl WorkerStore for SqliteStore {
    async fn upsert_worker_register(
        &self,
        req: RegisterWorkerRequest,
    ) -> StorageResult<(Worker, Vec<Uuid>)> {
        workers::upsert_worker_register(self, req).await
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
        workers::heartbeat_worker(
            self,
            worker_id,
            scheduler_id,
            used_slots,
            max_slots,
            metrics_json,
            active_attempt_ids,
            lease_ttl_secs,
        )
        .await
    }

    async fn set_worker_status(
        &self,
        worker_id: Uuid,
        status: WorkerStatus,
    ) -> StorageResult<Option<Worker>> {
        workers::set_worker_status(self, worker_id, status).await
    }

    async fn list_workers(&self) -> StorageResult<Vec<Worker>> {
        workers::list_workers(self).await
    }

    async fn mark_stale_workers_offline(&self, stale_after_secs: i64) -> StorageResult<Vec<Uuid>> {
        maintenance::mark_stale_workers_offline(self, stale_after_secs).await
    }

    async fn upsert_scheduler_node(
        &self,
        req: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode> {
        maintenance::upsert_scheduler_node(self, req).await
    }
}

#[async_trait]
impl SecretStore for SqliteStore {
    async fn upsert_secret(&self, req: UpsertSecret) -> StorageResult<SecretMetadata> {
        security::upsert_secret(self, req).await
    }

    async fn list_secrets(&self, namespace_id: Option<Uuid>) -> StorageResult<Vec<SecretMetadata>> {
        security::list_secrets(self, namespace_id).await
    }

    async fn delete_secret(&self, namespace_id: Uuid, name: &str) -> StorageResult<bool> {
        security::delete_secret(self, namespace_id, name).await
    }

    async fn get_secrets_by_names(
        &self,
        namespace_id: Uuid,
        names: &[String],
    ) -> StorageResult<Vec<SecretRecord>> {
        security::get_secrets_by_names(self, namespace_id, names).await
    }

    async fn list_secrets_for_rotation(
        &self,
        target_version: i32,
        after_id: Option<Uuid>,
        limit: i64,
    ) -> StorageResult<Vec<SecretRecord>> {
        security::list_secrets_for_rotation(self, target_version, after_id, limit).await
    }

    async fn rotate_secret_ciphertext(&self, req: RotateSecretCiphertext) -> StorageResult<bool> {
        security::rotate_secret_ciphertext(self, req).await
    }

    async fn create_api_key(&self, req: CreateApiKey) -> StorageResult<ApiKey> {
        security::create_api_key(self, req).await
    }

    async fn list_api_keys(&self) -> StorageResult<Vec<ApiKey>> {
        security::list_api_keys(self).await
    }

    async fn revoke_api_key(&self, id: Uuid) -> StorageResult<bool> {
        security::revoke_api_key(self, id).await
    }

    async fn authenticate_api_key(&self, key_hash: &str) -> StorageResult<Option<ApiKey>> {
        security::authenticate_api_key(self, key_hash).await
    }

    async fn append_audit_log(&self, req: NewAuditLog) -> StorageResult<AuditLog> {
        security::append_audit_log(self, req).await
    }

    async fn list_audit_logs(&self, filter: AuditLogFilter) -> StorageResult<Vec<AuditLog>> {
        security::list_audit_logs(self, filter).await
    }
}

#[async_trait]
impl AlertStore for SqliteStore {
    async fn create_alert_channel(&self, req: CreateAlertChannel) -> StorageResult<AlertChannel> {
        alerts::create_alert_channel(self, req).await
    }

    async fn get_alert_channel(&self, channel_id: Uuid) -> StorageResult<Option<AlertChannel>> {
        alerts::get_alert_channel(self, channel_id).await
    }

    async fn list_alert_channels(
        &self,
        namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<AlertChannel>> {
        alerts::list_alert_channels(self, namespace_id).await
    }

    async fn update_alert_channel(
        &self,
        channel_id: Uuid,
        req: UpdateAlertChannel,
    ) -> StorageResult<AlertChannel> {
        alerts::update_alert_channel(self, channel_id, req).await
    }

    async fn delete_alert_channel(&self, channel_id: Uuid) -> StorageResult<bool> {
        alerts::delete_alert_channel(self, channel_id).await
    }

    async fn list_alert_deliveries(
        &self,
        filter: AlertDeliveryFilter,
    ) -> StorageResult<Vec<AlertDelivery>> {
        alerts::list_alert_deliveries(self, filter).await
    }

    async fn claim_due_alert_deliveries(
        &self,
        limit: i64,
        lease_secs: i64,
    ) -> StorageResult<Vec<ClaimedAlertDelivery>> {
        alerts::claim_due_alert_deliveries(self, limit, lease_secs).await
    }

    async fn complete_alert_delivery(
        &self,
        req: CompleteAlertDeliveryRequest,
    ) -> StorageResult<bool> {
        alerts::complete_alert_delivery(self, req).await
    }
}

#[async_trait]
impl BackfillStore for SqliteStore {
    async fn create_backfill(&self, req: CreateBackfill) -> StorageResult<Backfill> {
        backfills::create_backfill(self, req).await
    }

    async fn get_backfill(&self, backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        backfills::get_backfill(self, backfill_id).await
    }

    async fn list_backfills(&self, filter: BackfillFilter) -> StorageResult<Vec<Backfill>> {
        backfills::list_backfills(self, filter).await
    }

    async fn cancel_backfill(&self, backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        backfills::cancel_backfill(self, backfill_id).await
    }

    async fn advance_active_backfills(&self, limit: i64) -> StorageResult<usize> {
        backfills::advance_active_backfills(self, limit).await
    }
}
