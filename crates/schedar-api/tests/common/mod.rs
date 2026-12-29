//! Shared mock storage and bridge fixtures for `schedar-api` integration tests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_api::SchedulerBridge;
use schedar_core::{
    new_id, ApiKey, AuditLog, ClusterStats, Execution, ExecutionStatus, ExecutorType, Job,
    Namespace, SchedulerNode, SecretMetadata, SecretRecord, TargetKind, TaskAttempt,
    TaskAttemptStatus, TaskInstance, TaskInstanceStatus, TaskLogChunk, TaskRole, TriggerKind,
    Worker, WorkerStatus,
};
use schedar_storage::{
    AlertStore, AuditLogFilter, BackfillStore, CancelAffectedTask, ClaimedJob,
    CompleteTaskRequest, CompleteTaskResult, CreateApiKey, CreateJob, CreateNamespace,
    DispatchedTaskRecord, ExecutionDetail, ExecutionFilter, ExecutionStore, FireScheduleRequest,
    FireScheduleResult, JobFilter, JobStore, NamespaceStore, NewAuditLog, NewLogChunk,
    PromotedRetry, ReapExpiredResult, RegisterWorkerRequest, RevokeAttempt, SecretStore,
    StorageError, StorageResult, UpdateJob, UpsertSchedulerNodeRequest, UpsertSecret, WorkerStore,
    WorkflowStore,
};
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Default)]
struct MockData {
    namespaces: Vec<Namespace>,
    jobs: HashMap<Uuid, Job>,
    executions: HashMap<Uuid, Execution>,
    tasks: HashMap<Uuid, TaskInstance>,
    attempts: HashMap<Uuid, TaskAttempt>,
    logs: HashMap<Uuid, Vec<TaskLogChunk>>,
    workers: Vec<Worker>,
    secrets: HashMap<(Uuid, String), SecretRecord>,
    api_keys: HashMap<Uuid, (ApiKey, String)>,
    audit_logs: Vec<AuditLog>,
}

#[derive(Clone, Default)]
pub struct MockStorage {
    data: Arc<Mutex<MockData>>,
}

#[async_trait]
impl NamespaceStore for MockStorage {
    async fn migrate(&self) -> StorageResult<()> {
        Ok(())
    }

    async fn ensure_default_namespace(&self) -> StorageResult<Namespace> {
        let mut d = self.data.lock().unwrap();
        if let Some(ns) = d.namespaces.iter().find(|n| n.name == "default") {
            return Ok(ns.clone());
        }
        let now = Utc::now();
        let ns = Namespace {
            id: new_id(),
            name: "default".to_string(),
            description: "Default namespace".to_string(),
            created_at: now,
            updated_at: now,
        };
        d.namespaces.push(ns.clone());
        Ok(ns)
    }

    async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>> {
        Ok(self.data.lock().unwrap().namespaces.clone())
    }

    async fn create_namespace(&self, req: CreateNamespace) -> StorageResult<Namespace> {
        let mut d = self.data.lock().unwrap();
        if d.namespaces.iter().any(|n| n.name == req.name) {
            return Err(StorageError::Conflict(format!(
                "namespace `{}` already exists",
                req.name
            )));
        }
        let now = Utc::now();
        let ns = Namespace {
            id: new_id(),
            name: req.name,
            description: req.description,
            created_at: now,
            updated_at: now,
        };
        d.namespaces.push(ns.clone());
        Ok(ns)
    }

    async fn get_namespace_by_name(&self, name: &str) -> StorageResult<Option<Namespace>> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .namespaces
            .iter()
            .find(|n| n.name == name)
            .cloned())
    }

    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats> {
        let d = self.data.lock().unwrap();
        let total_jobs = d.jobs.len() as i64;
        let enabled_jobs = d.jobs.values().filter(|j| j.enabled).count() as i64;
        let running_executions = d
            .executions
            .values()
            .filter(|e| e.status == ExecutionStatus::Running)
            .count() as i64;
        let pending_executions = d
            .executions
            .values()
            .filter(|e| e.status == ExecutionStatus::Pending)
            .count() as i64;
        Ok(ClusterStats {
            total_jobs,
            enabled_jobs,
            pending_executions,
            running_executions,
            online_workers: d.workers.len() as i64,
            ..Default::default()
        })
    }
}

#[async_trait]
impl JobStore for MockStorage {

    async fn create_job(&self, req: CreateJob) -> StorageResult<Job> {
        let now = Utc::now();
        let job = Job {
            id: new_id(),
            namespace_id: req.namespace_id,
            name: req.name,
            description: req.description,
            enabled: req.enabled,
            schedule_kind: req.schedule_kind,
            cron_expr: req.cron_expr,
            timezone: req.timezone,
            run_at: req.run_at,
            next_fire_at: req.next_fire_at,
            misfire_policy: req.misfire_policy,
            misfire_grace_ms: req.misfire_grace_ms,
            max_misfire_catchup: req.max_misfire_catchup,
            concurrency_policy: req.concurrency_policy,
            executor_type: req.executor_type,
            executor_config: req.executor_config,
            default_params: req.default_params,
            secret_refs: req.secret_refs,
            dispatch_mode: req.dispatch_mode,
            shard_total: req.shard_total,
            target_group: req.target_group,
            target_tags: req.target_tags,
            priority: req.priority,
            timeout_ms: req.timeout_ms,
            max_attempts: req.max_attempts,
            retry_backoff_ms: req.retry_backoff_ms,
            retry_backoff_factor: req.retry_backoff_factor,
            retry_max_backoff_ms: req.retry_max_backoff_ms,
            claim_owner: None,
            claim_until: None,
            last_fired_at: None,
            created_at: now,
            updated_at: now,
        };
        self.data.lock().unwrap().jobs.insert(job.id, job.clone());
        Ok(job)
    }

    async fn get_job(&self, job_id: Uuid) -> StorageResult<Option<Job>> {
        Ok(self.data.lock().unwrap().jobs.get(&job_id).cloned())
    }

    async fn list_jobs(&self, filter: JobFilter) -> StorageResult<Vec<Job>> {
        let d = self.data.lock().unwrap();
        let mut jobs: Vec<Job> = d
            .jobs
            .values()
            .filter(|j| filter.namespace_id.is_none_or(|ns| j.namespace_id == ns))
            .cloned()
            .collect();
        jobs.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(jobs)
    }

    async fn update_job(&self, job_id: Uuid, req: UpdateJob) -> StorageResult<Job> {
        let mut d = self.data.lock().unwrap();
        let job = d.jobs.get_mut(&job_id).ok_or(StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
        if let Some(v) = req.description {
            job.description = v;
        }
        if let Some(v) = req.enabled {
            job.enabled = v;
        }
        if let Some(v) = req.schedule_kind {
            job.schedule_kind = v;
        }
        if let Some(v) = req.cron_expr {
            job.cron_expr = v;
        }
        if let Some(v) = req.timezone {
            job.timezone = v;
        }
        if let Some(v) = req.run_at {
            job.run_at = v;
        }
        if let Some(v) = req.next_fire_at {
            job.next_fire_at = v;
        }
        if let Some(v) = req.concurrency_policy {
            job.concurrency_policy = v;
        }
        if let Some(v) = req.executor_type {
            job.executor_type = v;
        }
        if let Some(v) = req.executor_config {
            job.executor_config = v;
        }
        if let Some(v) = req.target_group {
            job.target_group = v;
        }
        if let Some(v) = req.target_tags {
            job.target_tags = v;
        }
        if let Some(v) = req.timeout_ms {
            job.timeout_ms = v;
        }
        if let Some(v) = req.max_attempts {
            job.max_attempts = v;
        }
        if let Some(v) = req.retry_backoff_ms {
            job.retry_backoff_ms = v;
        }
        job.updated_at = Utc::now();
        Ok(job.clone())
    }

    async fn delete_job(&self, job_id: Uuid) -> StorageResult<bool> {
        Ok(self.data.lock().unwrap().jobs.remove(&job_id).is_some())
    }

    async fn set_job_enabled(
        &self,
        job_id: Uuid,
        enabled: bool,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Job> {
        let mut d = self.data.lock().unwrap();
        let job = d.jobs.get_mut(&job_id).ok_or(StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
        job.enabled = enabled;
        job.next_fire_at = next_fire_at;
        job.updated_at = Utc::now();
        Ok(job.clone())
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
        job_id: Uuid,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        let mut d = self.data.lock().unwrap();
        let job = d.jobs.get(&job_id).cloned().ok_or(StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
        let now = Utc::now();
        let exec = Execution {
            id: new_id(),
            namespace_id: job.namespace_id,
            target_kind: TargetKind::Job,
            target_id: job.id,
            workflow_version: None,
            parent_execution_id: None,
            backfill_id: None,
            trigger_kind: TriggerKind::Manual,
            scheduled_time: None,
            status: ExecutionStatus::Pending,
            params_json: params_json.clone(),
            context_json: serde_json::json!({}),
            timeout_ms: Some(job.timeout_ms),
            traceparent,
            error_message: None,
            cancel_requested_at: None,
            started_at: None,
            finished_at: None,
            created_at: now,
            updated_at: now,
        };
        let task = TaskInstance {
            id: new_id(),
            execution_id: exec.id,
            namespace_id: job.namespace_id,
            node_key: "main".to_string(),
            parent_task_id: None,
            spawn_batch_id: None,
            task_role: TaskRole::Normal,
            shard_index: 0,
            shard_total: 1,
            pinned_worker_id: None,
            executor_type: job.executor_type,
            executor_config: job.executor_config,
            params_json,
            secret_refs: job.secret_refs,
            target_group: job.target_group,
            target_tags: job.target_tags,
            priority: job.priority,
            timeout_ms: job.timeout_ms,
            status: TaskInstanceStatus::Ready,
            attempt_count: 0,
            max_attempts: job.max_attempts,
            retry_backoff_ms: job.retry_backoff_ms,
            retry_backoff_factor: job.retry_backoff_factor,
            retry_max_backoff_ms: job.retry_max_backoff_ms,
            current_attempt_id: None,
            leased_worker_id: None,
            lease_expires_at: None,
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
        };
        d.executions.insert(exec.id, exec.clone());
        d.tasks.insert(task.id, task.clone());
        Ok((exec, vec![task]))
    }
}

#[async_trait]
impl ExecutionStore for MockStorage {
    async fn get_execution(&self, execution_id: Uuid) -> StorageResult<Option<Execution>> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .executions
            .get(&execution_id)
            .cloned())
    }

    async fn list_executions(&self, filter: ExecutionFilter) -> StorageResult<Vec<Execution>> {
        let d = self.data.lock().unwrap();
        let mut list: Vec<Execution> = d
            .executions
            .values()
            .filter(|e| filter.namespace_id.is_none_or(|ns| e.namespace_id == ns))
            .filter(|e| filter.target_id.is_none_or(|tid| e.target_id == tid))
            .filter(|e| filter.status.is_none_or(|s| e.status == s))
            .cloned()
            .collect();
        list.sort_by_key(|b| std::cmp::Reverse(b.created_at));
        if let Some(limit) = filter.limit {
            list.truncate(limit.max(0) as usize);
        }
        Ok(list)
    }

    async fn get_execution_detail(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Option<ExecutionDetail>> {
        let d = self.data.lock().unwrap();
        let Some(execution) = d.executions.get(&execution_id).cloned() else {
            return Ok(None);
        };
        let tasks = d
            .tasks
            .values()
            .filter(|t| t.execution_id == execution_id)
            .cloned()
            .collect();
        let attempts = d
            .attempts
            .values()
            .filter(|a| a.execution_id == execution_id)
            .cloned()
            .collect();
        Ok(Some(ExecutionDetail {
            execution,
            tasks,
            attempts,
        }))
    }

    async fn request_cancel_execution(
        &self,
        execution_id: Uuid,
    ) -> StorageResult<Vec<CancelAffectedTask>> {
        let mut d = self.data.lock().unwrap();
        let exec = d
            .executions
            .get_mut(&execution_id)
            .ok_or(StorageError::NotFound {
                entity: "execution",
                id: execution_id.to_string(),
            })?;
        exec.status = ExecutionStatus::Canceling;
        exec.cancel_requested_at = Some(Utc::now());
        Ok(vec![CancelAffectedTask {
            worker_id: Some(new_id()),
            attempt_id: new_id(),
            task_instance_id: new_id(),
        }])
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

    async fn mark_task_started(&self, _: Uuid, _: Uuid, _: DateTime<Utc>) -> StorageResult<bool> {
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

    async fn append_log_chunks(
        &self,
        attempt_id: Uuid,
        chunks: &[NewLogChunk],
    ) -> StorageResult<i64> {
        let mut d = self.data.lock().unwrap();
        let entry = d.logs.entry(attempt_id).or_default();
        let mut max_seq = 0;
        for c in chunks {
            max_seq = max_seq.max(c.seq);
            entry.push(TaskLogChunk {
                attempt_id,
                seq: c.seq,
                stream: c.stream,
                data: c.data.clone(),
                ts: c.ts,
            });
        }
        Ok(max_seq)
    }

    async fn list_log_chunks(
        &self,
        attempt_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StorageResult<Vec<TaskLogChunk>> {
        let d = self.data.lock().unwrap();
        let min_seq = after_seq.unwrap_or(0);
        let mut list: Vec<TaskLogChunk> = d
            .logs
            .get(&attempt_id)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|c| c.seq > min_seq)
            .collect();
        list.sort_by_key(|c| c.seq);
        list.truncate(limit.max(0) as usize);
        Ok(list)
    }
}

#[async_trait]
impl WorkerStore for MockStorage {
    async fn upsert_worker_register(
        &self,
        _: RegisterWorkerRequest,
    ) -> StorageResult<(Worker, Vec<Uuid>)> {
        unimplemented!()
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
        Ok(self.data.lock().unwrap().workers.clone())
    }

    async fn mark_stale_workers_offline(&self, _: i64) -> StorageResult<Vec<Uuid>> {
        Ok(vec![])
    }

    async fn upsert_scheduler_node(
        &self,
        _: UpsertSchedulerNodeRequest,
    ) -> StorageResult<SchedulerNode> {
        unimplemented!()
    }
}

impl WorkflowStore for MockStorage {}
impl AlertStore for MockStorage {}
impl BackfillStore for MockStorage {}

#[async_trait]
impl SecretStore for MockStorage {
    async fn upsert_secret(&self, req: UpsertSecret) -> StorageResult<SecretMetadata> {
        let mut d = self.data.lock().unwrap();
        let now = Utc::now();
        let key = (req.namespace_id, req.name.clone());
        let id = d
            .secrets
            .get(&key)
            .map(|r| r.metadata.id)
            .unwrap_or_else(new_id);
        let created_at = d
            .secrets
            .get(&key)
            .map(|r| r.metadata.created_at)
            .unwrap_or(now);
        let metadata = SecretMetadata {
            id,
            namespace_id: req.namespace_id,
            name: req.name,
            description: req.description,
            key_version: req.key_version,
            created_at,
            updated_at: now,
        };
        d.secrets.insert(
            key,
            SecretRecord {
                metadata: metadata.clone(),
                encrypted_dek: req.encrypted_dek,
                dek_nonce: req.dek_nonce,
                ciphertext: req.ciphertext,
                data_nonce: req.data_nonce,
            },
        );
        Ok(metadata)
    }

    async fn list_secrets(&self, namespace_id: Option<Uuid>) -> StorageResult<Vec<SecretMetadata>> {
        let d = self.data.lock().unwrap();
        Ok(d.secrets
            .values()
            .filter(|r| namespace_id.is_none_or(|ns| r.metadata.namespace_id == ns))
            .map(|r| r.metadata.clone())
            .collect())
    }

    async fn delete_secret(&self, namespace_id: Uuid, name: &str) -> StorageResult<bool> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .secrets
            .remove(&(namespace_id, name.to_string()))
            .is_some())
    }

    async fn get_secrets_by_names(
        &self,
        namespace_id: Uuid,
        names: &[String],
    ) -> StorageResult<Vec<SecretRecord>> {
        let d = self.data.lock().unwrap();
        Ok(names
            .iter()
            .filter_map(|n| d.secrets.get(&(namespace_id, n.clone())).cloned())
            .collect())
    }

    async fn create_api_key(&self, req: CreateApiKey) -> StorageResult<ApiKey> {
        let mut d = self.data.lock().unwrap();
        if d.api_keys.values().any(|(k, _)| k.name == req.name) {
            return Err(StorageError::Conflict("api key already exists".into()));
        }
        let key = ApiKey {
            id: new_id(),
            name: req.name,
            key_prefix: req.key_prefix,
            role: req.role,
            namespaces: schedar_core::normalize_namespace_scopes(&req.namespaces),
            enabled: true,
            created_by: req.created_by,
            last_used_at: None,
            expires_at: req.expires_at,
            created_at: Utc::now(),
        };
        d.api_keys.insert(key.id, (key.clone(), req.key_hash));
        Ok(key)
    }

    async fn list_api_keys(&self) -> StorageResult<Vec<ApiKey>> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .api_keys
            .values()
            .map(|(k, _)| k.clone())
            .collect())
    }

    async fn revoke_api_key(&self, id: Uuid) -> StorageResult<bool> {
        let mut d = self.data.lock().unwrap();
        if let Some((key, _)) = d.api_keys.get_mut(&id) {
            if key.enabled {
                key.enabled = false;
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn authenticate_api_key(&self, key_hash: &str) -> StorageResult<Option<ApiKey>> {
        let mut d = self.data.lock().unwrap();
        let now = Utc::now();
        for (key, hash) in d.api_keys.values_mut() {
            if hash == key_hash && key.enabled && key.expires_at.is_none_or(|exp| exp > now) {
                key.last_used_at = Some(now);
                return Ok(Some(key.clone()));
            }
        }
        Ok(None)
    }

    async fn append_audit_log(&self, req: NewAuditLog) -> StorageResult<AuditLog> {
        let log = AuditLog {
            id: new_id(),
            namespace_id: req.namespace_id,
            actor: req.actor,
            role: req.role,
            action: req.action,
            resource_type: req.resource_type,
            resource_id: req.resource_id,
            detail_json: req.detail_json,
            created_at: Utc::now(),
        };
        self.data.lock().unwrap().audit_logs.push(log.clone());
        Ok(log)
    }

    async fn list_audit_logs(&self, filter: AuditLogFilter) -> StorageResult<Vec<AuditLog>> {
        let d = self.data.lock().unwrap();
        let mut out: Vec<AuditLog> = d
            .audit_logs
            .iter()
            .filter(|l| {
                filter
                    .namespace_id
                    .is_none_or(|ns| l.namespace_id == Some(ns))
            })
            .filter(|l| filter.action.as_ref().is_none_or(|a| &l.action == a))
            .filter(|l| {
                filter
                    .resource_type
                    .as_ref()
                    .is_none_or(|rt| &l.resource_type == rt)
            })
            .cloned()
            .collect();
        out.reverse();
        Ok(out)
    }
}

#[derive(Clone, Default)]
pub struct TestBridge {
    pub ready_notifies: Arc<Mutex<usize>>,
    pub cancels: Arc<Mutex<Vec<CancelAffectedTask>>>,
    log_txs: Arc<Mutex<HashMap<Uuid, broadcast::Sender<TaskLogChunk>>>>,
    done_txs: Arc<Mutex<HashMap<Uuid, broadcast::Sender<TaskAttemptStatus>>>>,
}

impl TestBridge {
    pub fn log_sender(&self, id: Uuid) -> broadcast::Sender<TaskLogChunk> {
        self.log_txs
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| broadcast::channel(64).0)
            .clone()
    }

    pub fn done_sender(&self, id: Uuid) -> broadcast::Sender<TaskAttemptStatus> {
        self.done_txs
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| broadcast::channel(8).0)
            .clone()
    }
}

#[async_trait]
impl SchedulerBridge for TestBridge {
    fn notify_task_ready(&self) {
        *self.ready_notifies.lock().unwrap() += 1;
    }

    async fn dispatch_cancel(&self, affected: &[CancelAffectedTask]) {
        self.cancels.lock().unwrap().extend_from_slice(affected);
    }

    async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        self.log_sender(attempt_id).subscribe()
    }

    async fn subscribe_attempt_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        self.done_sender(attempt_id).subscribe()
    }

    fn is_ready(&self) -> bool {
        true
    }
}
