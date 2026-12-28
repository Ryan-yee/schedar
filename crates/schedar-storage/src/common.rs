//! Shared pure helpers for SQLite and PostgreSQL storage implementations.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use schedar_core::{
    compute_retry_ready_at, validate_dag, ExecutionStatus, ExecutorType, Job, TaskAttemptStatus,
    TaskInstance, TaskInstanceStatus, Workflow,
};
use sqlx::migrate::{Migration, MigrationSource, MigrationType, Migrator};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};
use crate::traits::{CreateJob, CreateWorkflow, UpdateJob, UpdateWorkflow};

#[derive(Debug, Clone, Copy)]
pub(crate) struct EmbeddedMigrations {
    pub migrations: &'static [(i64, &'static str, &'static str)],
}

impl MigrationSource<'static> for EmbeddedMigrations {
    fn resolve(
        self,
    ) -> Pin<
        Box<dyn Future<Output = Result<Vec<Migration>, sqlx::error::BoxDynError>> + Send + 'static>,
    > {
        let items = self
            .migrations
            .iter()
            .map(|(version, description, sql)| {
                Migration::new(
                    *version,
                    Cow::Borrowed(*description),
                    MigrationType::Simple,
                    Cow::Borrowed(*sql),
                    false,
                )
            })
            .collect();
        Box::pin(async move { Ok(items) })
    }
}

pub(crate) async fn embedded_migrator(
    migrations: &'static [(i64, &'static str, &'static str)],
) -> StorageResult<Migrator> {
    Ok(Migrator::new(EmbeddedMigrations { migrations }).await?)
}

pub(crate) fn parse_enum<T: FromStr>(field: &str, value: &str) -> StorageResult<T>
where
    T::Err: std::fmt::Display,
{
    value.parse::<T>().map_err(|e| {
        StorageError::Internal(format!("invalid enum value for `{field}` (`{value}`): {e}"))
    })
}

pub(crate) fn parse_uuid(field: &str, value: &str) -> StorageResult<Uuid> {
    Uuid::parse_str(value)
        .map_err(|e| StorageError::Internal(format!("invalid uuid for `{field}` (`{value}`): {e}")))
}

pub(crate) fn parse_opt_uuid(field: &str, value: Option<String>) -> StorageResult<Option<Uuid>> {
    match value {
        Some(s) if !s.is_empty() => Ok(Some(parse_uuid(field, &s)?)),
        _ => Ok(None),
    }
}

pub(crate) fn ms_to_dt(field: &str, ms: i64) -> StorageResult<DateTime<Utc>> {
    DateTime::from_timestamp_millis(ms)
        .ok_or_else(|| StorageError::Internal(format!("invalid epoch ms for `{field}`: {ms}")))
}

pub(crate) fn opt_ms_to_dt(field: &str, ms: Option<i64>) -> StorageResult<Option<DateTime<Utc>>> {
    ms.map(|v| ms_to_dt(field, v)).transpose()
}

pub(crate) fn parse_json(field: &str, s: &str) -> StorageResult<serde_json::Value> {
    serde_json::from_str(s)
        .map_err(|e| StorageError::Internal(format!("invalid json for `{field}`: {e}")))
}

pub(crate) fn parse_opt_json(
    field: &str,
    s: Option<String>,
) -> StorageResult<Option<serde_json::Value>> {
    s.map(|v| parse_json(field, &v)).transpose()
}

pub(crate) fn parse_string_vec(field: &str, s: &str) -> StorageResult<Vec<String>> {
    serde_json::from_str(s)
        .map_err(|e| StorageError::Internal(format!("invalid string array for `{field}`: {e}")))
}

pub(crate) fn parse_executor_vec(field: &str, s: &str) -> StorageResult<Vec<ExecutorType>> {
    let raw = parse_string_vec(field, s)?;
    raw.into_iter().map(|v| parse_enum(field, &v)).collect()
}

pub(crate) fn validate_create_job(req: &CreateJob) -> StorageResult<()> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "job name cannot be empty".to_string(),
        ));
    }
    if req.timeout_ms <= 0 {
        return Err(StorageError::InvalidArgument(
            "timeout_ms must be > 0".to_string(),
        ));
    }
    if req.max_attempts < 1 {
        return Err(StorageError::InvalidArgument(
            "max_attempts must be >= 1".to_string(),
        ));
    }
    if req.shard_total < 1 {
        return Err(StorageError::InvalidArgument(
            "shard_total must be >= 1".to_string(),
        ));
    }
    if req.misfire_grace_ms < 0 {
        return Err(StorageError::InvalidArgument(
            "misfire_grace_ms must be >= 0".to_string(),
        ));
    }
    if req.max_misfire_catchup < 1 {
        return Err(StorageError::InvalidArgument(
            "max_misfire_catchup must be >= 1".to_string(),
        ));
    }
    if req.retry_backoff_ms < 0 {
        return Err(StorageError::InvalidArgument(
            "retry_backoff_ms must be >= 0".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_terminal_attempt_status(status: TaskAttemptStatus) -> StorageResult<()> {
    match status {
        TaskAttemptStatus::Succeeded
        | TaskAttemptStatus::Failed
        | TaskAttemptStatus::Canceled
        | TaskAttemptStatus::TimedOut => Ok(()),
        other => Err(StorageError::InvalidArgument(format!(
            "attempt completion status must be terminal (succeeded/failed/canceled/timed_out), got `{other}`"
        ))),
    }
}

pub(crate) fn next_task_status_on_complete(
    task: &TaskInstance,
    attempt_status: TaskAttemptStatus,
    finished_at: DateTime<Utc>,
    retry_ready_at_override: Option<DateTime<Utc>>,
) -> (TaskInstanceStatus, DateTime<Utc>, Option<DateTime<Utc>>) {
    let new_status = match attempt_status {
        TaskAttemptStatus::Succeeded => TaskInstanceStatus::Succeeded,
        TaskAttemptStatus::Canceled => TaskInstanceStatus::Canceled,
        TaskAttemptStatus::TimedOut => TaskInstanceStatus::TimedOut,
        _ if task.cancel_requested_at.is_some() => TaskInstanceStatus::Canceled,
        TaskAttemptStatus::Failed if task.attempt_count < task.max_attempts => {
            TaskInstanceStatus::RetryWait
        }
        _ => TaskInstanceStatus::Failed,
    };

    if new_status == TaskInstanceStatus::RetryWait {
        let ready_at = retry_ready_at_override.unwrap_or_else(|| {
            compute_retry_ready_at(
                finished_at,
                task.attempt_count,
                task.retry_backoff_ms,
                task.retry_backoff_factor,
                task.retry_max_backoff_ms,
            )
        });
        (new_status, ready_at, None)
    } else {
        (new_status, task.ready_at, Some(finished_at))
    }
}

/// Computes the aggregate `ExecutionStatus` from all task instance statuses of an execution.
pub(crate) fn compute_execution_status(
    current: ExecutionStatus,
    cancel_requested: bool,
    task_statuses: &[TaskInstanceStatus],
) -> ExecutionStatus {
    if current.is_terminal() {
        return current;
    }

    let has_active = task_statuses.iter().any(|s| !s.is_terminal());
    if has_active {
        return if cancel_requested {
            ExecutionStatus::Canceling
        } else {
            current
        };
    }

    if task_statuses.is_empty() {
        return if cancel_requested {
            ExecutionStatus::Canceled
        } else {
            ExecutionStatus::Succeeded
        };
    }

    if cancel_requested || task_statuses.contains(&TaskInstanceStatus::Canceled) {
        ExecutionStatus::Canceled
    } else if task_statuses.contains(&TaskInstanceStatus::TimedOut) {
        ExecutionStatus::TimedOut
    } else if task_statuses.contains(&TaskInstanceStatus::Failed) {
        ExecutionStatus::Failed
    } else {
        ExecutionStatus::Succeeded
    }
}

pub(crate) fn apply_update_job(job: &mut Job, req: UpdateJob) -> StorageResult<()> {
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
    if let Some(v) = req.misfire_policy {
        job.misfire_policy = v;
    }
    if let Some(v) = req.misfire_grace_ms {
        job.misfire_grace_ms = v;
    }
    if let Some(v) = req.max_misfire_catchup {
        job.max_misfire_catchup = v;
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
    if let Some(v) = req.default_params {
        job.default_params = v;
    }
    if let Some(v) = req.secret_refs {
        job.secret_refs = v;
    }
    if let Some(v) = req.dispatch_mode {
        job.dispatch_mode = v;
    }
    if let Some(v) = req.shard_total {
        job.shard_total = v;
    }
    if let Some(v) = req.target_group {
        job.target_group = v;
    }
    if let Some(v) = req.target_tags {
        job.target_tags = v;
    }
    if let Some(v) = req.priority {
        job.priority = v;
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
    if let Some(v) = req.retry_backoff_factor {
        job.retry_backoff_factor = v;
    }
    if let Some(v) = req.retry_max_backoff_ms {
        job.retry_max_backoff_ms = v;
    }

    if job.timeout_ms <= 0
        || job.max_attempts < 1
        || job.shard_total < 1
        || job.misfire_grace_ms < 0
        || job.max_misfire_catchup < 1
        || job.retry_backoff_ms < 0
    {
        return Err(StorageError::InvalidArgument(
            "invalid numeric constraint on job update".to_string(),
        ));
    }

    Ok(())
}

pub(crate) fn tags_match(required: &[String], worker_tags: &[String]) -> bool {
    required.iter().all(|req| worker_tags.contains(req))
}

/// Merges override JSON keys onto a base JSON object (falling back to `override_val` if either
/// side is not an object).
pub(crate) fn merge_json_params(
    base: &serde_json::Value,
    override_val: &serde_json::Value,
) -> serde_json::Value {
    match (base, override_val) {
        (serde_json::Value::Object(b), serde_json::Value::Object(o)) => {
            let mut merged = b.clone();
            for (k, v) in o {
                merged.insert(k.clone(), v.clone());
            }
            serde_json::Value::Object(merged)
        }
        (_, serde_json::Value::Null) => base.clone(),
        (_, other) => other.clone(),
    }
}

pub(crate) fn validate_create_workflow(req: &CreateWorkflow) -> StorageResult<()> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "workflow name cannot be empty".to_string(),
        ));
    }
    if req.misfire_grace_ms < 0 {
        return Err(StorageError::InvalidArgument(
            "misfire_grace_ms must be >= 0".to_string(),
        ));
    }
    if req.max_misfire_catchup < 1 {
        return Err(StorageError::InvalidArgument(
            "max_misfire_catchup must be >= 1".to_string(),
        ));
    }
    validate_dag(&req.dag).map_err(|e| StorageError::InvalidArgument(e.to_string()))?;
    Ok(())
}

pub(crate) fn apply_update_workflow(wf: &mut Workflow, req: &UpdateWorkflow) -> StorageResult<()> {
    if let Some(ref v) = req.description {
        wf.description = v.clone();
    }
    if let Some(v) = req.enabled {
        wf.enabled = v;
    }
    if let Some(v) = req.schedule_kind {
        wf.schedule_kind = v;
    }
    if let Some(ref v) = req.cron_expr {
        wf.cron_expr = v.clone();
    }
    if let Some(ref v) = req.timezone {
        wf.timezone = v.clone();
    }
    if let Some(v) = req.run_at {
        wf.run_at = v;
    }
    if let Some(v) = req.next_fire_at {
        wf.next_fire_at = v;
    }
    if let Some(v) = req.misfire_policy {
        wf.misfire_policy = v;
    }
    if let Some(v) = req.misfire_grace_ms {
        wf.misfire_grace_ms = v;
    }
    if let Some(v) = req.max_misfire_catchup {
        wf.max_misfire_catchup = v;
    }
    if let Some(v) = req.concurrency_policy {
        wf.concurrency_policy = v;
    }
    if wf.misfire_grace_ms < 0 || wf.max_misfire_catchup < 1 {
        return Err(StorageError::InvalidArgument(
            "invalid numeric constraint on workflow update".to_string(),
        ));
    }
    if let Some(ref dag) = req.dag {
        validate_dag(dag).map_err(|e| StorageError::InvalidArgument(e.to_string()))?;
    }
    Ok(())
}

/// Checks whether a worker's advertised `capabilities` satisfy a task's executor requirements.
/// For `ExecutorType::Sdk`, requires `handler:<name>` (or wildcard `handler:*`) when
/// `executor_config.handler` is a non-empty string.
pub(crate) fn sdk_capability_matches(
    executor_type: ExecutorType,
    executor_config: &serde_json::Value,
    capabilities: &[String],
) -> bool {
    if executor_type != ExecutorType::Sdk {
        return true;
    }
    let Some(handler) = executor_config
        .get("handler")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return true;
    };
    let required = format!("handler:{handler}");
    capabilities
        .iter()
        .any(|c| c == &required || c == "handler:*")
}
