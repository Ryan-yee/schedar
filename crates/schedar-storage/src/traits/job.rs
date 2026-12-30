//! Job CRUD and scheduled trigger sub-trait.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    ConcurrencyPolicy, DispatchMode, Execution, ExecutorType, Job, MisfirePolicy, ScheduleKind,
    TaskInstance, TriggerKind,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::execution::CancelAffectedTask;
use crate::error::StorageResult;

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

#[async_trait]
pub trait JobStore: Send + Sync + 'static {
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
}
