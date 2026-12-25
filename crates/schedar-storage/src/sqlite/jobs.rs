//! SQLite job CRUD persistence operations.

use chrono::{DateTime, Utc};
use schedar_core::Job;
use uuid::Uuid;

use super::rows::row_to_job;
use super::{map_sqlite_conflict, SqliteStore};
use crate::common::{apply_update_job, validate_create_job};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CreateJob, JobFilter, UpdateJob};

pub(super) async fn create_job(store: &SqliteStore, req: CreateJob) -> StorageResult<Job> {
    validate_create_job(&req)?;
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    let executor_config_str = serde_json::to_string(&req.executor_config)?;
    let default_params_str = serde_json::to_string(&req.default_params)?;
    let secret_refs_str = serde_json::to_string(&req.secret_refs)?;
    let target_tags_str = serde_json::to_string(&req.target_tags)?;

    sqlx::query(
        r#"
        INSERT INTO jobs (
            id, namespace_id, name, description, enabled,
            schedule_kind, cron_expr, timezone, run_at, next_fire_at,
            misfire_policy, misfire_grace_ms, max_misfire_catchup, concurrency_policy,
            executor_type, executor_config, default_params, secret_refs,
            dispatch_mode, shard_total, target_group, target_tags, priority,
            timeout_ms, max_attempts, retry_backoff_ms, retry_backoff_factor,
            retry_max_backoff_ms, created_at, updated_at
        )
        VALUES (
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?
        )
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(&req.name)
    .bind(&req.description)
    .bind(if req.enabled { 1_i64 } else { 0_i64 })
    .bind(req.schedule_kind.as_str())
    .bind(&req.cron_expr)
    .bind(&req.timezone)
    .bind(req.run_at.map(|t| t.timestamp_millis()))
    .bind(req.next_fire_at.map(|t| t.timestamp_millis()))
    .bind(req.misfire_policy.as_str())
    .bind(req.misfire_grace_ms)
    .bind(req.max_misfire_catchup)
    .bind(req.concurrency_policy.as_str())
    .bind(req.executor_type.as_str())
    .bind(&executor_config_str)
    .bind(&default_params_str)
    .bind(&secret_refs_str)
    .bind(req.dispatch_mode.as_str())
    .bind(req.shard_total)
    .bind(&req.target_group)
    .bind(&target_tags_str)
    .bind(req.priority)
    .bind(req.timeout_ms)
    .bind(req.max_attempts)
    .bind(req.retry_backoff_ms)
    .bind(req.retry_backoff_factor)
    .bind(req.retry_max_backoff_ms)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "job already exists in namespace"))?;

    let row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_job(&row)
}

pub(super) async fn get_job(store: &SqliteStore, job_id: Uuid) -> StorageResult<Option<Job>> {
    let row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_job).transpose()
}

pub(super) async fn list_jobs(store: &SqliteStore, filter: JobFilter) -> StorageResult<Vec<Job>> {
    let limit = filter.limit.unwrap_or(100).max(0);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|id| id.to_string());
    let enabled = filter.enabled.map(|b| if b { 1_i64 } else { 0_i64 });
    let pattern = filter.name_contains.map(|s| format!("%{s}%"));

    let rows = sqlx::query(
        r#"
        SELECT * FROM jobs
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR enabled = ?)
          AND (? IS NULL OR name LIKE ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(enabled)
    .bind(enabled)
    .bind(&pattern)
    .bind(&pattern)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_job).collect()
}

pub(super) async fn update_job(
    store: &SqliteStore,
    job_id: Uuid,
    req: UpdateJob,
) -> StorageResult<Job> {
    let mut tx = store.begin_immediate().await?;
    let existing_row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
    let mut job = row_to_job(&existing_row)?;
    apply_update_job(&mut job, req)?;

    let now_ms = Utc::now().timestamp_millis();
    let executor_config_str = serde_json::to_string(&job.executor_config)?;
    let default_params_str = serde_json::to_string(&job.default_params)?;
    let secret_refs_str = serde_json::to_string(&job.secret_refs)?;
    let target_tags_str = serde_json::to_string(&job.target_tags)?;

    sqlx::query(
        r#"
        UPDATE jobs SET
            description = ?, enabled = ?,
            schedule_kind = ?, cron_expr = ?, timezone = ?, run_at = ?, next_fire_at = ?,
            misfire_policy = ?, misfire_grace_ms = ?, max_misfire_catchup = ?, concurrency_policy = ?,
            executor_type = ?, executor_config = ?, default_params = ?, secret_refs = ?,
            dispatch_mode = ?, shard_total = ?, target_group = ?, target_tags = ?, priority = ?,
            timeout_ms = ?, max_attempts = ?, retry_backoff_ms = ?, retry_backoff_factor = ?,
            retry_max_backoff_ms = ?, claim_owner = NULL, claim_until = NULL, updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(&job.description)
    .bind(if job.enabled { 1_i64 } else { 0_i64 })
    .bind(job.schedule_kind.as_str())
    .bind(&job.cron_expr)
    .bind(&job.timezone)
    .bind(job.run_at.map(|t| t.timestamp_millis()))
    .bind(job.next_fire_at.map(|t| t.timestamp_millis()))
    .bind(job.misfire_policy.as_str())
    .bind(job.misfire_grace_ms)
    .bind(job.max_misfire_catchup)
    .bind(job.concurrency_policy.as_str())
    .bind(job.executor_type.as_str())
    .bind(&executor_config_str)
    .bind(&default_params_str)
    .bind(&secret_refs_str)
    .bind(job.dispatch_mode.as_str())
    .bind(job.shard_total)
    .bind(&job.target_group)
    .bind(&target_tags_str)
    .bind(job.priority)
    .bind(job.timeout_ms)
    .bind(job.max_attempts)
    .bind(job.retry_backoff_ms)
    .bind(job.retry_backoff_factor)
    .bind(job.retry_max_backoff_ms)
    .bind(now_ms)
    .bind(job_id.to_string())
    .execute(&mut *tx)
    .await?;

    let updated_row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    row_to_job(&updated_row)
}

pub(super) async fn delete_job(store: &SqliteStore, job_id: Uuid) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn set_job_enabled(
    store: &SqliteStore,
    job_id: Uuid,
    enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
) -> StorageResult<Job> {
    let mut tx = store.begin_immediate().await?;
    let now_ms = Utc::now().timestamp_millis();
    let res = sqlx::query(
        r#"
        UPDATE jobs
        SET enabled = ?, next_fire_at = ?, claim_owner = NULL, claim_until = NULL, updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(if enabled { 1_i64 } else { 0_i64 })
    .bind(next_fire_at.map(|t| t.timestamp_millis()))
    .bind(now_ms)
    .bind(job_id.to_string())
    .execute(&mut *tx)
    .await?;

    if res.rows_affected() == 0 {
        return Err(StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        });
    }

    let row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    row_to_job(&row)
}
