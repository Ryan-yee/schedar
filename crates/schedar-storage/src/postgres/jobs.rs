//! PostgreSQL job CRUD persistence operations.

use chrono::{DateTime, Utc};
use schedar_core::Job;
use uuid::Uuid;

use super::rows::row_to_job;
use super::{map_pg_conflict, PostgresStore};
use crate::common::{apply_update_job, validate_create_job};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CreateJob, JobFilter, UpdateJob};

pub(super) async fn create_job(store: &PostgresStore, req: CreateJob) -> StorageResult<Job> {
    validate_create_job(&req)?;
    let id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO jobs (
            id, namespace_id, name, description, enabled,
            schedule_kind, cron_expr, timezone, run_at, next_fire_at,
            misfire_policy, misfire_grace_ms, max_misfire_catchup, concurrency_policy,
            executor_type, executor_config, default_params, secret_refs,
            dispatch_mode, shard_total, target_group, target_tags, priority,
            timeout_ms, max_attempts, retry_backoff_ms, retry_backoff_factor,
            retry_max_backoff_ms
        )
        VALUES (
            $1, $2, $3, $4, $5,
            $6, $7, $8, $9, $10,
            $11, $12, $13, $14,
            $15, $16, $17, $18,
            $19, $20, $21, $22, $23,
            $24, $25, $26, $27, $28
        )
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(&req.name)
    .bind(&req.description)
    .bind(req.enabled)
    .bind(req.schedule_kind.as_str())
    .bind(&req.cron_expr)
    .bind(&req.timezone)
    .bind(req.run_at)
    .bind(req.next_fire_at)
    .bind(req.misfire_policy.as_str())
    .bind(req.misfire_grace_ms)
    .bind(req.max_misfire_catchup)
    .bind(req.concurrency_policy.as_str())
    .bind(req.executor_type.as_str())
    .bind(&req.executor_config)
    .bind(&req.default_params)
    .bind(&req.secret_refs)
    .bind(req.dispatch_mode.as_str())
    .bind(req.shard_total)
    .bind(&req.target_group)
    .bind(&req.target_tags)
    .bind(req.priority)
    .bind(req.timeout_ms)
    .bind(req.max_attempts)
    .bind(req.retry_backoff_ms)
    .bind(req.retry_backoff_factor)
    .bind(req.retry_max_backoff_ms)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "job already exists in namespace"))?;
    row_to_job(&row)
}

pub(super) async fn get_job(store: &PostgresStore, job_id: Uuid) -> StorageResult<Option<Job>> {
    let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
        .bind(job_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_job).transpose()
}

pub(super) async fn list_jobs(store: &PostgresStore, filter: JobFilter) -> StorageResult<Vec<Job>> {
    let limit = filter.limit.unwrap_or(100).max(0);
    let offset = filter.offset.unwrap_or(0).max(0);
    let pattern = filter.name_contains.map(|s| format!("%{s}%"));

    let rows = sqlx::query(
        r#"
        SELECT * FROM jobs
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::boolean IS NULL OR enabled = $2)
          AND ($3::text IS NULL OR name ILIKE $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(filter.enabled)
    .bind(&pattern)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_job).collect()
}

pub(super) async fn update_job(
    store: &PostgresStore,
    job_id: Uuid,
    req: UpdateJob,
) -> StorageResult<Job> {
    let mut tx = store.pool().begin().await?;
    let existing_row = sqlx::query("SELECT * FROM jobs WHERE id = $1 FOR UPDATE")
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
    let mut job = row_to_job(&existing_row)?;
    apply_update_job(&mut job, req)?;

    let updated_row = sqlx::query(
        r#"
        UPDATE jobs SET
            description = $1, enabled = $2,
            schedule_kind = $3, cron_expr = $4, timezone = $5, run_at = $6, next_fire_at = $7,
            misfire_policy = $8, misfire_grace_ms = $9, max_misfire_catchup = $10, concurrency_policy = $11,
            executor_type = $12, executor_config = $13, default_params = $14, secret_refs = $15,
            dispatch_mode = $16, shard_total = $17, target_group = $18, target_tags = $19, priority = $20,
            timeout_ms = $21, max_attempts = $22, retry_backoff_ms = $23, retry_backoff_factor = $24,
            retry_max_backoff_ms = $25, claim_owner = NULL, claim_until = NULL, updated_at = NOW()
        WHERE id = $26
        RETURNING *
        "#,
    )
    .bind(&job.description)
    .bind(job.enabled)
    .bind(job.schedule_kind.as_str())
    .bind(&job.cron_expr)
    .bind(&job.timezone)
    .bind(job.run_at)
    .bind(job.next_fire_at)
    .bind(job.misfire_policy.as_str())
    .bind(job.misfire_grace_ms)
    .bind(job.max_misfire_catchup)
    .bind(job.concurrency_policy.as_str())
    .bind(job.executor_type.as_str())
    .bind(&job.executor_config)
    .bind(&job.default_params)
    .bind(&job.secret_refs)
    .bind(job.dispatch_mode.as_str())
    .bind(job.shard_total)
    .bind(&job.target_group)
    .bind(&job.target_tags)
    .bind(job.priority)
    .bind(job.timeout_ms)
    .bind(job.max_attempts)
    .bind(job.retry_backoff_ms)
    .bind(job.retry_backoff_factor)
    .bind(job.retry_max_backoff_ms)
    .bind(job_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    row_to_job(&updated_row)
}

pub(super) async fn delete_job(store: &PostgresStore, job_id: Uuid) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM jobs WHERE id = $1")
        .bind(job_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn set_job_enabled(
    store: &PostgresStore,
    job_id: Uuid,
    enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
) -> StorageResult<Job> {
    let row = sqlx::query(
        r#"
        UPDATE jobs
        SET enabled = $1, next_fire_at = $2, claim_owner = NULL, claim_until = NULL, updated_at = NOW()
        WHERE id = $3
        RETURNING *
        "#,
    )
    .bind(enabled)
    .bind(next_fire_at)
    .bind(job_id)
    .fetch_optional(store.pool())
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "job",
        id: job_id.to_string(),
    })?;
    row_to_job(&row)
}
