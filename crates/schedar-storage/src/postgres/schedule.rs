//! PostgreSQL job schedule claiming and execution firing operations.

use chrono::{DateTime, Utc};
use schedar_core::{
    Execution, ExecutionStatus, Job, TargetKind, TaskInstance, TaskInstanceStatus, TaskRole,
    TriggerKind,
};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::rows::{row_to_execution, row_to_job, row_to_task_instance};
use super::PostgresStore;
use crate::common::parse_enum;
use crate::error::{StorageError, StorageResult};
use crate::traits::{ClaimedJob, FireScheduleRequest, FireScheduleResult};

async fn insert_job_execution_and_task(
    tx: &mut Transaction<'_, Postgres>,
    job: &Job,
    trigger_kind: TriggerKind,
    scheduled_time: Option<DateTime<Utc>>,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<Option<(Execution, TaskInstance)>> {
    let exec_id = Uuid::now_v7();
    let Some(exec_row) = sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            trigger_kind, scheduled_time, status, params_json, context_json, timeout_ms, traceparent
        )
        VALUES ($1, $2, $3, $4, NULL, NULL, $5, $6, $7, $8, '{}'::jsonb, $9, $10)
        ON CONFLICT (target_kind, target_id, scheduled_time)
            WHERE trigger_kind = 'schedule'
        DO NOTHING
        RETURNING *
        "#,
    )
    .bind(exec_id)
    .bind(job.namespace_id)
    .bind(TargetKind::Job.as_str())
    .bind(job.id)
    .bind(trigger_kind.as_str())
    .bind(scheduled_time)
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&params_json)
    .bind(job.timeout_ms)
    .bind(&traceparent)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };

    let task_id = Uuid::now_v7();
    let task_row = sqlx::query(
        r#"
        INSERT INTO task_instances (
            id, execution_id, namespace_id, node_key, parent_task_id, spawn_batch_id,
            task_role, shard_index, shard_total, pinned_worker_id,
            executor_type, executor_config, params_json, secret_refs,
            target_group, target_tags, priority, timeout_ms,
            status, attempt_count, max_attempts, retry_backoff_ms, retry_backoff_factor,
            retry_max_backoff_ms
        )
        VALUES (
            $1, $2, $3, 'main', NULL, NULL,
            $4, 0, 1, NULL,
            $5, $6, $7, $8,
            $9, $10, $11, $12,
            $13, 0, $14, $15, $16, $17
        )
        RETURNING *
        "#,
    )
    .bind(task_id)
    .bind(exec_id)
    .bind(job.namespace_id)
    .bind(TaskRole::Normal.as_str())
    .bind(job.executor_type.as_str())
    .bind(&job.executor_config)
    .bind(&params_json)
    .bind(&job.secret_refs)
    .bind(&job.target_group)
    .bind(&job.target_tags)
    .bind(job.priority)
    .bind(job.timeout_ms)
    .bind(TaskInstanceStatus::Ready.as_str())
    .bind(job.max_attempts)
    .bind(job.retry_backoff_ms)
    .bind(job.retry_backoff_factor)
    .bind(job.retry_max_backoff_ms)
    .fetch_one(&mut **tx)
    .await?;

    Ok(Some((
        row_to_execution(&exec_row)?,
        row_to_task_instance(&task_row)?,
    )))
}

pub(super) async fn claim_due_jobs(
    store: &PostgresStore,
    scheduler_id: &str,
    prefetch_window_secs: i64,
    claim_ttl_secs: i64,
    limit: i64,
) -> StorageResult<Vec<ClaimedJob>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    // RFC-0002 section 5.1 Trigger Prefetch Claim with FOR UPDATE SKIP LOCKED
    let rows = sqlx::query(
        r#"
        WITH candidates AS (
            SELECT id
            FROM jobs
            WHERE enabled = TRUE
              AND schedule_kind IN ('cron', 'once')
              AND next_fire_at IS NOT NULL
              AND next_fire_at <= NOW() + make_interval(secs => $1)
              AND (claim_until IS NULL OR claim_until < NOW())
            ORDER BY next_fire_at ASC
            LIMIT $2
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET claim_owner = $3,
            claim_until = NOW() + make_interval(secs => $4),
            updated_at  = NOW()
        FROM candidates c
        WHERE j.id = c.id
        RETURNING j.id, j.namespace_id, j.schedule_kind, j.cron_expr, j.timezone,
                  j.next_fire_at, j.misfire_policy, j.misfire_grace_ms,
                  j.max_misfire_catchup, j.concurrency_policy
        "#,
    )
    .bind(prefetch_window_secs as f64)
    .bind(limit)
    .bind(scheduler_id)
    .bind(claim_ttl_secs as f64)
    .fetch_all(store.pool())
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(ClaimedJob {
            id: row.try_get("id")?,
            namespace_id: row.try_get("namespace_id")?,
            schedule_kind: parse_enum("jobs.schedule_kind", row.try_get("schedule_kind")?)?,
            cron_expr: row.try_get("cron_expr")?,
            timezone: row.try_get("timezone")?,
            next_fire_at: row.try_get("next_fire_at")?,
            misfire_policy: parse_enum("jobs.misfire_policy", row.try_get("misfire_policy")?)?,
            misfire_grace_ms: row.try_get("misfire_grace_ms")?,
            max_misfire_catchup: row.try_get("max_misfire_catchup")?,
            concurrency_policy: parse_enum(
                "jobs.concurrency_policy",
                row.try_get("concurrency_policy")?,
            )?,
        });
    }
    Ok(out)
}

pub(super) async fn fire_job_schedule(
    store: &PostgresStore,
    req: FireScheduleRequest,
) -> StorageResult<FireScheduleResult> {
    let mut tx = store.pool().begin().await?;
    let Some(job_row) = sqlx::query("SELECT * FROM jobs WHERE id = $1 FOR UPDATE")
        .bind(req.job_id)
        .fetch_optional(&mut *tx)
        .await?
    else {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    };
    let job = row_to_job(&job_row)?;

    if !job.enabled {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    }
    let Some(current_next) = job.next_fire_at else {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    };
    if current_next.timestamp_millis() != req.expected_next_fire_at.timestamp_millis() {
        tx.commit().await?;
        return Ok(FireScheduleResult::StaleNextFireAt);
    }

    let (next_enabled, next_fire_at) = if req.disable_job {
        (false, None)
    } else {
        (job.enabled, req.new_next_fire_at)
    };

    if job.concurrency_policy == schedar_core::ConcurrencyPolicy::Forbid {
        let has_active: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM executions
                WHERE target_kind = 'job'
                  AND target_id = $1
                  AND status IN ('pending', 'running', 'canceling')
            )
            "#,
        )
        .bind(job.id)
        .fetch_one(&mut *tx)
        .await?;

        if has_active {
            sqlx::query(
                r#"
                UPDATE jobs
                SET enabled = $1, next_fire_at = $2, last_fired_at = NOW(),
                    claim_owner = NULL, claim_until = NULL, updated_at = NOW()
                WHERE id = $3
                "#,
            )
            .bind(next_enabled)
            .bind(next_fire_at)
            .bind(job.id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(FireScheduleResult::SkippedConcurrency { next_fire_at });
        }
    }

    let maybe_created = insert_job_execution_and_task(
        &mut tx,
        &job,
        TriggerKind::Schedule,
        Some(req.scheduled_time),
        job.default_params.clone(),
        req.traceparent,
    )
    .await?;

    sqlx::query(
        r#"
        UPDATE jobs
        SET enabled = $1, next_fire_at = $2, last_fired_at = NOW(),
            claim_owner = NULL, claim_until = NULL, updated_at = NOW()
        WHERE id = $3
        "#,
    )
    .bind(next_enabled)
    .bind(next_fire_at)
    .bind(job.id)
    .execute(&mut *tx)
    .await?;

    if maybe_created.is_some() {
        sqlx::query("SELECT pg_notify('schedar_task_ready', $1)")
            .bind(&job.target_group)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    match maybe_created {
        Some((execution, task_instance)) => Ok(FireScheduleResult::Fired {
            execution,
            task_instance,
        }),
        None => Ok(FireScheduleResult::AlreadyFired { next_fire_at }),
    }
}

pub(super) async fn trigger_job_manual(
    store: &PostgresStore,
    job_id: Uuid,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, TaskInstance)> {
    let mut tx = store.pool().begin().await?;
    let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
        .bind(job_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "job",
            id: job_id.to_string(),
        })?;
    let job = row_to_job(&row)?;

    let created = insert_job_execution_and_task(
        &mut tx,
        &job,
        TriggerKind::Manual,
        None,
        params_json,
        traceparent,
    )
    .await?
    .ok_or_else(|| StorageError::Internal("manual execution insert returned 0 rows".into()))?;

    sqlx::query("SELECT pg_notify('schedar_task_ready', $1)")
        .bind(&job.target_group)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    Ok(created)
}
