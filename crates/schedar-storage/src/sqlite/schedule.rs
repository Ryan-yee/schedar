//! SQLite job schedule claiming and execution firing operations.

use chrono::{DateTime, Utc};
use schedar_core::{
    Execution, ExecutionStatus, Job, TargetKind, TaskInstance, TaskInstanceStatus, TaskRole,
    TriggerKind,
};
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::rows::{row_to_execution, row_to_job, row_to_task_instance};
use super::SqliteStore;
use crate::common::{ms_to_dt, parse_enum, parse_uuid};
use crate::error::{StorageError, StorageResult};
use crate::traits::{ClaimedJob, FireScheduleRequest, FireScheduleResult};

async fn insert_job_execution_and_task(
    tx: &mut Transaction<'_, Sqlite>,
    job: &Job,
    trigger_kind: TriggerKind,
    scheduled_time: Option<DateTime<Utc>>,
    params_json: serde_json::Value,
    traceparent: Option<String>,
    now: DateTime<Utc>,
) -> StorageResult<Option<(Execution, TaskInstance)>> {
    let now_ms = now.timestamp_millis();
    let exec_id = Uuid::now_v7();
    let params_str = serde_json::to_string(&params_json)?;

    let inserted = sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            trigger_kind, scheduled_time, status, params_json, context_json, timeout_ms,
            traceparent, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?, '{}', ?, ?, ?, ?)
        ON CONFLICT (target_kind, target_id, scheduled_time)
            WHERE trigger_kind = 'schedule'
        DO NOTHING
        "#,
    )
    .bind(exec_id.to_string())
    .bind(job.namespace_id.to_string())
    .bind(TargetKind::Job.as_str())
    .bind(job.id.to_string())
    .bind(trigger_kind.as_str())
    .bind(scheduled_time.map(|t| t.timestamp_millis()))
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&params_str)
    .bind(job.timeout_ms)
    .bind(&traceparent)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut **tx)
    .await?;

    if inserted.rows_affected() == 0 {
        return Ok(None);
    }

    let task_id = Uuid::now_v7();
    let executor_config_str = serde_json::to_string(&job.executor_config)?;
    let secret_refs_str = serde_json::to_string(&job.secret_refs)?;
    let target_tags_str = serde_json::to_string(&job.target_tags)?;

    sqlx::query(
        r#"
        INSERT INTO task_instances (
            id, execution_id, namespace_id, node_key, parent_task_id, spawn_batch_id,
            task_role, shard_index, shard_total, pinned_worker_id,
            executor_type, executor_config, params_json, secret_refs,
            target_group, target_tags, priority, timeout_ms,
            status, attempt_count, max_attempts, retry_backoff_ms, retry_backoff_factor,
            retry_max_backoff_ms, ready_at, created_at, updated_at
        )
        VALUES (
            ?, ?, ?, 'main', '', NULL,
            ?, 0, 1, NULL,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, 0, ?, ?, ?,
            ?, ?, ?, ?
        )
        "#,
    )
    .bind(task_id.to_string())
    .bind(exec_id.to_string())
    .bind(job.namespace_id.to_string())
    .bind(TaskRole::Normal.as_str())
    .bind(job.executor_type.as_str())
    .bind(&executor_config_str)
    .bind(&params_str)
    .bind(&secret_refs_str)
    .bind(&job.target_group)
    .bind(&target_tags_str)
    .bind(job.priority)
    .bind(job.timeout_ms)
    .bind(TaskInstanceStatus::Ready.as_str())
    .bind(job.max_attempts)
    .bind(job.retry_backoff_ms)
    .bind(job.retry_backoff_factor)
    .bind(job.retry_max_backoff_ms)
    .bind(now_ms)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut **tx)
    .await?;

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(exec_id.to_string())
        .fetch_one(&mut **tx)
        .await?;
    let task_row = sqlx::query("SELECT * FROM task_instances WHERE id = ?")
        .bind(task_id.to_string())
        .fetch_one(&mut **tx)
        .await?;

    Ok(Some((
        row_to_execution(&exec_row)?,
        row_to_task_instance(&task_row)?,
    )))
}

pub(super) async fn claim_due_jobs(
    store: &SqliteStore,
    scheduler_id: &str,
    prefetch_window_secs: i64,
    claim_ttl_secs: i64,
    limit: i64,
) -> StorageResult<Vec<ClaimedJob>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now_ms = Utc::now().timestamp_millis();
    let window_end_ms = now_ms + prefetch_window_secs.saturating_mul(1000);
    let claim_until_ms = now_ms + claim_ttl_secs.saturating_mul(1000);

    let mut tx = store.begin_immediate().await?;
    let rows = sqlx::query(
        r#"
        SELECT id, namespace_id, schedule_kind, cron_expr, timezone,
               next_fire_at, misfire_policy, misfire_grace_ms,
               max_misfire_catchup, concurrency_policy
        FROM jobs
        WHERE enabled = 1
          AND schedule_kind IN ('cron', 'once')
          AND next_fire_at IS NOT NULL
          AND next_fire_at <= ?
          AND (claim_until IS NULL OR claim_until < ?)
        ORDER BY next_fire_at ASC
        LIMIT ?
        "#,
    )
    .bind(window_end_ms)
    .bind(now_ms)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in rows {
        let id_str: String = row.try_get("id")?;
        sqlx::query(
            "UPDATE jobs SET claim_owner = ?, claim_until = ?, updated_at = ? WHERE id = ?",
        )
        .bind(scheduler_id)
        .bind(claim_until_ms)
        .bind(now_ms)
        .bind(&id_str)
        .execute(&mut *tx)
        .await?;

        claimed.push(ClaimedJob {
            id: parse_uuid("jobs.id", &id_str)?,
            namespace_id: parse_uuid("jobs.namespace_id", row.try_get("namespace_id")?)?,
            schedule_kind: parse_enum("jobs.schedule_kind", row.try_get("schedule_kind")?)?,
            cron_expr: row.try_get("cron_expr")?,
            timezone: row.try_get("timezone")?,
            next_fire_at: ms_to_dt("jobs.next_fire_at", row.try_get("next_fire_at")?)?,
            misfire_policy: parse_enum("jobs.misfire_policy", row.try_get("misfire_policy")?)?,
            misfire_grace_ms: row.try_get::<i64, _>("misfire_grace_ms")? as i32,
            max_misfire_catchup: row.try_get::<i64, _>("max_misfire_catchup")? as i32,
            concurrency_policy: parse_enum(
                "jobs.concurrency_policy",
                row.try_get("concurrency_policy")?,
            )?,
        });
    }

    tx.commit().await?;
    Ok(claimed)
}

pub(super) async fn fire_job_schedule(
    store: &SqliteStore,
    req: FireScheduleRequest,
) -> StorageResult<FireScheduleResult> {
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(job_row) = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(req.job_id.to_string())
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
        let has_active: i64 = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM executions
                WHERE target_kind = 'job'
                  AND target_id = ?
                  AND status IN ('pending', 'running', 'canceling')
            )
            "#,
        )
        .bind(job.id.to_string())
        .fetch_one(&mut *tx)
        .await?;

        if has_active != 0 {
            sqlx::query(
                r#"
                UPDATE jobs
                SET enabled = ?, next_fire_at = ?, last_fired_at = ?,
                    claim_owner = NULL, claim_until = NULL, updated_at = ?
                WHERE id = ?
                "#,
            )
            .bind(if next_enabled { 1_i64 } else { 0_i64 })
            .bind(next_fire_at.map(|t| t.timestamp_millis()))
            .bind(now_ms)
            .bind(now_ms)
            .bind(job.id.to_string())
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
        now,
    )
    .await?;

    sqlx::query(
        r#"
        UPDATE jobs
        SET enabled = ?, next_fire_at = ?, last_fired_at = ?,
            claim_owner = NULL, claim_until = NULL, updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(if next_enabled { 1_i64 } else { 0_i64 })
    .bind(next_fire_at.map(|t| t.timestamp_millis()))
    .bind(now_ms)
    .bind(now_ms)
    .bind(job.id.to_string())
    .execute(&mut *tx)
    .await?;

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
    store: &SqliteStore,
    job_id: Uuid,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, TaskInstance)> {
    let now = Utc::now();
    let mut tx = store.begin_immediate().await?;
    let row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
        .bind(job_id.to_string())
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
        now,
    )
    .await?
    .ok_or_else(|| StorageError::Internal("manual execution insert returned 0 rows".into()))?;

    tx.commit().await?;
    Ok(created)
}
