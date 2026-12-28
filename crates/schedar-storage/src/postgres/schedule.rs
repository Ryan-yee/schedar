//! PostgreSQL job schedule claiming, broadcast/shard expansion, and execution firing operations.

use chrono::{DateTime, Utc};
use schedar_core::{
    AlertEventKind, ConcurrencyPolicy, DispatchMode, Execution, ExecutionStatus, Job, TargetKind,
    TaskInstance, TaskInstanceStatus, TaskRole, TriggerKind, LEASE_TTL_SECS,
};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;

use super::executions::cancel_execution_tx;
use super::rows::{row_to_execution, row_to_job, row_to_task_instance, row_to_worker};
use super::PostgresStore;
use crate::common::{parse_enum, tags_match};
use crate::error::{StorageError, StorageResult};
use crate::traits::{
    CancelAffectedTask, CancelNotifyReason, ClaimedJob, FireScheduleRequest, FireScheduleResult,
};

const NO_ELIGIBLE_WORKERS_MSG: &str = "no online workers matched broadcast target";

struct TaskSpec {
    node_key: &'static str,
    task_role: TaskRole,
    shard_index: i32,
    shard_total: i32,
    pinned_worker_id: Option<Uuid>,
    status: TaskInstanceStatus,
    error_code: Option<&'static str>,
    error_message: Option<&'static str>,
    finished_at: Option<DateTime<Utc>>,
}

async fn find_broadcast_workers(
    tx: &mut Transaction<'_, Postgres>,
    job: &Job,
) -> StorageResult<Vec<Uuid>> {
    let freshness_secs = (LEASE_TTL_SECS.saturating_mul(2)) as f64;
    let rows = sqlx::query(
        r#"
        SELECT * FROM workers
        WHERE status = 'online'
          AND worker_group = $1
          AND last_heartbeat_at >= NOW() - make_interval(secs => $2)
        ORDER BY worker_key ASC
        "#,
    )
    .bind(&job.target_group)
    .bind(freshness_secs)
    .fetch_all(&mut **tx)
    .await?;

    let mut matched = Vec::new();
    for row in rows {
        let worker = row_to_worker(&row)?;
        if worker.executors.contains(&job.executor_type)
            && tags_match(&job.target_tags, &worker.tags)
        {
            matched.push(worker.id);
        }
    }
    Ok(matched)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn insert_job_execution_and_tasks(
    tx: &mut Transaction<'_, Postgres>,
    job: &Job,
    trigger_kind: TriggerKind,
    scheduled_time: Option<DateTime<Utc>>,
    params_json: serde_json::Value,
    traceparent: Option<String>,
    initial_task_status: TaskInstanceStatus,
    parent_execution_id: Option<Uuid>,
    backfill_id: Option<Uuid>,
) -> StorageResult<Option<(Execution, Vec<TaskInstance>)>> {
    let exec_id = Uuid::now_v7();
    let Some(_) = sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            backfill_id, trigger_kind, scheduled_time, status, params_json, context_json,
            timeout_ms, traceparent
        )
        VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, $8, $9, $10, '{}'::jsonb, $11, $12)
        ON CONFLICT (target_kind, target_id, scheduled_time)
            WHERE trigger_kind = 'schedule'
        DO NOTHING
        RETURNING id
        "#,
    )
    .bind(exec_id)
    .bind(job.namespace_id)
    .bind(TargetKind::Job.as_str())
    .bind(job.id)
    .bind(parent_execution_id)
    .bind(backfill_id)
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

    let mut broadcast_failed = false;
    let specs: Vec<TaskSpec> = match job.dispatch_mode {
        DispatchMode::Shard => {
            let total = job.shard_total.max(1);
            (0..total)
                .map(|idx| TaskSpec {
                    node_key: "main",
                    task_role: TaskRole::Shard,
                    shard_index: idx,
                    shard_total: total,
                    pinned_worker_id: None,
                    status: initial_task_status,
                    error_code: None,
                    error_message: None,
                    finished_at: None,
                })
                .collect()
        }
        DispatchMode::Broadcast => {
            let workers = find_broadcast_workers(tx, job).await?;
            if workers.is_empty() {
                broadcast_failed = true;
                vec![TaskSpec {
                    node_key: "main",
                    task_role: TaskRole::Broadcast,
                    shard_index: 0,
                    shard_total: 1,
                    pinned_worker_id: None,
                    status: TaskInstanceStatus::Failed,
                    error_code: Some("NO_ELIGIBLE_WORKERS"),
                    error_message: Some(NO_ELIGIBLE_WORKERS_MSG),
                    finished_at: Some(Utc::now()),
                }]
            } else {
                let total = workers.len() as i32;
                workers
                    .into_iter()
                    .enumerate()
                    .map(|(idx, worker_id)| TaskSpec {
                        node_key: "main",
                        task_role: TaskRole::Broadcast,
                        shard_index: idx as i32,
                        shard_total: total,
                        pinned_worker_id: Some(worker_id),
                        status: initial_task_status,
                        error_code: None,
                        error_message: None,
                        finished_at: None,
                    })
                    .collect()
            }
        }
        DispatchMode::MapReduce => vec![TaskSpec {
            node_key: "map_root",
            task_role: TaskRole::MapRoot,
            shard_index: 0,
            shard_total: 1,
            pinned_worker_id: None,
            status: initial_task_status,
            error_code: None,
            error_message: None,
            finished_at: None,
        }],
        DispatchMode::Normal => vec![TaskSpec {
            node_key: "main",
            task_role: TaskRole::Normal,
            shard_index: 0,
            shard_total: 1,
            pinned_worker_id: None,
            status: initial_task_status,
            error_code: None,
            error_message: None,
            finished_at: None,
        }],
    };

    let mut tasks = Vec::with_capacity(specs.len());
    for spec in specs {
        let task_id = Uuid::now_v7();
        let task_row = sqlx::query(
            r#"
            INSERT INTO task_instances (
                id, execution_id, namespace_id, node_key, parent_task_id, spawn_batch_id,
                task_role, shard_index, shard_total, pinned_worker_id,
                executor_type, executor_config, params_json, secret_refs,
                target_group, target_tags, priority, timeout_ms,
                status, attempt_count, max_attempts, retry_backoff_ms, retry_backoff_factor,
                retry_max_backoff_ms, error_code, error_message, finished_at
            )
            VALUES (
                $1, $2, $3, $4, NULL, NULL,
                $5, $6, $7, $8,
                $9, $10, $11, $12,
                $13, $14, $15, $16,
                $17, 0, $18, $19, $20,
                $21, $22, $23, $24
            )
            RETURNING *
            "#,
        )
        .bind(task_id)
        .bind(exec_id)
        .bind(job.namespace_id)
        .bind(spec.node_key)
        .bind(spec.task_role.as_str())
        .bind(spec.shard_index)
        .bind(spec.shard_total)
        .bind(spec.pinned_worker_id)
        .bind(job.executor_type.as_str())
        .bind(&job.executor_config)
        .bind(&params_json)
        .bind(&job.secret_refs)
        .bind(&job.target_group)
        .bind(&job.target_tags)
        .bind(job.priority)
        .bind(job.timeout_ms)
        .bind(spec.status.as_str())
        .bind(job.max_attempts)
        .bind(job.retry_backoff_ms)
        .bind(job.retry_backoff_factor)
        .bind(job.retry_max_backoff_ms)
        .bind(spec.error_code)
        .bind(spec.error_message)
        .bind(spec.finished_at)
        .fetch_one(&mut **tx)
        .await?;
        tasks.push(row_to_task_instance(&task_row)?);
    }

    if broadcast_failed {
        sqlx::query(
            r#"
            UPDATE executions
            SET status = 'failed',
                error_message = $1,
                finished_at = NOW(),
                updated_at = NOW()
            WHERE id = $2
            "#,
        )
        .bind(NO_ELIGIBLE_WORKERS_MSG)
        .bind(exec_id)
        .execute(&mut **tx)
        .await?;

        enqueue_alerts_tx(
            tx,
            job.namespace_id,
            AlertEventKind::ExecutionFailed,
            exec_id,
            tasks.first().map(|t| t.id),
            TargetKind::Job,
            job.id,
            ExecutionStatus::Failed.as_str(),
            None,
            None,
            Some(NO_ELIGIBLE_WORKERS_MSG),
        )
        .await?;
    }

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(exec_id)
        .fetch_one(&mut **tx)
        .await?;

    Ok(Some((row_to_execution(&exec_row)?, tasks)))
}

async fn update_job_after_fire(
    tx: &mut Transaction<'_, Postgres>,
    job_id: Uuid,
    next_enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
    update_last_fired: bool,
) -> StorageResult<()> {
    if update_last_fired {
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
        .bind(job_id)
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            UPDATE jobs
            SET enabled = $1, next_fire_at = $2,
                claim_owner = NULL, claim_until = NULL, updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(next_enabled)
        .bind(next_fire_at)
        .bind(job_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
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
    // Trigger prefetch claim with FOR UPDATE SKIP LOCKED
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

    if req.scheduled_times.is_empty() {
        update_job_after_fire(&mut tx, job.id, next_enabled, next_fire_at, false).await?;
        tx.commit().await?;
        return Ok(FireScheduleResult::SkippedMisfire { next_fire_at });
    }

    let mut executions = Vec::new();
    let mut tasks = Vec::new();
    let mut canceled_attempts: Vec<CancelAffectedTask> = Vec::new();

    match job.concurrency_policy {
        ConcurrencyPolicy::Allow => {
            for ts in req.scheduled_times {
                if let Some((exec, mut created_tasks)) = insert_job_execution_and_tasks(
                    &mut tx,
                    &job,
                    TriggerKind::Schedule,
                    Some(ts),
                    job.default_params.clone(),
                    req.traceparent.clone(),
                    TaskInstanceStatus::Ready,
                    None,
                    None,
                )
                .await?
                {
                    executions.push(exec);
                    tasks.append(&mut created_tasks);
                }
            }
        }
        ConcurrencyPolicy::Forbid => {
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
                update_job_after_fire(&mut tx, job.id, next_enabled, next_fire_at, true).await?;
                tx.commit().await?;
                return Ok(FireScheduleResult::SkippedConcurrency { next_fire_at });
            }

            if let Some(&first_ts) = req.scheduled_times.first() {
                if let Some((exec, mut created_tasks)) = insert_job_execution_and_tasks(
                    &mut tx,
                    &job,
                    TriggerKind::Schedule,
                    Some(first_ts),
                    job.default_params.clone(),
                    req.traceparent.clone(),
                    TaskInstanceStatus::Ready,
                    None,
                    None,
                )
                .await?
                {
                    executions.push(exec);
                    tasks.append(&mut created_tasks);
                }
            }
        }
        ConcurrencyPolicy::Replace => {
            let active_ids: Vec<Uuid> = sqlx::query_scalar(
                r#"
                SELECT id FROM executions
                WHERE target_kind = 'job'
                  AND target_id = $1
                  AND status IN ('pending', 'running', 'canceling')
                ORDER BY created_at ASC
                "#,
            )
            .bind(job.id)
            .fetch_all(&mut *tx)
            .await?;

            for active_id in active_ids {
                let mut affected = cancel_execution_tx(
                    &mut tx,
                    active_id,
                    CancelNotifyReason::ConcurrencyReplaced,
                )
                .await?;
                canceled_attempts.append(&mut affected);
            }

            if let Some(&latest_ts) = req.scheduled_times.last() {
                if let Some((exec, mut created_tasks)) = insert_job_execution_and_tasks(
                    &mut tx,
                    &job,
                    TriggerKind::Schedule,
                    Some(latest_ts),
                    job.default_params.clone(),
                    req.traceparent.clone(),
                    TaskInstanceStatus::Ready,
                    None,
                    None,
                )
                .await?
                {
                    executions.push(exec);
                    tasks.append(&mut created_tasks);
                }
            }
        }
        ConcurrencyPolicy::Queue => {
            let mut has_active: bool = sqlx::query_scalar(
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

            for ts in req.scheduled_times {
                let initial_status = if has_active {
                    TaskInstanceStatus::Blocked
                } else {
                    TaskInstanceStatus::Ready
                };
                if let Some((exec, mut created_tasks)) = insert_job_execution_and_tasks(
                    &mut tx,
                    &job,
                    TriggerKind::Schedule,
                    Some(ts),
                    job.default_params.clone(),
                    req.traceparent.clone(),
                    initial_status,
                    None,
                    None,
                )
                .await?
                {
                    if !exec.status.is_terminal() {
                        has_active = true;
                    }
                    executions.push(exec);
                    tasks.append(&mut created_tasks);
                }
            }
        }
    }

    update_job_after_fire(&mut tx, job.id, next_enabled, next_fire_at, true).await?;

    if tasks.iter().any(|t| t.status == TaskInstanceStatus::Ready) {
        sqlx::query("SELECT pg_notify('schedar_task_ready', $1)")
            .bind(&job.target_group)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    if executions.is_empty() {
        Ok(FireScheduleResult::AlreadyFired { next_fire_at })
    } else {
        Ok(FireScheduleResult::Fired {
            executions,
            tasks,
            canceled_attempts,
        })
    }
}

pub(super) async fn trigger_job_manual(
    store: &PostgresStore,
    job_id: Uuid,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    trigger_job_with_kind(store, job_id, TriggerKind::Manual, params_json, traceparent).await
}

pub(super) async fn trigger_job_with_kind(
    store: &PostgresStore,
    job_id: Uuid,
    trigger_kind: TriggerKind,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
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

    let created = insert_job_execution_and_tasks(
        &mut tx,
        &job,
        trigger_kind,
        None,
        params_json,
        traceparent,
        TaskInstanceStatus::Ready,
        None,
        None,
    )
    .await?
    .ok_or_else(|| StorageError::Internal("manual execution insert returned 0 rows".into()))?;

    if created
        .1
        .iter()
        .any(|t| t.status == TaskInstanceStatus::Ready)
    {
        sqlx::query("SELECT pg_notify('schedar_task_ready', $1)")
            .bind(&job.target_group)
            .execute(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    Ok(created)
}
