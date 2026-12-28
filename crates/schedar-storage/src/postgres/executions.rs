//! PostgreSQL execution queries, status recomputation, queue promotion, and cancellation operations.

use chrono::{DateTime, Utc};
use schedar_core::{AlertEventKind, ConcurrencyPolicy, Execution, ExecutionStatus, TargetKind};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;
use super::events::notify_cancel_tasks_tx;
use super::mapreduce::maybe_spawn_reduce_tx;
use super::rows::{row_to_execution, row_to_task_attempt, row_to_task_instance};
use super::triggers::fire_workflow_triggers_tx;
use super::workflows::{evaluate_workflow_dag_tx, promote_next_queued_workflow_execution_tx};
use super::PostgresStore;
use crate::common::{compute_execution_status, parse_enum};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CancelAffectedTask, CancelNotifyReason, ExecutionDetail, ExecutionFilter};

pub(super) async fn recompute_execution_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    error_message: Option<&str>,
) -> StorageResult<ExecutionStatus> {
    let (status, _, _) =
        recompute_execution_status_with_reduce_tx(tx, execution_id, error_message).await?;
    Ok(status)
}

pub(super) async fn recompute_execution_status_with_reduce_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    error_message: Option<&str>,
) -> StorageResult<(ExecutionStatus, bool, usize)> {
    let exec_row = sqlx::query(
        "SELECT namespace_id, target_kind, target_id, status, cancel_requested_at, error_message, context_json FROM executions WHERE id = $1 FOR UPDATE",
    )
    .bind(execution_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "execution",
        id: execution_id.to_string(),
    })?;

    let namespace_id: Uuid = exec_row.try_get("namespace_id")?;
    let target_kind: TargetKind =
        parse_enum("executions.target_kind", exec_row.try_get("target_kind")?)?;
    let target_id: Uuid = exec_row.try_get("target_id")?;
    let current_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    let cancel_requested = exec_row
        .try_get::<Option<DateTime<Utc>>, _>("cancel_requested_at")?
        .is_some();
    let existing_err: Option<String> = exec_row.try_get("error_message")?;
    let ctx_json: serde_json::Value = exec_row.try_get("context_json")?;

    let (spawned_reduce, mut activated_tasks) = match target_kind {
        TargetKind::Job => (
            maybe_spawn_reduce_tx(tx, execution_id, cancel_requested).await?,
            0usize,
        ),
        TargetKind::Workflow => (
            false,
            evaluate_workflow_dag_tx(tx, execution_id, cancel_requested).await?,
        ),
    };

    let task_rows = sqlx::query("SELECT status FROM task_instances WHERE execution_id = $1")
        .bind(execution_id)
        .fetch_all(&mut **tx)
        .await?;
    let mut task_statuses = Vec::with_capacity(task_rows.len());
    for row in task_rows {
        task_statuses.push(parse_enum("task_instances.status", row.try_get("status")?)?);
    }

    let new_status = compute_execution_status(current_status, cancel_requested, &task_statuses);
    if new_status != current_status {
        let finished_at = if new_status.is_terminal() {
            Some(Utc::now())
        } else {
            None
        };
        let next_err = if matches!(
            new_status,
            ExecutionStatus::Failed | ExecutionStatus::TimedOut
        ) {
            existing_err.or_else(|| error_message.map(str::to_string))
        } else {
            existing_err
        };

        sqlx::query(
            r#"
            UPDATE executions
            SET status = $1,
                finished_at = COALESCE(finished_at, $2),
                error_message = $3,
                updated_at = NOW()
            WHERE id = $4
            "#,
        )
        .bind(new_status.as_str())
        .bind(finished_at)
        .bind(&next_err)
        .bind(execution_id)
        .execute(&mut **tx)
        .await?;

        let alert_event = match new_status {
            ExecutionStatus::Failed => Some(AlertEventKind::ExecutionFailed),
            ExecutionStatus::TimedOut => Some(AlertEventKind::ExecutionTimedOut),
            _ => None,
        };
        if let Some(ev) = alert_event {
            enqueue_alerts_tx(
                tx,
                namespace_id,
                ev,
                execution_id,
                None,
                target_kind,
                target_id,
                new_status.as_str(),
                None,
                None,
                next_err.as_deref(),
            )
            .await?;
        }

        if new_status.is_terminal() {
            match target_kind {
                TargetKind::Job => {
                    promote_next_queued_execution_tx(tx, target_id).await?;
                }
                TargetKind::Workflow => {
                    promote_next_queued_workflow_execution_tx(tx, target_id).await?;
                }
            }
            activated_tasks += fire_workflow_triggers_tx(
                tx,
                target_kind,
                target_id,
                execution_id,
                new_status,
                &ctx_json,
            )
            .await?;
        }
    }

    Ok((new_status, spawned_reduce, activated_tasks))
}

pub(super) async fn promote_next_queued_execution_tx(
    tx: &mut Transaction<'_, Postgres>,
    job_id: Uuid,
) -> StorageResult<Option<Uuid>> {
    // Serialize queue promotion per job with an advisory lock to avoid lock-order inversion
    // with `fire_job_schedule` (which locks `jobs FOR UPDATE` first).
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(job_id.to_string())
        .execute(&mut **tx)
        .await?;

    let Some(job_row) =
        sqlx::query("SELECT concurrency_policy, target_group FROM jobs WHERE id = $1")
            .bind(job_id)
            .fetch_optional(&mut **tx)
            .await?
    else {
        return Ok(None);
    };
    let policy: ConcurrencyPolicy = parse_enum(
        "jobs.concurrency_policy",
        job_row.try_get("concurrency_policy")?,
    )?;
    if policy != ConcurrencyPolicy::Queue {
        return Ok(None);
    }
    let target_group: String = job_row.try_get("target_group")?;

    let has_active: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM executions e
            WHERE e.target_kind = 'job'
              AND e.target_id = $1
              AND (
                  e.status IN ('running', 'canceling')
                  OR (
                      e.status = 'pending'
                      AND EXISTS (
                          SELECT 1 FROM task_instances ti
                          WHERE ti.execution_id = e.id AND ti.status <> 'blocked'
                      )
                  )
              )
        )
        "#,
    )
    .bind(job_id)
    .fetch_one(&mut **tx)
    .await?;

    if has_active {
        return Ok(None);
    }

    let Some(next_exec_id) = sqlx::query_scalar::<_, Uuid>(
        r#"
        SELECT e.id
        FROM executions e
        WHERE e.target_kind = 'job'
          AND e.target_id = $1
          AND e.status = 'pending'
          AND e.cancel_requested_at IS NULL
          AND EXISTS (
              SELECT 1 FROM task_instances ti
              WHERE ti.execution_id = e.id AND ti.status = 'blocked'
          )
        ORDER BY e.created_at ASC, e.id ASC
        LIMIT 1
        "#,
    )
    .bind(job_id)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };

    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'ready',
            ready_at = NOW(),
            updated_at = NOW()
        WHERE execution_id = $1 AND status = 'blocked'
        "#,
    )
    .bind(next_exec_id)
    .execute(&mut **tx)
    .await?;

    sqlx::query("SELECT pg_notify('schedar_task_ready', $1)")
        .bind(&target_group)
        .execute(&mut **tx)
        .await?;

    Ok(Some(next_exec_id))
}

pub(super) async fn cancel_execution_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    reason: CancelNotifyReason,
) -> StorageResult<Vec<CancelAffectedTask>> {
    let exec_row =
        sqlx::query("SELECT status, cancel_requested_at FROM executions WHERE id = $1 FOR UPDATE")
            .bind(execution_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                entity: "execution",
                id: execution_id.to_string(),
            })?;
    let exec_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    let already_cancel_requested = exec_row
        .try_get::<Option<DateTime<Utc>>, _>("cancel_requested_at")?
        .is_some();
    if exec_status.is_terminal() || already_cancel_requested {
        return Ok(Vec::new());
    }

    sqlx::query(
        r#"
        UPDATE executions
        SET cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
            status = CASE WHEN status IN ('pending', 'running') THEN 'canceling' ELSE status END,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(execution_id)
    .execute(&mut **tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE task_instances
        SET cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
            status = 'canceled',
            finished_at = COALESCE(finished_at, NOW()),
            updated_at = NOW()
        WHERE execution_id = $1
          AND status IN ('blocked', 'ready', 'retry_wait')
        "#,
    )
    .bind(execution_id)
    .execute(&mut **tx)
    .await?;

    let active_rows = sqlx::query(
        r#"
        UPDATE task_instances
        SET cancel_requested_at = COALESCE(cancel_requested_at, NOW()),
            updated_at = NOW()
        WHERE execution_id = $1
          AND status IN ('dispatched', 'running')
        RETURNING id, current_attempt_id, leased_worker_id
        "#,
    )
    .bind(execution_id)
    .fetch_all(&mut **tx)
    .await?;

    let mut affected = Vec::with_capacity(active_rows.len());
    for row in active_rows {
        if let Some(attempt_id) = row.try_get::<Option<Uuid>, _>("current_attempt_id")? {
            affected.push(CancelAffectedTask {
                worker_id: row.try_get("leased_worker_id")?,
                attempt_id,
                task_instance_id: row.try_get("id")?,
            });
        }
    }

    recompute_execution_status_tx(tx, execution_id, None).await?;
    notify_cancel_tasks_tx(tx, &affected, reason).await?;
    Ok(affected)
}

pub(super) async fn get_execution(
    store: &PostgresStore,
    execution_id: Uuid,
) -> StorageResult<Option<Execution>> {
    let row = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(execution_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_execution).transpose()
}

pub(super) async fn list_executions(
    store: &PostgresStore,
    filter: ExecutionFilter,
) -> StorageResult<Vec<Execution>> {
    let limit = filter.limit.unwrap_or(50).max(0);
    let offset = filter.offset.unwrap_or(0).max(0);
    let tk = filter.target_kind.map(|k| k.as_str().to_string());
    let st = filter.status.map(|s| s.as_str().to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM executions
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::text IS NULL OR target_kind = $2)
          AND ($3::uuid IS NULL OR target_id = $3)
          AND ($4::text IS NULL OR status = $4)
        ORDER BY created_at DESC
        LIMIT $5 OFFSET $6
        "#,
    )
    .bind(filter.namespace_id)
    .bind(&tk)
    .bind(filter.target_id)
    .bind(&st)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_execution).collect()
}

pub(super) async fn get_execution_detail(
    store: &PostgresStore,
    execution_id: Uuid,
) -> StorageResult<Option<ExecutionDetail>> {
    let Some(exec_row) = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(execution_id)
        .fetch_optional(store.pool())
        .await?
    else {
        return Ok(None);
    };
    let execution = row_to_execution(&exec_row)?;

    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(execution_id)
    .fetch_all(store.pool())
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    let attempt_rows = sqlx::query(
        "SELECT * FROM task_attempts WHERE execution_id = $1 ORDER BY dispatched_at ASC, attempt_no ASC",
    )
    .bind(execution_id)
    .fetch_all(store.pool())
    .await?;
    let attempts = attempt_rows
        .iter()
        .map(row_to_task_attempt)
        .collect::<StorageResult<Vec<_>>>()?;

    Ok(Some(ExecutionDetail {
        execution,
        tasks,
        attempts,
    }))
}

pub(super) async fn request_cancel_execution(
    store: &PostgresStore,
    execution_id: Uuid,
) -> StorageResult<Vec<CancelAffectedTask>> {
    let mut tx = store.pool().begin().await?;
    let affected =
        cancel_execution_tx(&mut tx, execution_id, CancelNotifyReason::UserCanceled).await?;
    tx.commit().await?;
    Ok(affected)
}
