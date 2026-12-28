//! SQLite execution queries, status recomputation, queue promotion, and cancellation operations.

use chrono::Utc;
use schedar_core::{AlertEventKind, ConcurrencyPolicy, Execution, ExecutionStatus, TargetKind};
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;
use super::mapreduce::maybe_spawn_reduce_tx;
use super::triggers::fire_workflow_triggers_tx;
use super::workflows::{evaluate_workflow_dag_tx, promote_next_queued_workflow_execution_tx};

use super::rows::{row_to_execution, row_to_task_attempt, row_to_task_instance};
use super::SqliteStore;
use crate::common::{compute_execution_status, parse_enum, parse_json, parse_opt_uuid, parse_uuid};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CancelAffectedTask, ExecutionDetail, ExecutionFilter};

pub(super) async fn recompute_execution_status_tx(
    tx: &mut Transaction<'_, Sqlite>,
    execution_id: Uuid,
    now_ms: i64,
    error_message: Option<&str>,
) -> StorageResult<ExecutionStatus> {
    let (status, _, _) =
        recompute_execution_status_with_reduce_tx(tx, execution_id, now_ms, error_message).await?;
    Ok(status)
}

pub(super) async fn recompute_execution_status_with_reduce_tx(
    tx: &mut Transaction<'_, Sqlite>,
    execution_id: Uuid,
    now_ms: i64,
    error_message: Option<&str>,
) -> StorageResult<(ExecutionStatus, bool, usize)> {
    let exec_row = sqlx::query(
        "SELECT namespace_id, target_kind, target_id, status, cancel_requested_at, error_message, context_json FROM executions WHERE id = ?",
    )
    .bind(execution_id.to_string())
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "execution",
        id: execution_id.to_string(),
    })?;

    let namespace_id = parse_uuid("executions.namespace_id", exec_row.try_get("namespace_id")?)?;
    let target_kind: TargetKind =
        parse_enum("executions.target_kind", exec_row.try_get("target_kind")?)?;
    let target_id = parse_uuid("executions.target_id", exec_row.try_get("target_id")?)?;
    let current_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    let cancel_requested = exec_row
        .try_get::<Option<i64>, _>("cancel_requested_at")?
        .is_some();
    let existing_err: Option<String> = exec_row.try_get("error_message")?;
    let ctx_raw: String = exec_row.try_get("context_json")?;
    let ctx_json = parse_json("executions.context_json", &ctx_raw)?;

    let (spawned_reduce, mut activated_tasks) = match target_kind {
        TargetKind::Job => (
            maybe_spawn_reduce_tx(tx, execution_id, cancel_requested, now_ms).await?,
            0usize,
        ),
        TargetKind::Workflow => (
            false,
            evaluate_workflow_dag_tx(tx, execution_id, cancel_requested, now_ms).await?,
        ),
    };

    let task_rows = sqlx::query("SELECT status FROM task_instances WHERE execution_id = ?")
        .bind(execution_id.to_string())
        .fetch_all(&mut **tx)
        .await?;
    let mut task_statuses = Vec::with_capacity(task_rows.len());
    for row in task_rows {
        task_statuses.push(parse_enum("task_instances.status", row.try_get("status")?)?);
    }

    let new_status = compute_execution_status(current_status, cancel_requested, &task_statuses);
    if new_status != current_status {
        let finished_at = if new_status.is_terminal() {
            Some(now_ms)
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
            "UPDATE executions SET status = ?, finished_at = COALESCE(finished_at, ?), error_message = ?, updated_at = ? WHERE id = ?",
        )
        .bind(new_status.as_str())
        .bind(finished_at)
        .bind(&next_err)
        .bind(now_ms)
        .bind(execution_id.to_string())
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
                now_ms,
            )
            .await?;
        }

        if new_status.is_terminal() {
            match target_kind {
                TargetKind::Job => {
                    promote_next_queued_execution_tx(tx, target_id, now_ms).await?;
                }
                TargetKind::Workflow => {
                    promote_next_queued_workflow_execution_tx(tx, target_id, now_ms).await?;
                }
            }
            activated_tasks += fire_workflow_triggers_tx(
                tx,
                target_kind,
                target_id,
                execution_id,
                new_status,
                &ctx_json,
                now_ms,
            )
            .await?;
        }
    }

    Ok((new_status, spawned_reduce, activated_tasks))
}

pub(super) async fn promote_next_queued_execution_tx(
    tx: &mut Transaction<'_, Sqlite>,
    job_id: Uuid,
    now_ms: i64,
) -> StorageResult<Option<Uuid>> {
    let Some(policy_raw) =
        sqlx::query_scalar::<_, String>("SELECT concurrency_policy FROM jobs WHERE id = ?")
            .bind(job_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
    else {
        return Ok(None);
    };
    let policy: ConcurrencyPolicy = parse_enum("jobs.concurrency_policy", &policy_raw)?;
    if policy != ConcurrencyPolicy::Queue {
        return Ok(None);
    }

    // Do not promote if another execution is already running, canceling, or unblocked pending.
    let has_active: i64 = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM executions e
            WHERE e.target_kind = 'job'
              AND e.target_id = ?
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
    .bind(job_id.to_string())
    .fetch_one(&mut **tx)
    .await?;

    if has_active != 0 {
        return Ok(None);
    }

    let Some(next_exec_id) = sqlx::query_scalar::<_, String>(
        r#"
        SELECT e.id
        FROM executions e
        WHERE e.target_kind = 'job'
          AND e.target_id = ?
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
    .bind(job_id.to_string())
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };

    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'ready',
            ready_at = ?,
            updated_at = ?
        WHERE execution_id = ? AND status = 'blocked'
        "#,
    )
    .bind(now_ms)
    .bind(now_ms)
    .bind(&next_exec_id)
    .execute(&mut **tx)
    .await?;

    Ok(Some(parse_uuid("executions.id", &next_exec_id)?))
}

pub(super) async fn cancel_execution_tx(
    tx: &mut Transaction<'_, Sqlite>,
    execution_id: Uuid,
    now_ms: i64,
) -> StorageResult<Vec<CancelAffectedTask>> {
    let exec_row = sqlx::query("SELECT status, cancel_requested_at FROM executions WHERE id = ?")
        .bind(execution_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "execution",
            id: execution_id.to_string(),
        })?;
    let exec_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    let already_cancel_requested = exec_row
        .try_get::<Option<i64>, _>("cancel_requested_at")?
        .is_some();
    if exec_status.is_terminal() || already_cancel_requested {
        return Ok(Vec::new());
    }

    // Record cancel intent monotonically on the execution and all non-terminal tasks.
    sqlx::query(
        r#"
        UPDATE executions
        SET cancel_requested_at = COALESCE(cancel_requested_at, ?),
            status = CASE WHEN status IN ('pending', 'running') THEN 'canceling' ELSE status END,
            updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(now_ms)
    .bind(now_ms)
    .bind(execution_id.to_string())
    .execute(&mut **tx)
    .await?;

    // Immediately cancel tasks that are not currently dispatched/running.
    sqlx::query(
        r#"
        UPDATE task_instances
        SET cancel_requested_at = COALESCE(cancel_requested_at, ?),
            status = 'canceled',
            finished_at = COALESCE(finished_at, ?),
            updated_at = ?
        WHERE execution_id = ?
          AND status IN ('blocked', 'ready', 'retry_wait')
        "#,
    )
    .bind(now_ms)
    .bind(now_ms)
    .bind(now_ms)
    .bind(execution_id.to_string())
    .execute(&mut **tx)
    .await?;

    // Mark active dispatched/running tasks with cancel_requested_at and collect them.
    let active_rows = sqlx::query(
        r#"
        SELECT id, current_attempt_id, leased_worker_id
        FROM task_instances
        WHERE execution_id = ?
          AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(execution_id.to_string())
    .fetch_all(&mut **tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE task_instances
        SET cancel_requested_at = COALESCE(cancel_requested_at, ?),
            updated_at = ?
        WHERE execution_id = ?
          AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(now_ms)
    .bind(now_ms)
    .bind(execution_id.to_string())
    .execute(&mut **tx)
    .await?;

    let mut affected = Vec::with_capacity(active_rows.len());
    for row in active_rows {
        let task_id = parse_uuid("task_instances.id", row.try_get("id")?)?;
        if let Some(attempt_id) = parse_opt_uuid(
            "task_instances.current_attempt_id",
            row.try_get("current_attempt_id")?,
        )? {
            let worker_id = parse_opt_uuid(
                "task_instances.leased_worker_id",
                row.try_get("leased_worker_id")?,
            )?;
            affected.push(CancelAffectedTask {
                worker_id,
                attempt_id,
                task_instance_id: task_id,
            });
        }
    }

    recompute_execution_status_tx(tx, execution_id, now_ms, None).await?;
    Ok(affected)
}

pub(super) async fn get_execution(
    store: &SqliteStore,
    execution_id: Uuid,
) -> StorageResult<Option<Execution>> {
    let row = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(execution_id.to_string())
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_execution).transpose()
}

pub(super) async fn list_executions(
    store: &SqliteStore,
    filter: ExecutionFilter,
) -> StorageResult<Vec<Execution>> {
    let limit = filter.limit.unwrap_or(50).max(0);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|id| id.to_string());
    let tk = filter.target_kind.map(|k| k.as_str().to_string());
    let tid = filter.target_id.map(|id| id.to_string());
    let st = filter.status.map(|s| s.as_str().to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM executions
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR target_kind = ?)
          AND (? IS NULL OR target_id = ?)
          AND (? IS NULL OR status = ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(&tk)
    .bind(&tk)
    .bind(&tid)
    .bind(&tid)
    .bind(&st)
    .bind(&st)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_execution).collect()
}

pub(super) async fn get_execution_detail(
    store: &SqliteStore,
    execution_id: Uuid,
) -> StorageResult<Option<ExecutionDetail>> {
    let Some(exec_row) = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(execution_id.to_string())
        .fetch_optional(store.read_pool())
        .await?
    else {
        return Ok(None);
    };
    let execution = row_to_execution(&exec_row)?;

    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = ? ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(execution_id.to_string())
    .fetch_all(store.read_pool())
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    let attempt_rows = sqlx::query(
        "SELECT * FROM task_attempts WHERE execution_id = ? ORDER BY dispatched_at ASC, attempt_no ASC",
    )
    .bind(execution_id.to_string())
    .fetch_all(store.read_pool())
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
    store: &SqliteStore,
    execution_id: Uuid,
) -> StorageResult<Vec<CancelAffectedTask>> {
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;
    let affected = cancel_execution_tx(&mut tx, execution_id, now_ms).await?;
    tx.commit().await?;
    Ok(affected)
}
