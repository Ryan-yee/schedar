//! PostgreSQL execution queries, status recomputation, and cancellation operations.

use chrono::{DateTime, Utc};
use schedar_core::{Execution, ExecutionStatus};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::rows::{row_to_execution, row_to_task_attempt, row_to_task_instance};
use super::PostgresStore;
use crate::common::{compute_execution_status, parse_enum};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CancelAffectedTask, ExecutionDetail, ExecutionFilter};

pub(super) async fn recompute_execution_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    error_message: Option<&str>,
) -> StorageResult<ExecutionStatus> {
    let exec_row = sqlx::query(
        "SELECT status, cancel_requested_at, error_message FROM executions WHERE id = $1 FOR UPDATE",
    )
    .bind(execution_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "execution",
        id: execution_id.to_string(),
    })?;

    let current_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    let cancel_requested = exec_row
        .try_get::<Option<DateTime<Utc>>, _>("cancel_requested_at")?
        .is_some();
    let existing_err: Option<String> = exec_row.try_get("error_message")?;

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
        .bind(next_err)
        .bind(execution_id)
        .execute(&mut **tx)
        .await?;
    }

    Ok(new_status)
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
    let exec_row = sqlx::query("SELECT status FROM executions WHERE id = $1 FOR UPDATE")
        .bind(execution_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "execution",
            id: execution_id.to_string(),
        })?;
    let exec_status: ExecutionStatus =
        parse_enum("executions.status", exec_row.try_get("status")?)?;
    if exec_status.is_terminal() {
        tx.commit().await?;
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
    .execute(&mut *tx)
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
    .execute(&mut *tx)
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
    .fetch_all(&mut *tx)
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

    recompute_execution_status_tx(&mut tx, execution_id, None).await?;
    tx.commit().await?;
    Ok(affected)
}
