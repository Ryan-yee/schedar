//! PostgreSQL task claiming, start marking, rejection rollback, and fenced completion.

use chrono::{DateTime, Utc};
use schedar_core::{
    AlertEventKind, ExecutorType, TargetKind, TaskAttemptStatus, TaskInstanceStatus,
};
use sqlx::Row;
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;

use super::events::{notify_attempt_done_tx, notify_task_ready_tx};
use super::executions::{recompute_execution_status_tx, recompute_execution_status_with_reduce_tx};
use super::rows::{row_to_task_attempt, row_to_task_instance};
use super::PostgresStore;
use crate::common::{next_task_status_on_complete, parse_enum, validate_terminal_attempt_status};
use crate::error::StorageResult;
use crate::traits::{CompleteTaskRequest, CompleteTaskResult, DispatchedTaskRecord};

#[allow(clippy::too_many_arguments)]
pub(super) async fn claim_ready_tasks_for_worker(
    store: &PostgresStore,
    worker_id: Uuid,
    scheduler_id: &str,
    worker_group: &str,
    executors: &[ExecutorType],
    tags: &[String],
    limit: i64,
    dispatch_ack_timeout_secs: i64,
) -> StorageResult<Vec<DispatchedTaskRecord>> {
    if limit <= 0 || executors.is_empty() {
        return Ok(Vec::new());
    }
    let executor_strs: Vec<&str> = executors.iter().map(ExecutorType::as_str).collect();
    let mut tx = store.pool().begin().await?;
    let worker_capabilities: Vec<String> = if executors.contains(&ExecutorType::Sdk) {
        sqlx::query_scalar::<_, Vec<String>>("SELECT capabilities FROM workers WHERE id = $1")
            .bind(worker_id)
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    // Local-worker-aware dispatch claim with FOR UPDATE SKIP LOCKED
    let picked_rows = sqlx::query(
        r#"
        SELECT id
        FROM task_instances
        WHERE status = 'ready'
          AND cancel_requested_at IS NULL
          AND ready_at <= NOW()
          AND target_group = $1
          AND executor_type = ANY($2::text[])
          AND target_tags <@ $3::text[]
          AND (pinned_worker_id IS NULL OR pinned_worker_id = $4)
          AND (
            executor_type <> 'sdk'
            OR COALESCE(BTRIM(executor_config->>'handler'), '') = ''
            OR ('handler:' || BTRIM(executor_config->>'handler')) = ANY($6::text[])
            OR 'handler:*' = ANY($6::text[])
          )
        ORDER BY priority DESC, ready_at ASC
        LIMIT $5
        FOR UPDATE SKIP LOCKED
        "#,
    )
    .bind(worker_group)
    .bind(&executor_strs)
    .bind(tags)
    .bind(worker_id)
    .bind(limit)
    .bind(&worker_capabilities)
    .fetch_all(&mut *tx)
    .await?;

    let mut results = Vec::with_capacity(picked_rows.len());
    for picked in picked_rows {
        let task_id: Uuid = picked.try_get("id")?;
        let attempt_id = Uuid::now_v7();

        let max_attempt_no: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(attempt_no), 0) FROM task_attempts WHERE task_instance_id = $1",
        )
        .bind(task_id)
        .fetch_one(&mut *tx)
        .await?;
        let attempt_no = max_attempt_no + 1;

        let task_row = sqlx::query(
            r#"
            UPDATE task_instances
            SET status             = 'dispatched',
                attempt_count      = attempt_count + 1,
                current_attempt_id = $1,
                leased_worker_id   = $2,
                lease_expires_at   = NOW() + make_interval(secs => $3),
                updated_at         = NOW()
            WHERE id = $4
            RETURNING *
            "#,
        )
        .bind(attempt_id)
        .bind(worker_id)
        .bind(dispatch_ack_timeout_secs as f64)
        .bind(task_id)
        .fetch_one(&mut *tx)
        .await?;

        let task_instance = row_to_task_instance(&task_row)?;
        let attempt_row = sqlx::query(
            r#"
            INSERT INTO task_attempts (
                id, task_instance_id, execution_id, attempt_no, worker_id,
                scheduler_id, status, lease_expires_at, dispatched_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, 'dispatched', $7, NOW())
            RETURNING *
            "#,
        )
        .bind(attempt_id)
        .bind(task_id)
        .bind(task_instance.execution_id)
        .bind(attempt_no)
        .bind(worker_id)
        .bind(scheduler_id)
        .bind(task_instance.lease_expires_at)
        .fetch_one(&mut *tx)
        .await?;

        let meta_row = sqlx::query(
            r#"
            SELECT n.name AS namespace_name, e.traceparent AS traceparent
            FROM executions e
            JOIN namespaces n ON n.id = e.namespace_id
            WHERE e.id = $1
            "#,
        )
        .bind(task_instance.execution_id)
        .fetch_one(&mut *tx)
        .await?;

        let attempt = row_to_task_attempt(&attempt_row)?;
        let namespace_name: String = meta_row.try_get("namespace_name")?;
        let traceparent: Option<String> = meta_row.try_get("traceparent")?;
        let idempotency_key = format!("{}:{}:{}", task_instance.execution_id, task_id, attempt_no);

        results.push(DispatchedTaskRecord {
            task_instance,
            attempt,
            namespace_name,
            traceparent,
            idempotency_key,
        });
    }

    tx.commit().await?;
    Ok(results)
}

pub(super) async fn reject_dispatched_task(
    store: &PostgresStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
) -> StorageResult<bool> {
    let mut tx = store.pool().begin().await?;
    let Some(row) = sqlx::query(
        r#"
        SELECT execution_id, cancel_requested_at, target_group
        FROM task_instances
        WHERE id = $1 AND current_attempt_id = $2 AND status = 'dispatched'
        FOR UPDATE
        "#,
    )
    .bind(task_instance_id)
    .bind(attempt_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };

    let execution_id: Uuid = row.try_get("execution_id")?;
    let cancel_requested = row
        .try_get::<Option<DateTime<Utc>>, _>("cancel_requested_at")?
        .is_some();
    let target_group: String = row.try_get("target_group")?;

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = 'canceled',
            error_code = 'DISPATCH_REJECTED',
            error_message = 'worker rejected task dispatch',
            finished_at = NOW()
        WHERE id = $1 AND task_instance_id = $2 AND status = 'dispatched'
        "#,
    )
    .bind(attempt_id)
    .bind(task_instance_id)
    .execute(&mut *tx)
    .await?;

    if cancel_requested {
        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = 'canceled',
                attempt_count = GREATEST(attempt_count - 1, 0),
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                finished_at = NOW(),
                updated_at = NOW()
            WHERE id = $1 AND current_attempt_id = $2
            "#,
        )
        .bind(task_instance_id)
        .bind(attempt_id)
        .execute(&mut *tx)
        .await?;
        recompute_execution_status_tx(&mut tx, execution_id, None).await?;
    } else {
        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = 'ready',
                attempt_count = GREATEST(attempt_count - 1, 0),
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = NOW()
            WHERE id = $1 AND current_attempt_id = $2
            "#,
        )
        .bind(task_instance_id)
        .bind(attempt_id)
        .execute(&mut *tx)
        .await?;
        notify_task_ready_tx(&mut tx, &target_group).await?;
    }

    notify_attempt_done_tx(&mut tx, attempt_id, TaskAttemptStatus::Canceled).await?;

    tx.commit().await?;
    Ok(true)
}

pub(super) async fn mark_task_started(
    store: &PostgresStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    started_at: DateTime<Utc>,
) -> StorageResult<bool> {
    let mut tx = store.pool().begin().await?;
    let Some(row) = sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'running',
            started_at = COALESCE(started_at, $1),
            updated_at = NOW()
        WHERE id = $2
          AND current_attempt_id = $3
          AND status IN ('dispatched', 'running')
        RETURNING execution_id
        "#,
    )
    .bind(started_at)
    .bind(task_instance_id)
    .bind(attempt_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };

    let execution_id: Uuid = row.try_get("execution_id")?;

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = 'running',
            started_at = COALESCE(started_at, $1)
        WHERE id = $2 AND task_instance_id = $3 AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(started_at)
    .bind(attempt_id)
    .bind(task_instance_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE executions
        SET status = 'running',
            started_at = COALESCE(started_at, $1),
            updated_at = NOW()
        WHERE id = $2 AND status = 'pending'
        "#,
    )
    .bind(started_at)
    .bind(execution_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

pub(super) async fn complete_task_attempt(
    store: &PostgresStore,
    req: CompleteTaskRequest,
) -> StorageResult<Option<CompleteTaskResult>> {
    validate_terminal_attempt_status(req.status)?;
    let mut tx = store.pool().begin().await?;

    let Some(row) = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE id = $1 AND current_attempt_id = $2 AND status IN ('dispatched', 'running')
        FOR UPDATE
        "#,
    )
    .bind(req.task_instance_id)
    .bind(req.attempt_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(None);
    };

    let task = row_to_task_instance(&row)?;
    let (task_status, ready_at, task_finished_at) =
        next_task_status_on_complete(&task, req.status, req.finished_at, req.retry_ready_at);

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = $1, exit_code = $2, error_code = $3, error_message = $4,
            output_json = $5, metrics_json = $6, finished_at = $7
        WHERE id = $8 AND task_instance_id = $9
        "#,
    )
    .bind(req.status.as_str())
    .bind(req.exit_code)
    .bind(&req.error_code)
    .bind(&req.error_message)
    .bind(&req.output_json)
    .bind(&req.metrics_json)
    .bind(req.finished_at)
    .bind(req.attempt_id)
    .bind(req.task_instance_id)
    .execute(&mut *tx)
    .await?;

    // Fenced task result commit
    sqlx::query(
        r#"
        UPDATE task_instances
        SET status             = $1,
            output_json        = $2,
            error_code         = $3,
            error_message      = $4,
            current_attempt_id = NULL,
            leased_worker_id   = NULL,
            lease_expires_at   = NULL,
            ready_at           = $5,
            finished_at        = $6,
            updated_at         = NOW()
        WHERE id = $7 AND current_attempt_id = $8 AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(task_status.as_str())
    .bind(&req.output_json)
    .bind(&req.error_code)
    .bind(&req.error_message)
    .bind(ready_at)
    .bind(task_finished_at)
    .bind(req.task_instance_id)
    .bind(req.attempt_id)
    .execute(&mut *tx)
    .await?;

    if task.max_attempts > 1
        && task.attempt_count >= task.max_attempts
        && matches!(
            task_status,
            TaskInstanceStatus::Failed | TaskInstanceStatus::TimedOut
        )
    {
        if let Some(exec_meta) =
            sqlx::query("SELECT target_kind, target_id FROM executions WHERE id = $1")
                .bind(task.execution_id)
                .fetch_optional(&mut *tx)
                .await?
        {
            let target_kind: TargetKind =
                parse_enum("executions.target_kind", exec_meta.try_get("target_kind")?)?;
            let target_id: Uuid = exec_meta.try_get("target_id")?;
            enqueue_alerts_tx(
                &mut tx,
                task.namespace_id,
                AlertEventKind::RetryExhausted,
                task.execution_id,
                Some(task.id),
                target_kind,
                target_id,
                task_status.as_str(),
                Some(task.attempt_count),
                Some(task.max_attempts),
                req.error_message.as_deref(),
            )
            .await?;
        }
    }

    let (execution_status, spawned_reduce, activated_tasks) =
        recompute_execution_status_with_reduce_tx(
            &mut tx,
            task.execution_id,
            req.error_message.as_deref(),
        )
        .await?;

    notify_attempt_done_tx(&mut tx, req.attempt_id, req.status).await?;

    tx.commit().await?;
    Ok(Some(CompleteTaskResult {
        task_instance_id: req.task_instance_id,
        execution_id: task.execution_id,
        task_status,
        execution_status,
        spawned_reduce,
        activated_tasks,
    }))
}

pub(super) async fn update_task_progress(
    store: &PostgresStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    percent: i32,
    message: &str,
) -> StorageResult<bool> {
    let clamped = percent.clamp(0, 100);
    let trimmed: String = message.chars().take(512).collect();
    let res = sqlx::query(
        r#"
        UPDATE task_instances
        SET progress_percent = $1,
            progress_message = $2,
            updated_at = NOW()
        WHERE id = $3
          AND current_attempt_id = $4
          AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(clamped)
    .bind(&trimmed)
    .bind(task_instance_id)
    .bind(attempt_id)
    .execute(store.pool())
    .await?;
    Ok(res.rows_affected() > 0)
}
