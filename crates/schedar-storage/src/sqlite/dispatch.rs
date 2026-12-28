//! SQLite task claiming, start marking, rejection rollback, and fenced completion.

use chrono::{DateTime, Utc};
use schedar_core::{AlertEventKind, ExecutorType, TargetKind, TaskInstanceStatus};
use sqlx::Row;
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;

use super::executions::{recompute_execution_status_tx, recompute_execution_status_with_reduce_tx};
use super::rows::{row_to_task_attempt, row_to_task_instance};
use super::SqliteStore;
use crate::common::{
    next_task_status_on_complete, parse_enum, parse_string_vec, parse_uuid, sdk_capability_matches,
    tags_match, validate_terminal_attempt_status,
};
use crate::error::StorageResult;
use crate::traits::{CompleteTaskRequest, CompleteTaskResult, DispatchedTaskRecord};

#[allow(clippy::too_many_arguments)]
pub(super) async fn claim_ready_tasks_for_worker(
    store: &SqliteStore,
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

    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let lease_expires_ms = now_ms + dispatch_ack_timeout_secs.saturating_mul(1000);
    let worker_id_str = worker_id.to_string();

    let placeholders = std::iter::repeat_n("?", executors.len())
        .collect::<Vec<_>>()
        .join(",");
    let select_sql = format!(
        r#"
        SELECT * FROM task_instances
        WHERE status = 'ready'
          AND cancel_requested_at IS NULL
          AND ready_at <= ?
          AND target_group = ?
          AND executor_type IN ({placeholders})
          AND (pinned_worker_id IS NULL OR pinned_worker_id = ?)
        ORDER BY priority DESC, ready_at ASC
        LIMIT ? OFFSET ?
        "#
    );

    let mut tx = store.begin_immediate().await?;
    let worker_capabilities: Vec<String> = if executors.contains(&ExecutorType::Sdk) {
        let caps_opt: Option<String> =
            sqlx::query_scalar("SELECT capabilities FROM workers WHERE id = ?")
                .bind(&worker_id_str)
                .fetch_optional(&mut *tx)
                .await?;
        match caps_opt {
            Some(raw) => parse_string_vec("workers.capabilities", &raw)?,
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let mut picked = Vec::with_capacity(limit as usize);
    let scan_batch = (limit * 4).max(64);
    let mut offset = 0_i64;

    while (picked.len() as i64) < limit {
        let mut q = sqlx::query(&select_sql).bind(now_ms).bind(worker_group);
        for ex in executors {
            q = q.bind(ex.as_str());
        }
        let rows = q
            .bind(&worker_id_str)
            .bind(scan_batch)
            .bind(offset)
            .fetch_all(&mut *tx)
            .await?;
        let fetched = rows.len() as i64;
        for row in rows {
            let ti = row_to_task_instance(&row)?;
            if tags_match(&ti.target_tags, tags)
                && sdk_capability_matches(
                    ti.executor_type,
                    &ti.executor_config,
                    &worker_capabilities,
                )
            {
                picked.push(ti);
                if (picked.len() as i64) >= limit {
                    break;
                }
            }
        }
        if fetched < scan_batch {
            break;
        }
        offset += fetched;
    }

    let mut results = Vec::with_capacity(picked.len());
    for ti in picked {
        let attempt_id = Uuid::now_v7();
        let max_attempt_no: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(attempt_no), 0) FROM task_attempts WHERE task_instance_id = ?",
        )
        .bind(ti.id.to_string())
        .fetch_one(&mut *tx)
        .await?;
        let attempt_no = (max_attempt_no as i32) + 1;

        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = 'dispatched',
                attempt_count = attempt_count + 1,
                current_attempt_id = ?,
                leased_worker_id = ?,
                lease_expires_at = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(attempt_id.to_string())
        .bind(&worker_id_str)
        .bind(lease_expires_ms)
        .bind(now_ms)
        .bind(ti.id.to_string())
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO task_attempts (
                id, task_instance_id, execution_id, attempt_no, worker_id,
                scheduler_id, status, lease_expires_at, dispatched_at
            )
            VALUES (?, ?, ?, ?, ?, ?, 'dispatched', ?, ?)
            "#,
        )
        .bind(attempt_id.to_string())
        .bind(ti.id.to_string())
        .bind(ti.execution_id.to_string())
        .bind(attempt_no)
        .bind(&worker_id_str)
        .bind(scheduler_id)
        .bind(lease_expires_ms)
        .bind(now_ms)
        .execute(&mut *tx)
        .await?;

        let task_row = sqlx::query("SELECT * FROM task_instances WHERE id = ?")
            .bind(ti.id.to_string())
            .fetch_one(&mut *tx)
            .await?;
        let attempt_row = sqlx::query("SELECT * FROM task_attempts WHERE id = ?")
            .bind(attempt_id.to_string())
            .fetch_one(&mut *tx)
            .await?;
        let meta_row = sqlx::query(
            r#"
            SELECT n.name AS namespace_name, e.traceparent AS traceparent
            FROM executions e
            JOIN namespaces n ON n.id = e.namespace_id
            WHERE e.id = ?
            "#,
        )
        .bind(ti.execution_id.to_string())
        .fetch_one(&mut *tx)
        .await?;

        let task_instance = row_to_task_instance(&task_row)?;
        let attempt = row_to_task_attempt(&attempt_row)?;
        let namespace_name: String = meta_row.try_get("namespace_name")?;
        let traceparent: Option<String> = meta_row.try_get("traceparent")?;
        let idempotency_key = format!("{}:{}:{}", ti.execution_id, ti.id, attempt_no);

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
    store: &SqliteStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
) -> StorageResult<bool> {
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(row) = sqlx::query(
        r#"
        SELECT execution_id, cancel_requested_at
        FROM task_instances
        WHERE id = ? AND current_attempt_id = ? AND status = 'dispatched'
        "#,
    )
    .bind(task_instance_id.to_string())
    .bind(attempt_id.to_string())
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };

    let execution_id = parse_uuid("task_instances.execution_id", row.try_get("execution_id")?)?;
    let cancel_requested = row
        .try_get::<Option<i64>, _>("cancel_requested_at")?
        .is_some();

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = 'canceled',
            error_code = 'DISPATCH_REJECTED',
            error_message = 'worker rejected task dispatch',
            finished_at = ?
        WHERE id = ? AND task_instance_id = ? AND status = 'dispatched'
        "#,
    )
    .bind(now_ms)
    .bind(attempt_id.to_string())
    .bind(task_instance_id.to_string())
    .execute(&mut *tx)
    .await?;

    if cancel_requested {
        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = 'canceled',
                attempt_count = MAX(attempt_count - 1, 0),
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                finished_at = ?,
                updated_at = ?
            WHERE id = ? AND current_attempt_id = ?
            "#,
        )
        .bind(now_ms)
        .bind(now_ms)
        .bind(task_instance_id.to_string())
        .bind(attempt_id.to_string())
        .execute(&mut *tx)
        .await?;
        recompute_execution_status_tx(&mut tx, execution_id, now_ms, None).await?;
    } else {
        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = 'ready',
                attempt_count = MAX(attempt_count - 1, 0),
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = ?
            WHERE id = ? AND current_attempt_id = ?
            "#,
        )
        .bind(now_ms)
        .bind(task_instance_id.to_string())
        .bind(attempt_id.to_string())
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(true)
}

pub(super) async fn mark_task_started(
    store: &SqliteStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    started_at: DateTime<Utc>,
) -> StorageResult<bool> {
    let now_ms = Utc::now().timestamp_millis();
    let started_ms = started_at.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(row) = sqlx::query(
        r#"
        SELECT execution_id
        FROM task_instances
        WHERE id = ? AND current_attempt_id = ? AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(task_instance_id.to_string())
    .bind(attempt_id.to_string())
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };
    let execution_id = parse_uuid("task_instances.execution_id", row.try_get("execution_id")?)?;

    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'running',
            started_at = COALESCE(started_at, ?),
            updated_at = ?
        WHERE id = ? AND current_attempt_id = ? AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(started_ms)
    .bind(now_ms)
    .bind(task_instance_id.to_string())
    .bind(attempt_id.to_string())
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = 'running',
            started_at = COALESCE(started_at, ?)
        WHERE id = ? AND task_instance_id = ? AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(started_ms)
    .bind(attempt_id.to_string())
    .bind(task_instance_id.to_string())
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE executions
        SET status = 'running',
            started_at = COALESCE(started_at, ?),
            updated_at = ?
        WHERE id = ? AND status = 'pending'
        "#,
    )
    .bind(started_ms)
    .bind(now_ms)
    .bind(execution_id.to_string())
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

pub(super) async fn complete_task_attempt(
    store: &SqliteStore,
    req: CompleteTaskRequest,
) -> StorageResult<Option<CompleteTaskResult>> {
    validate_terminal_attempt_status(req.status)?;
    let now_ms = Utc::now().timestamp_millis();
    let finished_ms = req.finished_at.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(row) = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE id = ? AND current_attempt_id = ? AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(req.task_instance_id.to_string())
    .bind(req.attempt_id.to_string())
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(None);
    };

    let task = row_to_task_instance(&row)?;
    let (task_status, ready_at, task_finished_at) =
        next_task_status_on_complete(&task, req.status, req.finished_at, req.retry_ready_at);

    let output_str = req
        .output_json
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let metrics_str = req
        .metrics_json
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;

    sqlx::query(
        r#"
        UPDATE task_attempts
        SET status = ?, exit_code = ?, error_code = ?, error_message = ?,
            output_json = ?, metrics_json = ?, finished_at = ?
        WHERE id = ? AND task_instance_id = ?
        "#,
    )
    .bind(req.status.as_str())
    .bind(req.exit_code)
    .bind(&req.error_code)
    .bind(&req.error_message)
    .bind(&output_str)
    .bind(&metrics_str)
    .bind(finished_ms)
    .bind(req.attempt_id.to_string())
    .bind(req.task_instance_id.to_string())
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = ?,
            output_json = ?,
            error_code = ?,
            error_message = ?,
            current_attempt_id = NULL,
            leased_worker_id = NULL,
            lease_expires_at = NULL,
            ready_at = ?,
            finished_at = ?,
            updated_at = ?
        WHERE id = ? AND current_attempt_id = ? AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(task_status.as_str())
    .bind(&output_str)
    .bind(&req.error_code)
    .bind(&req.error_message)
    .bind(ready_at.timestamp_millis())
    .bind(task_finished_at.map(|t| t.timestamp_millis()))
    .bind(now_ms)
    .bind(req.task_instance_id.to_string())
    .bind(req.attempt_id.to_string())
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
            sqlx::query("SELECT target_kind, target_id FROM executions WHERE id = ?")
                .bind(task.execution_id.to_string())
                .fetch_optional(&mut *tx)
                .await?
        {
            let target_kind: TargetKind =
                parse_enum("executions.target_kind", exec_meta.try_get("target_kind")?)?;
            let target_id = parse_uuid("executions.target_id", exec_meta.try_get("target_id")?)?;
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
                now_ms,
            )
            .await?;
        }
    }

    let (execution_status, spawned_reduce, activated_tasks) =
        recompute_execution_status_with_reduce_tx(
            &mut tx,
            task.execution_id,
            now_ms,
            req.error_message.as_deref(),
        )
        .await?;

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
    store: &SqliteStore,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    percent: i32,
    message: &str,
) -> StorageResult<bool> {
    let clamped = percent.clamp(0, 100);
    let trimmed: String = message.chars().take(512).collect();
    let now_ms = Utc::now().timestamp_millis();
    let res = sqlx::query(
        r#"
        UPDATE task_instances
        SET progress_percent = ?,
            progress_message = ?,
            updated_at = ?
        WHERE id = ?
          AND current_attempt_id = ?
          AND status IN ('dispatched', 'running')
        "#,
    )
    .bind(clamped)
    .bind(&trimmed)
    .bind(now_ms)
    .bind(task_instance_id.to_string())
    .bind(attempt_id.to_string())
    .execute(store.write_pool())
    .await?;
    Ok(res.rows_affected() > 0)
}
