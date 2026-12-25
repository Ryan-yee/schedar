//! PostgreSQL dynamic MapReduce subtask spawning and automatic `reduce` fan-in.

use schedar_core::{TaskInstance, TaskInstanceStatus, TaskRole};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::events::notify_task_ready_tx;
use super::rows::row_to_task_instance;
use super::PostgresStore;
use crate::error::{StorageError, StorageResult};
use crate::traits::{SpawnSubtasksRequest, SpawnSubtasksResult};

const MAX_SUBTASKS_PER_EXECUTION: i64 = 1000;

pub(super) async fn spawn_subtasks(
    store: &PostgresStore,
    req: SpawnSubtasksRequest,
) -> StorageResult<SpawnSubtasksResult> {
    let batch_id = req.batch_id.trim();
    if batch_id.is_empty() {
        return Err(StorageError::InvalidArgument(
            "batch_id cannot be empty".into(),
        ));
    }
    if req.subtasks.is_empty() {
        return Err(StorageError::InvalidArgument(
            "subtasks list cannot be empty".into(),
        ));
    }

    let mut tx = store.pool().begin().await?;
    let parent_row = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE id = $1
          AND current_attempt_id = $2
          AND status IN ('dispatched', 'running')
          AND cancel_requested_at IS NULL
          AND task_role = 'map_root'
        FOR UPDATE
        "#,
    )
    .bind(req.parent_task_instance_id)
    .bind(req.parent_attempt_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        StorageError::Conflict(
            "parent task is not an active uncanceled map_root for this attempt".into(),
        )
    })?;
    let parent = row_to_task_instance(&parent_row)?;

    let existing_ids: Vec<Uuid> = sqlx::query_scalar(
        r#"
        SELECT id FROM task_instances
        WHERE parent_task_id = $1 AND spawn_batch_id = $2
        ORDER BY shard_index ASC, created_at ASC
        "#,
    )
    .bind(parent.id)
    .bind(batch_id)
    .fetch_all(&mut *tx)
    .await?;

    if !existing_ids.is_empty() {
        tx.commit().await?;
        return Ok(SpawnSubtasksResult {
            created_task_instance_ids: existing_ids,
            deduplicated: true,
        });
    }

    let current_subtasks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_instances WHERE execution_id = $1 AND task_role = 'map_subtask'",
    )
    .bind(parent.execution_id)
    .fetch_one(&mut *tx)
    .await?;

    if current_subtasks + (req.subtasks.len() as i64) > MAX_SUBTASKS_PER_EXECUTION {
        return Err(StorageError::InvalidArgument(format!(
            "exceeds maximum of {MAX_SUBTASKS_PER_EXECUTION} map_subtask instances per execution"
        )));
    }

    let total = req.subtasks.len() as i32;
    let mut created_ids = Vec::with_capacity(req.subtasks.len());

    for (idx, spec) in req.subtasks.into_iter().enumerate() {
        let node_key = spec.node_key.trim();
        if node_key.is_empty() {
            return Err(StorageError::InvalidArgument(
                "subtask node_key cannot be empty".into(),
            ));
        }
        let task_id = Uuid::now_v7();
        let cfg_val = spec
            .executor_config
            .as_ref()
            .unwrap_or(&parent.executor_config);
        let priority = spec.priority.unwrap_or(parent.priority);

        sqlx::query(
            r#"
            INSERT INTO task_instances (
                id, execution_id, namespace_id, node_key, parent_task_id, spawn_batch_id,
                task_role, shard_index, shard_total, pinned_worker_id,
                executor_type, executor_config, params_json, secret_refs,
                target_group, target_tags, priority, timeout_ms,
                status, attempt_count, max_attempts, retry_backoff_ms, retry_backoff_factor,
                retry_max_backoff_ms, ready_at
            )
            VALUES (
                $1, $2, $3, $4, $5, $6,
                'map_subtask', $7, $8, NULL,
                $9, $10, $11, $12,
                $13, $14, $15, $16,
                'ready', 0, $17, $18, $19,
                $20, NOW()
            )
            "#,
        )
        .bind(task_id)
        .bind(parent.execution_id)
        .bind(parent.namespace_id)
        .bind(node_key)
        .bind(parent.id)
        .bind(batch_id)
        .bind(idx as i32)
        .bind(total)
        .bind(parent.executor_type.as_str())
        .bind(cfg_val)
        .bind(&spec.params_json)
        .bind(&parent.secret_refs)
        .bind(&parent.target_group)
        .bind(&parent.target_tags)
        .bind(priority)
        .bind(parent.timeout_ms)
        .bind(parent.max_attempts)
        .bind(parent.retry_backoff_ms)
        .bind(parent.retry_backoff_factor)
        .bind(parent.retry_max_backoff_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            StorageError::Conflict(format!("duplicate subtask node_key `{node_key}`: {e}"))
        })?;

        created_ids.push(task_id);
    }

    notify_task_ready_tx(&mut tx, &parent.target_group).await?;
    tx.commit().await?;
    Ok(SpawnSubtasksResult {
        created_task_instance_ids: created_ids,
        deduplicated: false,
    })
}

/// Checks if a `map_reduce` execution is ready to fan-in into a `reduce` task and inserts it once.
pub(super) async fn maybe_spawn_reduce_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    cancel_requested: bool,
) -> StorageResult<bool> {
    if cancel_requested {
        return Ok(false);
    }

    let rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY shard_index ASC, created_at ASC",
    )
    .bind(execution_id)
    .fetch_all(&mut **tx)
    .await?;

    let mut tasks = Vec::with_capacity(rows.len());
    for row in rows {
        tasks.push(row_to_task_instance(&row)?);
    }

    let Some(map_root) = tasks.iter().find(|t| t.task_role == TaskRole::MapRoot) else {
        return Ok(false);
    };
    if map_root.status != TaskInstanceStatus::Succeeded {
        return Ok(false);
    }
    if tasks.iter().any(|t| t.task_role == TaskRole::Reduce) {
        return Ok(false);
    }

    let subtasks: Vec<&TaskInstance> = tasks
        .iter()
        .filter(|t| t.task_role == TaskRole::MapSubtask)
        .collect();
    if subtasks.is_empty()
        || !subtasks
            .iter()
            .all(|t| t.status == TaskInstanceStatus::Succeeded)
    {
        return Ok(false);
    }

    let subtask_results: Vec<serde_json::Value> = subtasks
        .iter()
        .map(|st| {
            serde_json::json!({
                "task_instance_id": st.id,
                "node_key": st.node_key,
                "shard_index": st.shard_index,
                "params": st.params_json,
                "output": st.output_json,
            })
        })
        .collect();

    let reduce_params = serde_json::json!({
        "parent_params": map_root.params_json,
        "map_root_output": map_root.output_json,
        "subtask_results": subtask_results,
    });
    let reduce_config = map_root
        .executor_config
        .get("reduce_config")
        .filter(|v| v.is_object())
        .unwrap_or(&map_root.executor_config);

    let reduce_id = Uuid::now_v7();
    sqlx::query(
        r#"
        INSERT INTO task_instances (
            id, execution_id, namespace_id, node_key, parent_task_id, spawn_batch_id,
            task_role, shard_index, shard_total, pinned_worker_id,
            executor_type, executor_config, params_json, secret_refs,
            target_group, target_tags, priority, timeout_ms,
            status, attempt_count, max_attempts, retry_backoff_ms, retry_backoff_factor,
            retry_max_backoff_ms, ready_at
        )
        VALUES (
            $1, $2, $3, 'reduce', $4, NULL,
            'reduce', 0, 1, NULL,
            $5, $6, $7, $8,
            $9, $10, $11, $12,
            'ready', 0, $13, $14, $15,
            $16, NOW()
        )
        "#,
    )
    .bind(reduce_id)
    .bind(map_root.execution_id)
    .bind(map_root.namespace_id)
    .bind(map_root.id)
    .bind(map_root.executor_type.as_str())
    .bind(reduce_config)
    .bind(&reduce_params)
    .bind(&map_root.secret_refs)
    .bind(&map_root.target_group)
    .bind(&map_root.target_tags)
    .bind(map_root.priority)
    .bind(map_root.timeout_ms)
    .bind(map_root.max_attempts)
    .bind(map_root.retry_backoff_ms)
    .bind(map_root.retry_backoff_factor)
    .bind(map_root.retry_max_backoff_ms)
    .execute(&mut **tx)
    .await?;

    notify_task_ready_tx(tx, &map_root.target_group).await?;
    Ok(true)
}
