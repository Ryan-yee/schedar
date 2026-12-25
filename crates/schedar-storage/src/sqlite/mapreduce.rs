//! SQLite dynamic MapReduce subtask spawning and automatic `reduce` fan-in.

use chrono::Utc;
use schedar_core::{TaskInstance, TaskInstanceStatus, TaskRole};
use sqlx::{Sqlite, Transaction};
use uuid::Uuid;

use super::rows::row_to_task_instance;
use super::SqliteStore;
use crate::common::parse_uuid;
use crate::error::{StorageError, StorageResult};
use crate::traits::{SpawnSubtasksRequest, SpawnSubtasksResult};

const MAX_SUBTASKS_PER_EXECUTION: i64 = 1000;

pub(super) async fn spawn_subtasks(
    store: &SqliteStore,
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

    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let parent_row = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE id = ?
          AND current_attempt_id = ?
          AND status IN ('dispatched', 'running')
          AND cancel_requested_at IS NULL
          AND task_role = 'map_root'
        "#,
    )
    .bind(req.parent_task_instance_id.to_string())
    .bind(req.parent_attempt_id.to_string())
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        StorageError::Conflict(
            "parent task is not an active uncanceled map_root for this attempt".into(),
        )
    })?;
    let parent = row_to_task_instance(&parent_row)?;

    // Idempotent retry: return existing subtask IDs if this batch was already persisted.
    let existing_ids: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT id FROM task_instances
        WHERE parent_task_id = ? AND spawn_batch_id = ?
        ORDER BY shard_index ASC, created_at ASC
        "#,
    )
    .bind(parent.id.to_string())
    .bind(batch_id)
    .fetch_all(&mut *tx)
    .await?;

    if !existing_ids.is_empty() {
        let mut parsed = Vec::with_capacity(existing_ids.len());
        for raw in existing_ids {
            parsed.push(parse_uuid("task_instances.id", &raw)?);
        }
        tx.commit().await?;
        return Ok(SpawnSubtasksResult {
            created_task_instance_ids: parsed,
            deduplicated: true,
        });
    }

    let current_subtasks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_instances WHERE execution_id = ? AND task_role = 'map_subtask'",
    )
    .bind(parent.execution_id.to_string())
    .fetch_one(&mut *tx)
    .await?;

    if current_subtasks + (req.subtasks.len() as i64) > MAX_SUBTASKS_PER_EXECUTION {
        return Err(StorageError::InvalidArgument(format!(
            "exceeds maximum of {MAX_SUBTASKS_PER_EXECUTION} map_subtask instances per execution"
        )));
    }

    let secret_refs_str = serde_json::to_string(&parent.secret_refs)?;
    let target_tags_str = serde_json::to_string(&parent.target_tags)?;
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
        let cfg_str = serde_json::to_string(cfg_val)?;
        let params_str = serde_json::to_string(&spec.params_json)?;
        let priority = spec.priority.unwrap_or(parent.priority);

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
                ?, ?, ?, ?, ?, ?,
                'map_subtask', ?, ?, NULL,
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                'ready', 0, ?, ?, ?,
                ?, ?, ?, ?
            )
            "#,
        )
        .bind(task_id.to_string())
        .bind(parent.execution_id.to_string())
        .bind(parent.namespace_id.to_string())
        .bind(node_key)
        .bind(parent.id.to_string())
        .bind(batch_id)
        .bind(idx as i32)
        .bind(total)
        .bind(parent.executor_type.as_str())
        .bind(&cfg_str)
        .bind(&params_str)
        .bind(&secret_refs_str)
        .bind(&parent.target_group)
        .bind(&target_tags_str)
        .bind(priority)
        .bind(parent.timeout_ms)
        .bind(parent.max_attempts)
        .bind(parent.retry_backoff_ms)
        .bind(parent.retry_backoff_factor)
        .bind(parent.retry_max_backoff_ms)
        .bind(now_ms)
        .bind(now_ms)
        .bind(now_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            StorageError::Conflict(format!("duplicate subtask node_key `{node_key}`: {e}"))
        })?;

        created_ids.push(task_id);
    }

    tx.commit().await?;
    Ok(SpawnSubtasksResult {
        created_task_instance_ids: created_ids,
        deduplicated: false,
    })
}

/// Checks if a `map_reduce` execution is ready to fan-in into a `reduce` task and inserts it once.
pub(super) async fn maybe_spawn_reduce_tx(
    tx: &mut Transaction<'_, Sqlite>,
    execution_id: Uuid,
    cancel_requested: bool,
    now_ms: i64,
) -> StorageResult<bool> {
    if cancel_requested {
        return Ok(false);
    }

    let rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = ? ORDER BY shard_index ASC, created_at ASC",
    )
    .bind(execution_id.to_string())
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
    let cfg_str = serde_json::to_string(reduce_config)?;
    let params_str = serde_json::to_string(&reduce_params)?;
    let secret_refs_str = serde_json::to_string(&map_root.secret_refs)?;
    let target_tags_str = serde_json::to_string(&map_root.target_tags)?;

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
            ?, ?, ?, 'reduce', ?, NULL,
            'reduce', 0, 1, NULL,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            'ready', 0, ?, ?, ?,
            ?, ?, ?, ?
        )
        "#,
    )
    .bind(reduce_id.to_string())
    .bind(map_root.execution_id.to_string())
    .bind(map_root.namespace_id.to_string())
    .bind(map_root.id.to_string())
    .bind(map_root.executor_type.as_str())
    .bind(&cfg_str)
    .bind(&params_str)
    .bind(&secret_refs_str)
    .bind(&map_root.target_group)
    .bind(&target_tags_str)
    .bind(map_root.priority)
    .bind(map_root.timeout_ms)
    .bind(map_root.max_attempts)
    .bind(map_root.retry_backoff_ms)
    .bind(map_root.retry_backoff_factor)
    .bind(map_root.retry_max_backoff_ms)
    .bind(now_ms)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut **tx)
    .await?;

    Ok(true)
}
