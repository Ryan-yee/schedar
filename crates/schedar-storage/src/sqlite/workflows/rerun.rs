//! SQLite execution rerun (`from_failed` / `from_nodes`) with output reuse.

use std::collections::HashMap;

use chrono::Utc;
use schedar_core::{
    compute_rerun_nodes, DagDefinition, DagNodeMode, Execution, ExecutionStatus, RerunMode,
    TargetKind, TaskInstance, TaskInstanceStatus, TaskRole, TriggerKind,
};
use uuid::Uuid;

use super::evaluator::{
    build_node_context_entry, compute_logical_node_status, evaluate_workflow_dag_tx,
    finalize_workflow_execution_if_terminal_tx, insert_extra_task_row, set_node_context,
};
use crate::common::merge_json_params;
use crate::error::{StorageError, StorageResult};
use crate::sqlite::rows::{row_to_execution, row_to_job, row_to_task_instance, row_to_workflow};
use crate::sqlite::schedule::insert_job_execution_and_tasks;
use crate::sqlite::SqliteStore;
use crate::traits::RerunExecutionRequest;

pub(in crate::sqlite) async fn rerun_execution(
    store: &SqliteStore,
    req: RerunExecutionRequest,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let orig_row = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(req.execution_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "execution",
            id: req.execution_id.to_string(),
        })?;
    let orig = row_to_execution(&orig_row)?;
    if !orig.status.is_terminal() {
        return Err(StorageError::Conflict(format!(
            "cannot rerun non-terminal execution `{}` (status: {})",
            orig.id, orig.status
        )));
    }

    let merged_params = match &req.params_override {
        Some(over) => merge_json_params(&orig.params_json, over),
        None => orig.params_json.clone(),
    };

    if orig.target_kind == TargetKind::Job {
        let job_row = sqlx::query("SELECT * FROM jobs WHERE id = ?")
            .bind(orig.target_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                entity: "job",
                id: orig.target_id.to_string(),
            })?;
        let job = row_to_job(&job_row)?;
        let created = insert_job_execution_and_tasks(
            &mut tx,
            &job,
            TriggerKind::Rerun,
            None,
            merged_params,
            req.traceparent,
            TaskInstanceStatus::Ready,
            now,
            Some(orig.id),
            None,
        )
        .await?
        .ok_or_else(|| StorageError::Internal("job rerun insert returned 0 rows".into()))?;
        tx.commit().await?;
        return Ok(created);
    }

    let wf_version = orig.workflow_version.ok_or_else(|| {
        StorageError::Internal("workflow execution missing workflow_version".into())
    })?;
    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(orig.target_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: orig.target_id.to_string(),
        })?;
    let wf = row_to_workflow(&wf_row)?;
    let dag_raw: String = sqlx::query_scalar(
        "SELECT dag_json FROM workflow_versions WHERE workflow_id = ? AND version = ?",
    )
    .bind(wf.id.to_string())
    .bind(wf_version)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow_version",
        id: format!("{}@v{wf_version}", wf.id),
    })?;
    let dag: DagDefinition = serde_json::from_str(&dag_raw)
        .map_err(|e| StorageError::Internal(format!("invalid workflow DAG JSON: {e}")))?;

    let orig_task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = ? ORDER BY shard_index ASC, created_at ASC",
    )
    .bind(orig.id.to_string())
    .fetch_all(&mut *tx)
    .await?;
    let mut orig_by_key: HashMap<String, Vec<TaskInstance>> = HashMap::new();
    for row in orig_task_rows {
        let ti = row_to_task_instance(&row)?;
        orig_by_key.entry(ti.node_key.clone()).or_default().push(ti);
    }

    let seed_nodes: Vec<String> = match req.mode {
        RerunMode::FromFailed => {
            let mut failed = Vec::new();
            for node in &dag.nodes {
                if let Some(list) = orig_by_key.get(&node.key) {
                    if matches!(
                        compute_logical_node_status(list),
                        Some(
                            TaskInstanceStatus::Failed
                                | TaskInstanceStatus::TimedOut
                                | TaskInstanceStatus::Canceled
                        )
                    ) {
                        failed.push(node.key.clone());
                    }
                }
            }
            if failed.is_empty() {
                return Err(StorageError::InvalidArgument(
                    "no failed, timed_out, or canceled nodes found to rerun".into(),
                ));
            }
            failed
        }
        RerunMode::FromNodes => {
            if req.nodes.is_empty() {
                return Err(StorageError::InvalidArgument(
                    "`nodes` must be non-empty when mode is `from_nodes`".into(),
                ));
            }
            req.nodes
        }
    };

    let rerun_set = compute_rerun_nodes(&dag, &seed_nodes)
        .map_err(|e| StorageError::InvalidArgument(e.to_string()))?;

    let exec_id = Uuid::now_v7();
    let params_str = serde_json::to_string(&merged_params)?;
    let mut new_ctx = serde_json::json!({ "params": merged_params, "nodes": {} });
    let init_ctx_str = serde_json::to_string(&new_ctx)?;

    sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            backfill_id, trigger_kind, scheduled_time, status, params_json, context_json,
            timeout_ms, traceparent, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, NULL, ?, NULL, ?, ?, ?, NULL, ?, ?, ?)
        "#,
    )
    .bind(exec_id.to_string())
    .bind(wf.namespace_id.to_string())
    .bind(TargetKind::Workflow.as_str())
    .bind(wf.id.to_string())
    .bind(wf_version)
    .bind(orig.id.to_string())
    .bind(TriggerKind::Rerun.as_str())
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&params_str)
    .bind(&init_ctx_str)
    .bind(&req.traceparent)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut *tx)
    .await?;

    for node in &dag.nodes {
        let task_role = match node.mode {
            DagNodeMode::Normal => TaskRole::Normal,
            DagNodeMode::Shard => TaskRole::Shard,
            DagNodeMode::Broadcast => TaskRole::Broadcast,
            DagNodeMode::DynamicMap => TaskRole::MapRoot,
        };
        let shard_total = match node.mode {
            DagNodeMode::Shard => node.shard_total.max(1),
            _ => 1,
        };

        if rerun_set.contains(&node.key) {
            insert_extra_task_row(
                &mut tx,
                exec_id,
                wf.namespace_id,
                node,
                None,
                task_role,
                0,
                shard_total,
                None,
                &node.executor_config,
                &node.params_json,
                TaskInstanceStatus::Blocked,
                now_ms,
            )
            .await?;
            continue;
        }

        let Some(orig_list) = orig_by_key.get(&node.key) else {
            insert_extra_task_row(
                &mut tx,
                exec_id,
                wf.namespace_id,
                node,
                None,
                task_role,
                0,
                shard_total,
                None,
                &node.executor_config,
                &node.params_json,
                TaskInstanceStatus::Blocked,
                now_ms,
            )
            .await?;
            continue;
        };

        let Some(orig_status) = compute_logical_node_status(orig_list) else {
            insert_extra_task_row(
                &mut tx,
                exec_id,
                wf.namespace_id,
                node,
                None,
                task_role,
                0,
                shard_total,
                None,
                &node.executor_config,
                &node.params_json,
                TaskInstanceStatus::Blocked,
                now_ms,
            )
            .await?;
            continue;
        };

        let entry = build_node_context_entry(node, orig_status, orig_list);
        set_node_context(&mut new_ctx, &node.key, entry.clone());

        let rep = orig_list
            .iter()
            .find(|t| t.parent_task_id.is_none() && t.shard_index == 0)
            .or_else(|| orig_list.first());
        let reused_output = match node.mode {
            DagNodeMode::DynamicMap | DagNodeMode::Shard | DagNodeMode::Broadcast => {
                entry.get("outputs").cloned()
            }
            DagNodeMode::Normal => rep.and_then(|t| t.output_json.clone()),
        };

        let reused_attempt_id = if orig_status == TaskInstanceStatus::Succeeded {
            if let Some(r) = rep {
                sqlx::query_scalar::<_, String>(
                    "SELECT id FROM task_attempts WHERE task_instance_id = ? AND status = 'succeeded' ORDER BY attempt_no DESC LIMIT 1",
                )
                .bind(r.id.to_string())
                .fetch_optional(&mut *tx)
                .await?
                .and_then(|s| Uuid::parse_str(&s).ok())
            } else {
                None
            }
        } else {
            None
        };

        let inserted_ti = insert_extra_task_row(
            &mut tx,
            exec_id,
            wf.namespace_id,
            node,
            None,
            task_role,
            0,
            shard_total,
            None,
            rep.map_or(&node.executor_config, |t| &t.executor_config),
            rep.map_or(&node.params_json, |t| &t.params_json),
            orig_status,
            now_ms,
        )
        .await?;

        let out_str = reused_output
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        sqlx::query(
            r#"
            UPDATE task_instances
            SET output_json = ?,
                error_code = ?,
                error_message = ?,
                reused_from_attempt_id = ?,
                finished_at = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(&out_str)
        .bind(rep.and_then(|t| t.error_code.as_deref()))
        .bind(rep.and_then(|t| t.error_message.as_deref()))
        .bind(reused_attempt_id.map(|id| id.to_string()))
        .bind(now_ms)
        .bind(now_ms)
        .bind(inserted_ti.id.to_string())
        .execute(&mut *tx)
        .await?;
    }

    let ctx_str = serde_json::to_string(&new_ctx)?;
    sqlx::query("UPDATE executions SET context_json = ?, updated_at = ? WHERE id = ?")
        .bind(&ctx_str)
        .bind(now_ms)
        .bind(exec_id.to_string())
        .execute(&mut *tx)
        .await?;

    evaluate_workflow_dag_tx(&mut tx, exec_id, false, now_ms).await?;
    finalize_workflow_execution_if_terminal_tx(&mut tx, &wf, exec_id, now_ms).await?;

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(exec_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = ? ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(exec_id.to_string())
    .fetch_all(&mut *tx)
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    tx.commit().await?;
    Ok((row_to_execution(&exec_row)?, tasks))
}
