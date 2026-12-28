//! PostgreSQL workflow CRUD, versioning, scheduling, and DAG fan-in / `dynamic_map` execution engine.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use schedar_core::{
    compute_rerun_nodes, dag_checksum, evaluate_edge_condition, render_template_value,
    resolve_template_path, AlertEventKind, ConcurrencyPolicy, DagDefinition, DagNode, DagNodeMode,
    DynamicMapEmptyPolicy, Execution, ExecutionStatus, RerunMode, TargetKind, TaskInstance,
    TaskInstanceStatus, TaskRole, TriggerKind, Workflow, WorkflowVersion, LEASE_TTL_SECS,
};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;
use super::events::notify_task_ready_tx;
use super::executions::cancel_execution_tx;
use super::rows::{
    row_to_execution, row_to_job, row_to_task_instance, row_to_worker, row_to_workflow,
    row_to_workflow_version,
};
use super::schedule::insert_job_execution_and_tasks;
use super::{map_pg_conflict, PostgresStore};
use crate::common::{
    apply_update_workflow, compute_execution_status, merge_json_params, parse_enum, tags_match,
    validate_create_workflow,
};
use crate::error::{StorageError, StorageResult};
use crate::traits::{
    CancelAffectedTask, CancelNotifyReason, ClaimedWorkflow, CreateWorkflow, FireScheduleResult,
    FireWorkflowScheduleRequest, RerunExecutionRequest, TriggerWorkflowRequest, UpdateWorkflow,
    WorkflowDetail, WorkflowFilter,
};

const NO_ELIGIBLE_WORKERS_MSG: &str = "no online workers matched broadcast target";

fn compute_logical_node_status(tasks: &[TaskInstance]) -> Option<TaskInstanceStatus> {
    if tasks.is_empty() {
        return None;
    }
    if tasks.iter().any(|t| !t.status.is_terminal()) {
        return None;
    }
    if tasks
        .iter()
        .any(|t| t.status == TaskInstanceStatus::Canceled)
    {
        Some(TaskInstanceStatus::Canceled)
    } else if tasks
        .iter()
        .any(|t| t.status == TaskInstanceStatus::TimedOut)
    {
        Some(TaskInstanceStatus::TimedOut)
    } else if tasks.iter().any(|t| t.status == TaskInstanceStatus::Failed) {
        Some(TaskInstanceStatus::Failed)
    } else if tasks
        .iter()
        .any(|t| t.status == TaskInstanceStatus::Succeeded)
    {
        Some(TaskInstanceStatus::Succeeded)
    } else {
        Some(TaskInstanceStatus::Skipped)
    }
}

fn build_node_context_entry(
    node: &DagNode,
    status: TaskInstanceStatus,
    tasks: &[TaskInstance],
) -> serde_json::Value {
    match node.mode {
        DagNodeMode::DynamicMap => {
            let mut subtasks: Vec<&TaskInstance> = tasks
                .iter()
                .filter(|t| t.task_role == TaskRole::MapSubtask)
                .collect();
            subtasks.sort_by_key(|t| t.shard_index);
            if subtasks.is_empty() {
                if status == TaskInstanceStatus::Skipped {
                    serde_json::json!({ "status": "skipped", "outputs": [], "output": [] })
                } else {
                    serde_json::json!({ "status": status.as_str(), "outputs": [], "output": null })
                }
            } else {
                let outputs: Vec<serde_json::Value> = subtasks
                    .into_iter()
                    .map(|t| t.output_json.clone().unwrap_or(serde_json::Value::Null))
                    .collect();
                serde_json::json!({ "status": status.as_str(), "outputs": outputs, "output": outputs })
            }
        }
        DagNodeMode::Shard | DagNodeMode::Broadcast => {
            let mut sorted: Vec<&TaskInstance> = tasks.iter().collect();
            sorted.sort_by_key(|t| t.shard_index);
            let outputs: Vec<serde_json::Value> = sorted
                .into_iter()
                .map(|t| t.output_json.clone().unwrap_or(serde_json::Value::Null))
                .collect();
            serde_json::json!({ "status": status.as_str(), "outputs": outputs, "output": outputs })
        }
        DagNodeMode::Normal => {
            let out = tasks
                .first()
                .and_then(|t| t.output_json.clone())
                .unwrap_or(serde_json::Value::Null);
            serde_json::json!({ "status": status.as_str(), "output": out })
        }
    }
}

async fn find_broadcast_workers(
    tx: &mut Transaction<'_, Postgres>,
    node: &DagNode,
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
    .bind(&node.target_group)
    .bind(freshness_secs)
    .fetch_all(&mut **tx)
    .await?;

    let mut matched = Vec::new();
    for row in rows {
        let worker = row_to_worker(&row)?;
        if worker.executors.contains(&node.executor_type)
            && tags_match(&node.target_tags, &worker.tags)
        {
            matched.push(worker.id);
        }
    }
    Ok(matched)
}

#[allow(clippy::too_many_arguments)]
async fn insert_extra_task_row(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    namespace_id: Uuid,
    node: &DagNode,
    parent_task_id: Option<Uuid>,
    task_role: TaskRole,
    shard_index: i32,
    shard_total: i32,
    pinned_worker_id: Option<Uuid>,
    executor_config: &serde_json::Value,
    params_json: &serde_json::Value,
    status: TaskInstanceStatus,
) -> StorageResult<TaskInstance> {
    let task_id = Uuid::now_v7();
    let row = sqlx::query(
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
            $1, $2, $3, $4, $5, NULL,
            $6, $7, $8, $9,
            $10, $11, $12, $13,
            $14, $15, $16, $17,
            $18, 0, $19, $20, $21,
            $22, NOW()
        )
        RETURNING *
        "#,
    )
    .bind(task_id)
    .bind(execution_id)
    .bind(namespace_id)
    .bind(&node.key)
    .bind(parent_task_id)
    .bind(task_role.as_str())
    .bind(shard_index)
    .bind(shard_total)
    .bind(pinned_worker_id)
    .bind(node.executor_type.as_str())
    .bind(executor_config)
    .bind(params_json)
    .bind(&node.secret_refs)
    .bind(&node.target_group)
    .bind(&node.target_tags)
    .bind(node.priority)
    .bind(node.timeout_ms)
    .bind(status.as_str())
    .bind(node.max_attempts)
    .bind(node.retry_backoff_ms)
    .bind(node.retry_backoff_factor)
    .bind(node.retry_max_backoff_ms)
    .fetch_one(&mut **tx)
    .await?;

    row_to_task_instance(&row)
}

async fn mark_placeholder_failed(
    tx: &mut Transaction<'_, Postgres>,
    placeholder: &mut TaskInstance,
    error_code: &str,
    error_message: &str,
) -> StorageResult<()> {
    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'failed',
            error_code = $1,
            error_message = $2,
            finished_at = NOW(),
            updated_at = NOW()
        WHERE id = $3
        "#,
    )
    .bind(error_code)
    .bind(error_message)
    .bind(placeholder.id)
    .execute(&mut **tx)
    .await?;
    placeholder.status = TaskInstanceStatus::Failed;
    placeholder.error_code = Some(error_code.to_string());
    placeholder.error_message = Some(error_message.to_string());
    placeholder.finished_at = Some(Utc::now());
    Ok(())
}

async fn mark_placeholder_skipped(
    tx: &mut Transaction<'_, Postgres>,
    placeholder: &mut TaskInstance,
    output_json: Option<serde_json::Value>,
) -> StorageResult<()> {
    sqlx::query(
        r#"
        UPDATE task_instances
        SET status = 'skipped',
            output_json = $1,
            finished_at = NOW(),
            updated_at = NOW()
        WHERE id = $2
        "#,
    )
    .bind(&output_json)
    .bind(placeholder.id)
    .execute(&mut **tx)
    .await?;
    placeholder.status = TaskInstanceStatus::Skipped;
    placeholder.output_json = output_json;
    placeholder.finished_at = Some(Utc::now());
    Ok(())
}

fn ensure_context_object(
    raw_ctx: serde_json::Value,
    params_json: &serde_json::Value,
) -> serde_json::Value {
    let mut obj = match raw_ctx {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    obj.entry("params".to_string())
        .or_insert_with(|| params_json.clone());
    if !matches!(obj.get("nodes"), Some(serde_json::Value::Object(_))) {
        obj.insert(
            "nodes".to_string(),
            serde_json::Value::Object(serde_json::Map::new()),
        );
    }
    serde_json::Value::Object(obj)
}

fn set_node_context(ctx: &mut serde_json::Value, node_key: &str, entry: serde_json::Value) -> bool {
    let Some(nodes) = ctx
        .as_object_mut()
        .and_then(|o| o.get_mut("nodes"))
        .and_then(|n| n.as_object_mut())
    else {
        return false;
    };
    if nodes.get(node_key) == Some(&entry) {
        return false;
    }
    nodes.insert(node_key.to_string(), entry);
    true
}

/// Evaluates workflow DAG transitions, `dynamic_map` sliding concurrency windows,
/// template rendering, edge expressions, and `skipped` cascades.
/// Returns the number of newly activated (`ready`) task instances.
pub(super) async fn evaluate_workflow_dag_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_id: Uuid,
    cancel_requested: bool,
) -> StorageResult<usize> {
    if cancel_requested {
        return Ok(0);
    }

    let exec_row = sqlx::query(
        "SELECT namespace_id, target_id, workflow_version, status, params_json, context_json FROM executions WHERE id = $1",
    )
    .bind(execution_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "execution",
        id: execution_id.to_string(),
    })?;

    let status: ExecutionStatus = parse_enum("executions.status", exec_row.try_get("status")?)?;
    if status.is_terminal() {
        return Ok(0);
    }
    let Some(workflow_version) = exec_row.try_get::<Option<i32>, _>("workflow_version")? else {
        return Ok(0);
    };
    let namespace_id: Uuid = exec_row.try_get("namespace_id")?;
    let workflow_id: Uuid = exec_row.try_get("target_id")?;
    let params_json: serde_json::Value = exec_row.try_get("params_json")?;
    let raw_ctx: serde_json::Value = exec_row.try_get("context_json")?;
    let mut ctx = ensure_context_object(raw_ctx, &params_json);

    let dag_val: serde_json::Value = sqlx::query_scalar(
        "SELECT dag_json FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(workflow_id)
    .bind(workflow_version)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow_version",
        id: format!("{workflow_id}@v{workflow_version}"),
    })?;
    let dag: DagDefinition = serde_json::from_value(dag_val)
        .map_err(|e| StorageError::Internal(format!("invalid workflow DAG JSON: {e}")))?;

    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY shard_index ASC, created_at ASC",
    )
    .bind(execution_id)
    .fetch_all(&mut **tx)
    .await?;

    let mut tasks_by_key: HashMap<String, Vec<TaskInstance>> = HashMap::new();
    for row in task_rows {
        let task = row_to_task_instance(&row)?;
        tasks_by_key
            .entry(task.node_key.clone())
            .or_default()
            .push(task);
    }

    let mut incoming: HashMap<&str, Vec<&schedar_core::DagEdge>> = HashMap::new();
    for edge in &dag.edges {
        incoming.entry(edge.to.as_str()).or_default().push(edge);
    }

    let mut activated = 0usize;
    let mut ctx_dirty = false;
    let mut ready_groups = HashSet::new();

    // Phase A: promote dynamic_map sliding concurrency windows & record terminal node outputs.
    for node in &dag.nodes {
        if node.mode == DagNodeMode::DynamicMap {
            if let Some(cfg) = node.map_config.as_ref() {
                let max_conc = cfg.max_concurrency.max(1) as usize;
                if let Some(node_tasks) = tasks_by_key.get_mut(&node.key) {
                    let active_count = node_tasks
                        .iter()
                        .filter(|t| {
                            t.task_role == TaskRole::MapSubtask
                                && matches!(
                                    t.status,
                                    TaskInstanceStatus::Ready
                                        | TaskInstanceStatus::Dispatched
                                        | TaskInstanceStatus::Running
                                        | TaskInstanceStatus::RetryWait
                                )
                        })
                        .count();
                    if active_count < max_conc {
                        let mut to_promote = max_conc - active_count;
                        for t in node_tasks.iter_mut() {
                            if to_promote == 0 {
                                break;
                            }
                            if t.task_role == TaskRole::MapSubtask
                                && t.status == TaskInstanceStatus::Blocked
                            {
                                sqlx::query(
                                    "UPDATE task_instances SET status = 'ready', ready_at = NOW(), updated_at = NOW() WHERE id = $1",
                                )
                                .bind(t.id)
                                .execute(&mut **tx)
                                .await?;
                                t.status = TaskInstanceStatus::Ready;
                                ready_groups.insert(node.target_group.clone());
                                activated += 1;
                                to_promote -= 1;
                            }
                        }
                    }
                }
            }
        }

        if let Some(node_tasks) = tasks_by_key.get(&node.key) {
            if let Some(node_status) = compute_logical_node_status(node_tasks) {
                let entry = build_node_context_entry(node, node_status, node_tasks);
                if set_node_context(&mut ctx, &node.key, entry) {
                    ctx_dirty = true;
                }
            }
        }
    }

    // Phase B: fixed-point downstream node activation and `skipped` cascade.
    loop {
        let mut changed = false;

        for node in &dag.nodes {
            let placeholder_idx = tasks_by_key.get(&node.key).and_then(|list| {
                list.iter()
                    .position(|t| t.parent_task_id.is_none() && t.shard_index == 0)
            });
            let Some(p_idx) = placeholder_idx else {
                continue;
            };
            let is_blocked = tasks_by_key
                .get(&node.key)
                .is_some_and(|list| list[p_idx].status == TaskInstanceStatus::Blocked);
            if !is_blocked {
                continue;
            }

            let in_edges = incoming.get(node.key.as_str());
            let mut all_terminal = true;
            let mut any_false = false;

            if let Some(edges) = in_edges {
                for edge in edges {
                    let up_status = tasks_by_key
                        .get(&edge.from)
                        .and_then(|list| compute_logical_node_status(list));
                    let Some(st) = up_status else {
                        all_terminal = false;
                        continue;
                    };
                    let satisfied = evaluate_edge_condition(edge, st, &ctx)
                        .map_err(|e| StorageError::InvalidArgument(e.to_string()))?;
                    if !satisfied {
                        any_false = true;
                    }
                }
            }

            if any_false {
                if let Some(list) = tasks_by_key.get_mut(&node.key) {
                    mark_placeholder_skipped(tx, &mut list[p_idx], None).await?;
                    let entry = build_node_context_entry(node, TaskInstanceStatus::Skipped, list);
                    if set_node_context(&mut ctx, &node.key, entry) {
                        ctx_dirty = true;
                    }
                    changed = true;
                }
                continue;
            }

            if !all_terminal {
                continue;
            }

            let rendered_cfg = render_template_value(&node.executor_config, &ctx);
            let rendered_params = render_template_value(&node.params_json, &ctx);

            match node.mode {
                DagNodeMode::Normal => {
                    if let Some(list) = tasks_by_key.get_mut(&node.key) {
                        let p = &mut list[p_idx];
                        sqlx::query(
                            r#"
                            UPDATE task_instances
                            SET status = 'ready',
                                executor_config = $1,
                                params_json = $2,
                                ready_at = NOW(),
                                updated_at = NOW()
                            WHERE id = $3
                            "#,
                        )
                        .bind(&rendered_cfg)
                        .bind(&rendered_params)
                        .bind(p.id)
                        .execute(&mut **tx)
                        .await?;
                        p.status = TaskInstanceStatus::Ready;
                        p.executor_config = rendered_cfg;
                        p.params_json = rendered_params;
                        ready_groups.insert(node.target_group.clone());
                        activated += 1;
                    }
                }
                DagNodeMode::Shard => {
                    let total = node.shard_total.max(1);
                    if let Some(list) = tasks_by_key.get_mut(&node.key) {
                        let p = &mut list[p_idx];
                        sqlx::query(
                            r#"
                            UPDATE task_instances
                            SET status = 'ready',
                                shard_total = $1,
                                executor_config = $2,
                                params_json = $3,
                                ready_at = NOW(),
                                updated_at = NOW()
                            WHERE id = $4
                            "#,
                        )
                        .bind(total)
                        .bind(&rendered_cfg)
                        .bind(&rendered_params)
                        .bind(p.id)
                        .execute(&mut **tx)
                        .await?;
                        p.status = TaskInstanceStatus::Ready;
                        p.shard_total = total;
                        p.executor_config = rendered_cfg.clone();
                        p.params_json = rendered_params.clone();
                        ready_groups.insert(node.target_group.clone());
                        activated += 1;

                        for idx in 1..total {
                            let extra = insert_extra_task_row(
                                tx,
                                execution_id,
                                namespace_id,
                                node,
                                None,
                                TaskRole::Shard,
                                idx,
                                total,
                                None,
                                &rendered_cfg,
                                &rendered_params,
                                TaskInstanceStatus::Ready,
                            )
                            .await?;
                            list.push(extra);
                            activated += 1;
                        }
                    }
                }
                DagNodeMode::Broadcast => {
                    let workers = find_broadcast_workers(tx, node).await?;
                    if let Some(list) = tasks_by_key.get_mut(&node.key) {
                        if workers.is_empty() {
                            mark_placeholder_failed(
                                tx,
                                &mut list[p_idx],
                                "NO_ELIGIBLE_WORKERS",
                                NO_ELIGIBLE_WORKERS_MSG,
                            )
                            .await?;
                            let entry =
                                build_node_context_entry(node, TaskInstanceStatus::Failed, list);
                            if set_node_context(&mut ctx, &node.key, entry) {
                                ctx_dirty = true;
                            }
                        } else {
                            let total = workers.len() as i32;
                            let first_worker = workers[0];
                            let p = &mut list[p_idx];
                            sqlx::query(
                                r#"
                                UPDATE task_instances
                                SET status = 'ready',
                                    shard_total = $1,
                                    pinned_worker_id = $2,
                                    executor_config = $3,
                                    params_json = $4,
                                    ready_at = NOW(),
                                    updated_at = NOW()
                                WHERE id = $5
                                "#,
                            )
                            .bind(total)
                            .bind(first_worker)
                            .bind(&rendered_cfg)
                            .bind(&rendered_params)
                            .bind(p.id)
                            .execute(&mut **tx)
                            .await?;
                            p.status = TaskInstanceStatus::Ready;
                            p.shard_total = total;
                            p.pinned_worker_id = Some(first_worker);
                            p.executor_config = rendered_cfg.clone();
                            p.params_json = rendered_params.clone();
                            ready_groups.insert(node.target_group.clone());
                            activated += 1;

                            for (idx, worker_id) in workers.into_iter().enumerate().skip(1) {
                                let extra = insert_extra_task_row(
                                    tx,
                                    execution_id,
                                    namespace_id,
                                    node,
                                    None,
                                    TaskRole::Broadcast,
                                    idx as i32,
                                    total,
                                    Some(worker_id),
                                    &rendered_cfg,
                                    &rendered_params,
                                    TaskInstanceStatus::Ready,
                                )
                                .await?;
                                list.push(extra);
                                activated += 1;
                            }
                        }
                    }
                }
                DagNodeMode::DynamicMap => {
                    let cfg = node.map_config.as_ref().ok_or_else(|| {
                        StorageError::Internal(format!(
                            "dynamic_map node `{}` missing map_config",
                            node.key
                        ))
                    })?;
                    let items_opt = resolve_template_path(&ctx, &cfg.map_from)
                        .and_then(|v| v.as_array())
                        .cloned();

                    if let Some(list) = tasks_by_key.get_mut(&node.key) {
                        match items_opt {
                            None => {
                                let msg = format!(
                                    "dynamic_map source `{}` did not resolve to a JSON array",
                                    cfg.map_from
                                );
                                mark_placeholder_failed(
                                    tx,
                                    &mut list[p_idx],
                                    "INVALID_MAP_SOURCE",
                                    &msg,
                                )
                                .await?;
                                let entry = build_node_context_entry(
                                    node,
                                    TaskInstanceStatus::Failed,
                                    list,
                                );
                                if set_node_context(&mut ctx, &node.key, entry) {
                                    ctx_dirty = true;
                                }
                            }
                            Some(items) if items.len() > cfg.max_items as usize => {
                                let msg = format!(
                                    "dynamic_map source `{}` resolved to {} items, exceeding max_items {}",
                                    cfg.map_from,
                                    items.len(),
                                    cfg.max_items
                                );
                                mark_placeholder_failed(
                                    tx,
                                    &mut list[p_idx],
                                    "MAP_LIMIT_EXCEEDED",
                                    &msg,
                                )
                                .await?;
                                let entry = build_node_context_entry(
                                    node,
                                    TaskInstanceStatus::Failed,
                                    list,
                                );
                                if set_node_context(&mut ctx, &node.key, entry) {
                                    ctx_dirty = true;
                                }
                            }
                            Some(items) if items.is_empty() => match cfg.empty_policy {
                                DynamicMapEmptyPolicy::Skip => {
                                    mark_placeholder_skipped(
                                        tx,
                                        &mut list[p_idx],
                                        Some(serde_json::json!([])),
                                    )
                                    .await?;
                                    let entry = build_node_context_entry(
                                        node,
                                        TaskInstanceStatus::Skipped,
                                        list,
                                    );
                                    if set_node_context(&mut ctx, &node.key, entry) {
                                        ctx_dirty = true;
                                    }
                                }
                                DynamicMapEmptyPolicy::Fail => {
                                    let msg = format!(
                                        "dynamic_map source `{}` resolved to an empty array",
                                        cfg.map_from
                                    );
                                    mark_placeholder_failed(
                                        tx,
                                        &mut list[p_idx],
                                        "EMPTY_MAP_SOURCE",
                                        &msg,
                                    )
                                    .await?;
                                    let entry = build_node_context_entry(
                                        node,
                                        TaskInstanceStatus::Failed,
                                        list,
                                    );
                                    if set_node_context(&mut ctx, &node.key, entry) {
                                        ctx_dirty = true;
                                    }
                                }
                            },
                            Some(items) => {
                                let total = items.len() as i32;
                                let root_id = list[p_idx].id;
                                let root_out = serde_json::json!({ "item_count": total });
                                sqlx::query(
                                    r#"
                                    UPDATE task_instances
                                    SET status = 'succeeded',
                                        shard_total = $1,
                                        output_json = $2,
                                        finished_at = NOW(),
                                        updated_at = NOW()
                                    WHERE id = $3
                                    "#,
                                )
                                .bind(total)
                                .bind(&root_out)
                                .bind(root_id)
                                .execute(&mut **tx)
                                .await?;
                                list[p_idx].status = TaskInstanceStatus::Succeeded;
                                list[p_idx].shard_total = total;
                                list[p_idx].output_json = Some(root_out);

                                let max_conc = cfg.max_concurrency.max(1);
                                for (idx, item) in items.iter().enumerate() {
                                    let mut item_ctx = ctx.clone();
                                    if let Some(map) = item_ctx.as_object_mut() {
                                        map.insert("item".to_string(), item.clone());
                                        map.insert(
                                            "item_index".to_string(),
                                            serde_json::json!(idx),
                                        );
                                    }
                                    let item_cfg =
                                        render_template_value(&node.executor_config, &item_ctx);
                                    let item_params =
                                        render_template_value(&node.params_json, &item_ctx);
                                    let st = if (idx as i32) < max_conc {
                                        ready_groups.insert(node.target_group.clone());
                                        activated += 1;
                                        TaskInstanceStatus::Ready
                                    } else {
                                        TaskInstanceStatus::Blocked
                                    };
                                    let child = insert_extra_task_row(
                                        tx,
                                        execution_id,
                                        namespace_id,
                                        node,
                                        Some(root_id),
                                        TaskRole::MapSubtask,
                                        idx as i32,
                                        total,
                                        None,
                                        &item_cfg,
                                        &item_params,
                                        st,
                                    )
                                    .await?;
                                    list.push(child);
                                }
                            }
                        }
                    }
                }
            }

            changed = true;
        }

        if !changed {
            break;
        }
    }

    if ctx_dirty {
        sqlx::query("UPDATE executions SET context_json = $1, updated_at = NOW() WHERE id = $2")
            .bind(&ctx)
            .bind(execution_id)
            .execute(&mut **tx)
            .await?;
    }

    for group in ready_groups {
        notify_task_ready_tx(tx, &group).await?;
    }

    Ok(activated)
}

async fn finalize_workflow_execution_if_terminal_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow: &Workflow,
    execution_id: Uuid,
) -> StorageResult<ExecutionStatus> {
    let task_rows = sqlx::query("SELECT status FROM task_instances WHERE execution_id = $1")
        .bind(execution_id)
        .fetch_all(&mut **tx)
        .await?;
    let mut statuses = Vec::with_capacity(task_rows.len());
    for row in task_rows {
        statuses.push(parse_enum("task_instances.status", row.try_get("status")?)?);
    }

    let next_status = compute_execution_status(ExecutionStatus::Pending, false, &statuses);
    if next_status != ExecutionStatus::Pending {
        let finished_at = if next_status.is_terminal() {
            Some(Utc::now())
        } else {
            None
        };
        let err_msg = if next_status == ExecutionStatus::Failed {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT error_message FROM task_instances WHERE execution_id = $1 AND status = 'failed' LIMIT 1",
            )
            .bind(execution_id)
            .fetch_optional(&mut **tx)
            .await?
            .flatten()
        } else {
            None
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
        .bind(next_status.as_str())
        .bind(finished_at)
        .bind(&err_msg)
        .bind(execution_id)
        .execute(&mut **tx)
        .await?;

        let alert_event = match next_status {
            ExecutionStatus::Failed => Some(AlertEventKind::ExecutionFailed),
            ExecutionStatus::TimedOut => Some(AlertEventKind::ExecutionTimedOut),
            _ => None,
        };
        if let Some(ev) = alert_event {
            enqueue_alerts_tx(
                tx,
                workflow.namespace_id,
                ev,
                execution_id,
                None,
                TargetKind::Workflow,
                workflow.id,
                next_status.as_str(),
                None,
                None,
                err_msg.as_deref(),
            )
            .await?;
        }
    }
    Ok(next_status)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn insert_workflow_execution_and_tasks(
    tx: &mut Transaction<'_, Postgres>,
    workflow: &Workflow,
    dag: &DagDefinition,
    trigger_kind: TriggerKind,
    scheduled_time: Option<DateTime<Utc>>,
    params_json: serde_json::Value,
    traceparent: Option<String>,
    is_queued: bool,
    parent_execution_id: Option<Uuid>,
    backfill_id: Option<Uuid>,
) -> StorageResult<Option<(Execution, Vec<TaskInstance>)>> {
    let exec_id = Uuid::now_v7();
    let init_ctx = serde_json::json!({ "params": params_json, "nodes": {} });

    let Some(_) = sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            backfill_id, trigger_kind, scheduled_time, status, params_json, context_json,
            timeout_ms, traceparent
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULL, $13)
        ON CONFLICT (target_kind, target_id, scheduled_time)
            WHERE trigger_kind = 'schedule'
        DO NOTHING
        RETURNING id
        "#,
    )
    .bind(exec_id)
    .bind(workflow.namespace_id)
    .bind(TargetKind::Workflow.as_str())
    .bind(workflow.id)
    .bind(workflow.active_version)
    .bind(parent_execution_id)
    .bind(backfill_id)
    .bind(trigger_kind.as_str())
    .bind(scheduled_time)
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&params_json)
    .bind(&init_ctx)
    .bind(&traceparent)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };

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
        insert_extra_task_row(
            tx,
            exec_id,
            workflow.namespace_id,
            node,
            None,
            task_role,
            0,
            shard_total,
            None,
            &node.executor_config,
            &node.params_json,
            TaskInstanceStatus::Blocked,
        )
        .await?;
    }

    if !is_queued {
        evaluate_workflow_dag_tx(tx, exec_id, false).await?;
        finalize_workflow_execution_if_terminal_tx(tx, workflow, exec_id).await?;
    }

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(exec_id)
        .fetch_one(&mut **tx)
        .await?;
    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(exec_id)
    .fetch_all(&mut **tx)
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    Ok(Some((row_to_execution(&exec_row)?, tasks)))
}

pub(super) async fn promote_next_queued_workflow_execution_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: Uuid,
) -> StorageResult<Option<Uuid>> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 1))")
        .bind(workflow_id.to_string())
        .execute(&mut **tx)
        .await?;

    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .fetch_optional(&mut **tx)
        .await?
    else {
        return Ok(None);
    };
    let wf = row_to_workflow(&wf_row)?;
    if wf.concurrency_policy != ConcurrencyPolicy::Queue {
        return Ok(None);
    }

    let mut promoted_first = None;
    loop {
        let has_active: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM executions e
                WHERE e.target_kind = 'workflow'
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
        .bind(workflow_id)
        .fetch_one(&mut **tx)
        .await?;

        if has_active {
            break;
        }

        let Some(next_exec_id) = sqlx::query_scalar::<_, Uuid>(
            r#"
            SELECT e.id
            FROM executions e
            WHERE e.target_kind = 'workflow'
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
        .bind(workflow_id)
        .fetch_optional(&mut **tx)
        .await?
        else {
            break;
        };

        if promoted_first.is_none() {
            promoted_first = Some(next_exec_id);
        }
        evaluate_workflow_dag_tx(tx, next_exec_id, false).await?;
        let st = finalize_workflow_execution_if_terminal_tx(tx, &wf, next_exec_id).await?;
        if !st.is_terminal() {
            break;
        }
    }

    Ok(promoted_first)
}

async fn update_workflow_after_fire(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: Uuid,
    next_enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
    update_last_fired: bool,
) -> StorageResult<()> {
    if update_last_fired {
        sqlx::query(
            r#"
            UPDATE workflows
            SET enabled = $1, next_fire_at = $2, last_fired_at = NOW(),
                claim_owner = NULL, claim_until = NULL, updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(next_enabled)
        .bind(next_fire_at)
        .bind(workflow_id)
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            UPDATE workflows
            SET enabled = $1, next_fire_at = $2,
                claim_owner = NULL, claim_until = NULL, updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(next_enabled)
        .bind(next_fire_at)
        .bind(workflow_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub(super) async fn load_active_dag_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow: &Workflow,
) -> StorageResult<DagDefinition> {
    let dag_val: serde_json::Value = sqlx::query_scalar(
        "SELECT dag_json FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(workflow.id)
    .bind(workflow.active_version)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow_version",
        id: format!("{}@v{}", workflow.id, workflow.active_version),
    })?;
    serde_json::from_value(dag_val)
        .map_err(|e| StorageError::Internal(format!("invalid workflow DAG JSON: {e}")))
}

// ============================================================================
// Public Storage Methods
// ============================================================================

pub(super) async fn create_workflow(
    store: &PostgresStore,
    req: CreateWorkflow,
) -> StorageResult<WorkflowDetail> {
    validate_create_workflow(&req)?;
    let wf_id = Uuid::now_v7();
    let ver_id = Uuid::now_v7();
    let checksum = dag_checksum(&req.dag);
    let dag_val = serde_json::to_value(&req.dag)?;
    let created_by = if req.created_by.trim().is_empty() {
        "system"
    } else {
        req.created_by.trim()
    };

    let mut tx = store.pool().begin().await?;
    let wf_row = sqlx::query(
        r#"
        INSERT INTO workflows (
            id, namespace_id, name, description, enabled, active_version,
            schedule_kind, cron_expr, timezone, run_at, next_fire_at,
            misfire_policy, misfire_grace_ms, max_misfire_catchup, concurrency_policy
        )
        VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $8, $9, $10, $11, $12, $13, $14)
        RETURNING *
        "#,
    )
    .bind(wf_id)
    .bind(req.namespace_id)
    .bind(req.name.trim())
    .bind(&req.description)
    .bind(req.enabled)
    .bind(req.schedule_kind.as_str())
    .bind(&req.cron_expr)
    .bind(&req.timezone)
    .bind(req.run_at)
    .bind(req.next_fire_at)
    .bind(req.misfire_policy.as_str())
    .bind(req.misfire_grace_ms)
    .bind(req.max_misfire_catchup)
    .bind(req.concurrency_policy.as_str())
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| map_pg_conflict(e, "workflow already exists"))?;

    let ver_row = sqlx::query(
        r#"
        INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by)
        VALUES ($1, $2, 1, $3, $4, $5)
        RETURNING *
        "#,
    )
    .bind(ver_id)
    .bind(wf_id)
    .bind(&dag_val)
    .bind(&checksum)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(WorkflowDetail {
        workflow: row_to_workflow(&wf_row)?,
        active_version: row_to_workflow_version(&ver_row)?,
    })
}

pub(super) async fn get_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<Option<WorkflowDetail>> {
    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .fetch_optional(store.pool())
        .await?
    else {
        return Ok(None);
    };
    let workflow = row_to_workflow(&wf_row)?;
    let ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 AND version = $2")
            .bind(workflow_id)
            .bind(workflow.active_version)
            .fetch_one(store.pool())
            .await?;
    Ok(Some(WorkflowDetail {
        workflow,
        active_version: row_to_workflow_version(&ver_row)?,
    }))
}

pub(super) async fn list_workflows(
    store: &PostgresStore,
    filter: WorkflowFilter,
) -> StorageResult<Vec<Workflow>> {
    let limit = filter.limit.unwrap_or(50).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let name_like = filter.name_contains.map(|s| format!("%{s}%"));

    let rows = sqlx::query(
        r#"
        SELECT * FROM workflows
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::boolean IS NULL OR enabled = $2)
          AND ($3::text IS NULL OR name ILIKE $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(filter.enabled)
    .bind(&name_like)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_workflow).collect()
}

pub(super) async fn list_workflow_versions(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<Vec<WorkflowVersion>> {
    let rows =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 ORDER BY version DESC")
            .bind(workflow_id)
            .fetch_all(store.pool())
            .await?;
    rows.iter().map(row_to_workflow_version).collect()
}

pub(super) async fn update_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
    req: UpdateWorkflow,
) -> StorageResult<WorkflowDetail> {
    let mut tx = store.pool().begin().await?;
    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = $1 FOR UPDATE")
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: workflow_id.to_string(),
        })?;
    let mut wf = row_to_workflow(&wf_row)?;
    apply_update_workflow(&mut wf, &req)?;

    let cur_ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 AND version = $2")
            .bind(workflow_id)
            .bind(wf.active_version)
            .fetch_one(&mut *tx)
            .await?;
    let mut active_version = row_to_workflow_version(&cur_ver_row)?;

    if let Some(new_dag) = req.dag {
        let new_checksum = dag_checksum(&new_dag);
        let new_dag_val = serde_json::to_value(&new_dag)?;
        if new_checksum != active_version.checksum {
            let next_version = wf.active_version + 1;
            let ver_id = Uuid::now_v7();
            let updated_by = req
                .updated_by
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("system");

            let ver_row = sqlx::query(
                r#"
                INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by)
                VALUES ($1, $2, $3, $4, $5, $6)
                RETURNING *
                "#,
            )
            .bind(ver_id)
            .bind(workflow_id)
            .bind(next_version)
            .bind(&new_dag_val)
            .bind(&new_checksum)
            .bind(updated_by)
            .fetch_one(&mut *tx)
            .await?;
            wf.active_version = next_version;
            active_version = row_to_workflow_version(&ver_row)?;
        } else {
            sqlx::query("UPDATE workflow_versions SET dag_json = $1 WHERE id = $2")
                .bind(&new_dag_val)
                .bind(active_version.id)
                .execute(&mut *tx)
                .await?;
            active_version.dag_json = new_dag_val;
        }
    }

    let updated_row = sqlx::query(
        r#"
        UPDATE workflows
        SET description = $1, enabled = $2, active_version = $3,
            schedule_kind = $4, cron_expr = $5, timezone = $6, run_at = $7, next_fire_at = $8,
            misfire_policy = $9, misfire_grace_ms = $10, max_misfire_catchup = $11, concurrency_policy = $12,
            updated_at = NOW()
        WHERE id = $13
        RETURNING *
        "#,
    )
    .bind(&wf.description)
    .bind(wf.enabled)
    .bind(wf.active_version)
    .bind(wf.schedule_kind.as_str())
    .bind(&wf.cron_expr)
    .bind(&wf.timezone)
    .bind(wf.run_at)
    .bind(wf.next_fire_at)
    .bind(wf.misfire_policy.as_str())
    .bind(wf.misfire_grace_ms)
    .bind(wf.max_misfire_catchup)
    .bind(wf.concurrency_policy.as_str())
    .bind(workflow_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(WorkflowDetail {
        workflow: row_to_workflow(&updated_row)?,
        active_version,
    })
}

pub(super) async fn delete_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn set_workflow_enabled(
    store: &PostgresStore,
    workflow_id: Uuid,
    enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
) -> StorageResult<Workflow> {
    let row = sqlx::query(
        r#"
        UPDATE workflows
        SET enabled = $1, next_fire_at = $2, claim_owner = NULL, claim_until = NULL, updated_at = NOW()
        WHERE id = $3
        RETURNING *
        "#,
    )
    .bind(enabled)
    .bind(next_fire_at)
    .bind(workflow_id)
    .fetch_optional(store.pool())
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow",
        id: workflow_id.to_string(),
    })?;
    row_to_workflow(&row)
}

pub(super) async fn claim_due_workflows(
    store: &PostgresStore,
    scheduler_id: &str,
    prefetch_window_secs: i64,
    claim_ttl_secs: i64,
    limit: i64,
) -> StorageResult<Vec<ClaimedWorkflow>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        WITH candidates AS (
            SELECT id
            FROM workflows
            WHERE enabled = TRUE
              AND schedule_kind IN ('cron', 'once')
              AND next_fire_at IS NOT NULL
              AND next_fire_at <= NOW() + make_interval(secs => $1)
              AND (claim_until IS NULL OR claim_until < NOW())
            ORDER BY next_fire_at ASC
            LIMIT $2
            FOR UPDATE SKIP LOCKED
        )
        UPDATE workflows w
        SET claim_owner = $3,
            claim_until = NOW() + make_interval(secs => $4),
            updated_at  = NOW()
        FROM candidates c
        WHERE w.id = c.id
        RETURNING w.id, w.namespace_id, w.schedule_kind, w.cron_expr, w.timezone,
                  w.next_fire_at, w.misfire_policy, w.misfire_grace_ms,
                  w.max_misfire_catchup, w.concurrency_policy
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
        out.push(ClaimedWorkflow {
            id: row.try_get("id")?,
            namespace_id: row.try_get("namespace_id")?,
            schedule_kind: parse_enum("workflows.schedule_kind", row.try_get("schedule_kind")?)?,
            cron_expr: row.try_get("cron_expr")?,
            timezone: row.try_get("timezone")?,
            next_fire_at: row.try_get("next_fire_at")?,
            misfire_policy: parse_enum("workflows.misfire_policy", row.try_get("misfire_policy")?)?,
            misfire_grace_ms: row.try_get("misfire_grace_ms")?,
            max_misfire_catchup: row.try_get("max_misfire_catchup")?,
            concurrency_policy: parse_enum(
                "workflows.concurrency_policy",
                row.try_get("concurrency_policy")?,
            )?,
        });
    }
    Ok(out)
}

pub(super) async fn fire_workflow_schedule(
    store: &PostgresStore,
    req: FireWorkflowScheduleRequest,
) -> StorageResult<FireScheduleResult> {
    let mut tx = store.pool().begin().await?;
    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1 FOR UPDATE")
        .bind(req.workflow_id)
        .fetch_optional(&mut *tx)
        .await?
    else {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    };
    let wf = row_to_workflow(&wf_row)?;

    if !wf.enabled {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    }
    let Some(current_next) = wf.next_fire_at else {
        tx.commit().await?;
        return Ok(FireScheduleResult::NotDueOrDisabled);
    };
    if current_next.timestamp_millis() != req.expected_next_fire_at.timestamp_millis() {
        tx.commit().await?;
        return Ok(FireScheduleResult::StaleNextFireAt);
    }

    let (next_enabled, next_fire_at) = if req.disable_workflow {
        (false, None)
    } else {
        (wf.enabled, req.new_next_fire_at)
    };

    if req.scheduled_times.is_empty() {
        update_workflow_after_fire(&mut tx, wf.id, next_enabled, next_fire_at, false).await?;
        tx.commit().await?;
        return Ok(FireScheduleResult::SkippedMisfire { next_fire_at });
    }

    let dag = load_active_dag_tx(&mut tx, &wf).await?;
    let mut executions = Vec::new();
    let mut tasks = Vec::new();
    let mut canceled_attempts: Vec<CancelAffectedTask> = Vec::new();

    match wf.concurrency_policy {
        ConcurrencyPolicy::Allow => {
            for ts in req.scheduled_times {
                if let Some((exec, mut created_tasks)) = insert_workflow_execution_and_tasks(
                    &mut tx,
                    &wf,
                    &dag,
                    TriggerKind::Schedule,
                    Some(ts),
                    serde_json::json!({}),
                    req.traceparent.clone(),
                    false,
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
                    WHERE target_kind = 'workflow'
                      AND target_id = $1
                      AND status IN ('pending', 'running', 'canceling')
                )
                "#,
            )
            .bind(wf.id)
            .fetch_one(&mut *tx)
            .await?;

            if has_active {
                update_workflow_after_fire(&mut tx, wf.id, next_enabled, next_fire_at, true)
                    .await?;
                tx.commit().await?;
                return Ok(FireScheduleResult::SkippedConcurrency { next_fire_at });
            }

            if let Some(&first_ts) = req.scheduled_times.first() {
                if let Some((exec, mut created_tasks)) = insert_workflow_execution_and_tasks(
                    &mut tx,
                    &wf,
                    &dag,
                    TriggerKind::Schedule,
                    Some(first_ts),
                    serde_json::json!({}),
                    req.traceparent.clone(),
                    false,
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
                WHERE target_kind = 'workflow'
                  AND target_id = $1
                  AND status IN ('pending', 'running', 'canceling')
                ORDER BY created_at ASC
                "#,
            )
            .bind(wf.id)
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
                if let Some((exec, mut created_tasks)) = insert_workflow_execution_and_tasks(
                    &mut tx,
                    &wf,
                    &dag,
                    TriggerKind::Schedule,
                    Some(latest_ts),
                    serde_json::json!({}),
                    req.traceparent.clone(),
                    false,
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
                    WHERE target_kind = 'workflow'
                      AND target_id = $1
                      AND status IN ('pending', 'running', 'canceling')
                )
                "#,
            )
            .bind(wf.id)
            .fetch_one(&mut *tx)
            .await?;

            for ts in req.scheduled_times {
                if let Some((exec, mut created_tasks)) = insert_workflow_execution_and_tasks(
                    &mut tx,
                    &wf,
                    &dag,
                    TriggerKind::Schedule,
                    Some(ts),
                    serde_json::json!({}),
                    req.traceparent.clone(),
                    has_active,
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

    update_workflow_after_fire(&mut tx, wf.id, next_enabled, next_fire_at, true).await?;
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

pub(super) async fn trigger_workflow_manual(
    store: &PostgresStore,
    req: TriggerWorkflowRequest,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    trigger_workflow_with_kind(
        store,
        req.workflow_id,
        TriggerKind::Manual,
        req.params_json,
        req.traceparent,
    )
    .await
}

pub(super) async fn trigger_workflow_with_kind(
    store: &PostgresStore,
    workflow_id: Uuid,
    trigger_kind: TriggerKind,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    let mut tx = store.pool().begin().await?;
    let row = sqlx::query("SELECT * FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: workflow_id.to_string(),
        })?;
    let wf = row_to_workflow(&row)?;
    let dag = load_active_dag_tx(&mut tx, &wf).await?;

    let created = insert_workflow_execution_and_tasks(
        &mut tx,
        &wf,
        &dag,
        trigger_kind,
        None,
        params_json,
        traceparent,
        false,
        None,
        None,
    )
    .await?
    .ok_or_else(|| {
        StorageError::Internal("manual workflow execution insert returned 0 rows".into())
    })?;

    tx.commit().await?;
    Ok(created)
}

pub(super) async fn rerun_execution(
    store: &PostgresStore,
    req: RerunExecutionRequest,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    let mut tx = store.pool().begin().await?;

    let orig_row = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(req.execution_id)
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
        let job_row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(orig.target_id)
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
    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = $1")
        .bind(orig.target_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: orig.target_id.to_string(),
        })?;
    let wf = row_to_workflow(&wf_row)?;
    let dag_val: serde_json::Value = sqlx::query_scalar(
        "SELECT dag_json FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(wf.id)
    .bind(wf_version)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow_version",
        id: format!("{}@v{wf_version}", wf.id),
    })?;
    let dag: DagDefinition = serde_json::from_value(dag_val)
        .map_err(|e| StorageError::Internal(format!("invalid workflow DAG JSON: {e}")))?;

    let orig_task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY shard_index ASC, created_at ASC",
    )
    .bind(orig.id)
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
    let mut new_ctx = serde_json::json!({ "params": merged_params, "nodes": {} });

    sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            backfill_id, trigger_kind, scheduled_time, status, params_json, context_json,
            timeout_ms, traceparent
        )
        VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, NULL, $8, $9, $10, NULL, $11)
        "#,
    )
    .bind(exec_id)
    .bind(wf.namespace_id)
    .bind(TargetKind::Workflow.as_str())
    .bind(wf.id)
    .bind(wf_version)
    .bind(orig.id)
    .bind(TriggerKind::Rerun.as_str())
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&merged_params)
    .bind(&new_ctx)
    .bind(&req.traceparent)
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
                sqlx::query_scalar::<_, Uuid>(
                    "SELECT id FROM task_attempts WHERE task_instance_id = $1 AND status = 'succeeded' ORDER BY attempt_no DESC LIMIT 1",
                )
                .bind(r.id)
                .fetch_optional(&mut *tx)
                .await?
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
        )
        .await?;

        sqlx::query(
            r#"
            UPDATE task_instances
            SET output_json = $1,
                error_code = $2,
                error_message = $3,
                reused_from_attempt_id = $4,
                finished_at = NOW(),
                updated_at = NOW()
            WHERE id = $5
            "#,
        )
        .bind(&reused_output)
        .bind(rep.and_then(|t| t.error_code.as_deref()))
        .bind(rep.and_then(|t| t.error_message.as_deref()))
        .bind(reused_attempt_id)
        .bind(inserted_ti.id)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query("UPDATE executions SET context_json = $1, updated_at = NOW() WHERE id = $2")
        .bind(&new_ctx)
        .bind(exec_id)
        .execute(&mut *tx)
        .await?;

    evaluate_workflow_dag_tx(&mut tx, exec_id, false).await?;
    finalize_workflow_execution_if_terminal_tx(&mut tx, &wf, exec_id).await?;

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = $1")
        .bind(exec_id)
        .fetch_one(&mut *tx)
        .await?;
    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = $1 ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(exec_id)
    .fetch_all(&mut *tx)
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    tx.commit().await?;
    Ok((row_to_execution(&exec_row)?, tasks))
}
