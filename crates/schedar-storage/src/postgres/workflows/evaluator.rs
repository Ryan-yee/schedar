//! PostgreSQL DAG fan-in, conditional skip cascade, and `dynamic_map` evaluator.

use std::collections::{HashMap, HashSet};

use chrono::Utc;
use schedar_core::{
    evaluate_edge_condition, render_template_value, resolve_template_path, AlertEventKind,
    DagDefinition, DagNode, DagNodeMode, DynamicMapEmptyPolicy, ExecutionStatus, TargetKind,
    TaskInstance, TaskInstanceStatus, TaskRole, Workflow, LEASE_TTL_SECS,
};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use crate::common::{compute_execution_status, parse_enum, tags_match};
use crate::error::{StorageError, StorageResult};
use crate::postgres::alerts::enqueue_alerts_tx;
use crate::postgres::events::notify_task_ready_tx;
use crate::postgres::rows::{row_to_task_instance, row_to_worker};

const NO_ELIGIBLE_WORKERS_MSG: &str = "no online workers matched broadcast target";

pub(super) fn compute_logical_node_status(tasks: &[TaskInstance]) -> Option<TaskInstanceStatus> {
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

pub(super) fn build_node_context_entry(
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

pub(super) async fn find_broadcast_workers(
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
pub(super) async fn insert_extra_task_row(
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

pub(super) async fn mark_placeholder_failed(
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

pub(super) async fn mark_placeholder_skipped(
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

pub(super) fn ensure_context_object(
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

pub(super) fn set_node_context(
    ctx: &mut serde_json::Value,
    node_key: &str,
    entry: serde_json::Value,
) -> bool {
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
pub(in crate::postgres) async fn evaluate_workflow_dag_tx(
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

pub(in crate::postgres) async fn finalize_workflow_execution_if_terminal_tx(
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
