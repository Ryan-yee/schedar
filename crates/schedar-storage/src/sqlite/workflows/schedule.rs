//! SQLite workflow scheduling, prefetch claiming, manual trigger, and queue promotion.

use chrono::{DateTime, Utc};
use schedar_core::{
    ConcurrencyPolicy, DagDefinition, DagNodeMode, Execution, ExecutionStatus, TargetKind,
    TaskInstance, TaskInstanceStatus, TaskRole, TriggerKind, Workflow,
};
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::evaluator::{
    evaluate_workflow_dag_tx, finalize_workflow_execution_if_terminal_tx, insert_extra_task_row,
};
use super::load_active_dag_tx;
use crate::common::{ms_to_dt, parse_enum, parse_uuid};
use crate::error::{StorageError, StorageResult};
use crate::sqlite::executions::cancel_execution_tx;
use crate::sqlite::rows::{row_to_execution, row_to_task_instance, row_to_workflow};
use crate::sqlite::SqliteStore;
use crate::traits::{
    CancelAffectedTask, ClaimedWorkflow, FireScheduleResult, FireWorkflowScheduleRequest,
    TriggerWorkflowRequest,
};

#[allow(clippy::too_many_arguments)]
pub(in crate::sqlite) async fn insert_workflow_execution_and_tasks(
    tx: &mut Transaction<'_, Sqlite>,
    workflow: &Workflow,
    dag: &DagDefinition,
    trigger_kind: TriggerKind,
    scheduled_time: Option<DateTime<Utc>>,
    params_json: serde_json::Value,
    traceparent: Option<String>,
    is_queued: bool,
    now: DateTime<Utc>,
    parent_execution_id: Option<Uuid>,
    backfill_id: Option<Uuid>,
) -> StorageResult<Option<(Execution, Vec<TaskInstance>)>> {
    let now_ms = now.timestamp_millis();
    let exec_id = Uuid::now_v7();
    let params_str = serde_json::to_string(&params_json)?;
    let init_ctx = serde_json::json!({ "params": params_json, "nodes": {} });
    let init_ctx_str = serde_json::to_string(&init_ctx)?;

    let inserted = sqlx::query(
        r#"
        INSERT INTO executions (
            id, namespace_id, target_kind, target_id, workflow_version, parent_execution_id,
            backfill_id, trigger_kind, scheduled_time, status, params_json, context_json,
            timeout_ms, traceparent, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
        ON CONFLICT (target_kind, target_id, scheduled_time)
            WHERE trigger_kind = 'schedule'
        DO NOTHING
        "#,
    )
    .bind(exec_id.to_string())
    .bind(workflow.namespace_id.to_string())
    .bind(TargetKind::Workflow.as_str())
    .bind(workflow.id.to_string())
    .bind(workflow.active_version)
    .bind(parent_execution_id.map(|id| id.to_string()))
    .bind(backfill_id.map(|id| id.to_string()))
    .bind(trigger_kind.as_str())
    .bind(scheduled_time.map(|t| t.timestamp_millis()))
    .bind(ExecutionStatus::Pending.as_str())
    .bind(&params_str)
    .bind(&init_ctx_str)
    .bind(&traceparent)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut **tx)
    .await?;

    if inserted.rows_affected() == 0 {
        return Ok(None);
    }

    // Insert one `blocked` placeholder task per DAG node.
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
            now_ms,
        )
        .await?;
    }

    if !is_queued {
        evaluate_workflow_dag_tx(tx, exec_id, false, now_ms).await?;
        finalize_workflow_execution_if_terminal_tx(tx, workflow, exec_id, now_ms).await?;
    }

    let exec_row = sqlx::query("SELECT * FROM executions WHERE id = ?")
        .bind(exec_id.to_string())
        .fetch_one(&mut **tx)
        .await?;
    let task_rows = sqlx::query(
        "SELECT * FROM task_instances WHERE execution_id = ? ORDER BY created_at ASC, shard_index ASC",
    )
    .bind(exec_id.to_string())
    .fetch_all(&mut **tx)
    .await?;
    let tasks = task_rows
        .iter()
        .map(row_to_task_instance)
        .collect::<StorageResult<Vec<_>>>()?;

    Ok(Some((row_to_execution(&exec_row)?, tasks)))
}

pub(in crate::sqlite) async fn promote_next_queued_workflow_execution_tx(
    tx: &mut Transaction<'_, Sqlite>,
    workflow_id: Uuid,
    now_ms: i64,
) -> StorageResult<Option<Uuid>> {
    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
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
        let has_active: i64 = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM executions e
                WHERE e.target_kind = 'workflow'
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
        .bind(workflow_id.to_string())
        .fetch_one(&mut **tx)
        .await?;

        if has_active != 0 {
            break;
        }

        let Some(next_exec_id_str) = sqlx::query_scalar::<_, String>(
            r#"
            SELECT e.id
            FROM executions e
            WHERE e.target_kind = 'workflow'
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
        .bind(workflow_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        else {
            break;
        };

        let next_exec_id = parse_uuid("executions.id", &next_exec_id_str)?;
        if promoted_first.is_none() {
            promoted_first = Some(next_exec_id);
        }
        evaluate_workflow_dag_tx(tx, next_exec_id, false, now_ms).await?;
        let st = finalize_workflow_execution_if_terminal_tx(tx, &wf, next_exec_id, now_ms).await?;
        if !st.is_terminal() {
            break;
        }
    }

    Ok(promoted_first)
}

async fn update_workflow_after_fire(
    tx: &mut Transaction<'_, Sqlite>,
    workflow_id: Uuid,
    next_enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
    update_last_fired: bool,
    now_ms: i64,
) -> StorageResult<()> {
    if update_last_fired {
        sqlx::query(
            r#"
            UPDATE workflows
            SET enabled = ?, next_fire_at = ?, last_fired_at = ?,
                claim_owner = NULL, claim_until = NULL, updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(if next_enabled { 1_i64 } else { 0_i64 })
        .bind(next_fire_at.map(|t| t.timestamp_millis()))
        .bind(now_ms)
        .bind(now_ms)
        .bind(workflow_id.to_string())
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            UPDATE workflows
            SET enabled = ?, next_fire_at = ?,
                claim_owner = NULL, claim_until = NULL, updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(if next_enabled { 1_i64 } else { 0_i64 })
        .bind(next_fire_at.map(|t| t.timestamp_millis()))
        .bind(now_ms)
        .bind(workflow_id.to_string())
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub(in crate::sqlite) async fn claim_due_workflows(
    store: &SqliteStore,
    scheduler_id: &str,
    prefetch_window_secs: i64,
    claim_ttl_secs: i64,
    limit: i64,
) -> StorageResult<Vec<ClaimedWorkflow>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now_ms = Utc::now().timestamp_millis();
    let window_end_ms = now_ms + prefetch_window_secs.saturating_mul(1000);
    let claim_until_ms = now_ms + claim_ttl_secs.saturating_mul(1000);

    let mut tx = store.begin_immediate().await?;
    let rows = sqlx::query(
        r#"
        SELECT id, namespace_id, schedule_kind, cron_expr, timezone,
               next_fire_at, misfire_policy, misfire_grace_ms,
               max_misfire_catchup, concurrency_policy
        FROM workflows
        WHERE enabled = 1
          AND schedule_kind IN ('cron', 'once')
          AND next_fire_at IS NOT NULL
          AND next_fire_at <= ?
          AND (claim_until IS NULL OR claim_until < ?)
        ORDER BY next_fire_at ASC
        LIMIT ?
        "#,
    )
    .bind(window_end_ms)
    .bind(now_ms)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in rows {
        let id_str: String = row.try_get("id")?;
        sqlx::query(
            "UPDATE workflows SET claim_owner = ?, claim_until = ?, updated_at = ? WHERE id = ?",
        )
        .bind(scheduler_id)
        .bind(claim_until_ms)
        .bind(now_ms)
        .bind(&id_str)
        .execute(&mut *tx)
        .await?;

        claimed.push(ClaimedWorkflow {
            id: parse_uuid("workflows.id", &id_str)?,
            namespace_id: parse_uuid("workflows.namespace_id", row.try_get("namespace_id")?)?,
            schedule_kind: parse_enum("workflows.schedule_kind", row.try_get("schedule_kind")?)?,
            cron_expr: row.try_get("cron_expr")?,
            timezone: row.try_get("timezone")?,
            next_fire_at: ms_to_dt("workflows.next_fire_at", row.try_get("next_fire_at")?)?,
            misfire_policy: parse_enum("workflows.misfire_policy", row.try_get("misfire_policy")?)?,
            misfire_grace_ms: row.try_get::<i64, _>("misfire_grace_ms")? as i32,
            max_misfire_catchup: row.try_get::<i64, _>("max_misfire_catchup")? as i32,
            concurrency_policy: parse_enum(
                "workflows.concurrency_policy",
                row.try_get("concurrency_policy")?,
            )?,
        });
    }

    tx.commit().await?;
    Ok(claimed)
}

pub(in crate::sqlite) async fn fire_workflow_schedule(
    store: &SqliteStore,
    req: FireWorkflowScheduleRequest,
) -> StorageResult<FireScheduleResult> {
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(req.workflow_id.to_string())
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
        update_workflow_after_fire(&mut tx, wf.id, next_enabled, next_fire_at, false, now_ms)
            .await?;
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
                    now,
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
            let has_active: i64 = sqlx::query_scalar(
                r#"
                SELECT EXISTS (
                    SELECT 1 FROM executions
                    WHERE target_kind = 'workflow'
                      AND target_id = ?
                      AND status IN ('pending', 'running', 'canceling')
                )
                "#,
            )
            .bind(wf.id.to_string())
            .fetch_one(&mut *tx)
            .await?;

            if has_active != 0 {
                update_workflow_after_fire(
                    &mut tx,
                    wf.id,
                    next_enabled,
                    next_fire_at,
                    true,
                    now_ms,
                )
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
                    now,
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
            let active_ids: Vec<String> = sqlx::query_scalar(
                r#"
                SELECT id FROM executions
                WHERE target_kind = 'workflow'
                  AND target_id = ?
                  AND status IN ('pending', 'running', 'canceling')
                ORDER BY created_at ASC
                "#,
            )
            .bind(wf.id.to_string())
            .fetch_all(&mut *tx)
            .await?;

            for active_id_str in active_ids {
                let active_id = parse_uuid("executions.id", &active_id_str)?;
                let mut affected = cancel_execution_tx(&mut tx, active_id, now_ms).await?;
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
                    now,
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
            let mut has_active: bool = sqlx::query_scalar::<_, i64>(
                r#"
                SELECT EXISTS (
                    SELECT 1 FROM executions
                    WHERE target_kind = 'workflow'
                      AND target_id = ?
                      AND status IN ('pending', 'running', 'canceling')
                )
                "#,
            )
            .bind(wf.id.to_string())
            .fetch_one(&mut *tx)
            .await?
                != 0;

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
                    now,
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

    update_workflow_after_fire(&mut tx, wf.id, next_enabled, next_fire_at, true, now_ms).await?;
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

pub(in crate::sqlite) async fn trigger_workflow_manual(
    store: &SqliteStore,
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

pub(in crate::sqlite) async fn trigger_workflow_with_kind(
    store: &SqliteStore,
    workflow_id: Uuid,
    trigger_kind: TriggerKind,
    params_json: serde_json::Value,
    traceparent: Option<String>,
) -> StorageResult<(Execution, Vec<TaskInstance>)> {
    let now = Utc::now();
    let mut tx = store.begin_immediate().await?;
    let row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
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
        now,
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
