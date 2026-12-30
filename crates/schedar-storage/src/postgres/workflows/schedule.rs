//! PostgreSQL workflow scheduling, prefetch claiming, manual trigger, and queue promotion.

use chrono::{DateTime, Utc};
use schedar_core::{
    ConcurrencyPolicy, DagDefinition, DagNodeMode, Execution, ExecutionStatus, TargetKind,
    TaskInstance, TaskInstanceStatus, TaskRole, TriggerKind, Workflow,
};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::evaluator::{
    evaluate_workflow_dag_tx, finalize_workflow_execution_if_terminal_tx, insert_extra_task_row,
};
use super::load_active_dag_tx;
use crate::common::parse_enum;
use crate::error::{StorageError, StorageResult};
use crate::postgres::executions::cancel_execution_tx;
use crate::postgres::rows::{row_to_execution, row_to_task_instance, row_to_workflow};
use crate::postgres::PostgresStore;
use crate::traits::{
    CancelAffectedTask, CancelNotifyReason, ClaimedWorkflow, FireScheduleResult,
    FireWorkflowScheduleRequest, TriggerWorkflowRequest,
};

#[allow(clippy::too_many_arguments)]
pub(in crate::postgres) async fn insert_workflow_execution_and_tasks(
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

pub(in crate::postgres) async fn promote_next_queued_workflow_execution_tx(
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

pub(in crate::postgres) async fn claim_due_workflows(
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

pub(in crate::postgres) async fn fire_workflow_schedule(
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

pub(in crate::postgres) async fn trigger_workflow_manual(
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

pub(in crate::postgres) async fn trigger_workflow_with_kind(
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
