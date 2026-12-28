//! PostgreSQL batch backfill creation, cancellation, and sliding-window slot advancement.

use chrono::{DateTime, Utc};
use schedar_core::{
    Backfill, BackfillOrder, BackfillStatus, TargetKind, TaskInstanceStatus, TriggerKind,
};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::rows::{row_to_job, row_to_workflow};
use super::schedule::insert_job_execution_and_tasks;
use super::workflows::{insert_workflow_execution_and_tasks, load_active_dag_tx};
use super::PostgresStore;
use crate::common::{merge_json_params, parse_enum};
use crate::error::{StorageError, StorageResult};
use crate::traits::{BackfillFilter, CreateBackfill};

fn row_to_backfill(row: &PgRow) -> StorageResult<Backfill> {
    let target_kind: String = row.try_get("target_kind")?;
    let order_dir: String = row.try_get("order_dir")?;
    let status: String = row.try_get("status")?;
    let slots_val: serde_json::Value = row.try_get("slots_json")?;
    let slot_strs: Vec<String> = serde_json::from_value(slots_val)
        .map_err(|e| StorageError::Internal(format!("invalid backfills.slots_json: {e}")))?;
    let mut slots = Vec::with_capacity(slot_strs.len());
    for s in slot_strs {
        let dt = DateTime::parse_from_rfc3339(&s)
            .map_err(|e| StorageError::Internal(format!("invalid slot timestamp `{s}`: {e}")))?
            .with_timezone(&Utc);
        slots.push(dt);
    }

    Ok(Backfill {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        target_kind: parse_enum("backfills.target_kind", &target_kind)?,
        target_id: row.try_get("target_id")?,
        start_time: row.try_get("start_time")?,
        end_time: row.try_get("end_time")?,
        order_dir: parse_enum("backfills.order_dir", &order_dir)?,
        max_active_runs: row.try_get("max_active_runs")?,
        reprocess_existing: row.try_get("reprocess_existing")?,
        params_override: row.try_get("params_override")?,
        status: parse_enum("backfills.status", &status)?,
        total_slots: row.try_get("total_slots")?,
        next_slot_index: row.try_get("next_slot_index")?,
        slots,
        completed_slots: row.try_get("completed_slots")?,
        failed_slots: row.try_get("failed_slots")?,
        skipped_slots: row.try_get("skipped_slots")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

pub(super) async fn create_backfill(
    store: &PostgresStore,
    req: CreateBackfill,
) -> StorageResult<Backfill> {
    if !(1..=32).contains(&req.max_active_runs) {
        return Err(StorageError::InvalidArgument(
            "max_active_runs must be in 1..=32".into(),
        ));
    }
    if req.start_time > req.end_time {
        return Err(StorageError::InvalidArgument(
            "start_time must be <= end_time".into(),
        ));
    }

    let mut slots = req.slots;
    if req.order_dir == BackfillOrder::Desc {
        slots.reverse();
    }
    let slot_strs: Vec<String> = slots.iter().map(DateTime::to_rfc3339).collect();
    let slots_val = serde_json::to_value(&slot_strs)?;
    let total_slots = slot_strs.len() as i32;
    let initial_status = if total_slots == 0 {
        BackfillStatus::Completed
    } else {
        BackfillStatus::Pending
    };
    let finished_at = if initial_status == BackfillStatus::Completed {
        Some(Utc::now())
    } else {
        None
    };

    let id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO backfills (
            id, namespace_id, target_kind, target_id, start_time, end_time,
            order_dir, max_active_runs, reprocess_existing, params_override,
            status, total_slots, next_slot_index, slots_json,
            completed_slots, failed_slots, skipped_slots, created_by, finished_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 0, $13, 0, 0, 0, $14, $15)
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(req.target_kind.as_str())
    .bind(req.target_id)
    .bind(req.start_time)
    .bind(req.end_time)
    .bind(req.order_dir.as_str())
    .bind(req.max_active_runs)
    .bind(req.reprocess_existing)
    .bind(&req.params_override)
    .bind(initial_status.as_str())
    .bind(total_slots)
    .bind(&slots_val)
    .bind(if req.created_by.trim().is_empty() {
        "anonymous"
    } else {
        req.created_by.trim()
    })
    .bind(finished_at)
    .fetch_one(store.pool())
    .await?;

    row_to_backfill(&row)
}

pub(super) async fn get_backfill(
    store: &PostgresStore,
    backfill_id: Uuid,
) -> StorageResult<Option<Backfill>> {
    let row = sqlx::query("SELECT * FROM backfills WHERE id = $1")
        .bind(backfill_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_backfill).transpose()
}

pub(super) async fn list_backfills(
    store: &PostgresStore,
    filter: BackfillFilter,
) -> StorageResult<Vec<Backfill>> {
    let limit = filter.limit.unwrap_or(50).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let tk = filter.target_kind.map(|k| k.as_str().to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM backfills
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::text IS NULL OR target_kind = $2)
          AND ($3::uuid IS NULL OR target_id = $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(&tk)
    .bind(filter.target_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_backfill).collect()
}

pub(super) async fn cancel_backfill(
    store: &PostgresStore,
    backfill_id: Uuid,
) -> StorageResult<Option<Backfill>> {
    let mut tx = store.pool().begin().await?;
    let Some(row) = sqlx::query("SELECT * FROM backfills WHERE id = $1 FOR UPDATE")
        .bind(backfill_id)
        .fetch_optional(&mut *tx)
        .await?
    else {
        tx.commit().await?;
        return Ok(None);
    };
    let bf = row_to_backfill(&row)?;
    let updated = if matches!(bf.status, BackfillStatus::Pending | BackfillStatus::Running) {
        sqlx::query(
            "UPDATE backfills SET status = 'canceled', finished_at = NOW(), updated_at = NOW() WHERE id = $1 RETURNING *",
        )
        .bind(backfill_id)
        .fetch_one(&mut *tx)
        .await?
    } else {
        row
    };
    tx.commit().await?;
    Ok(Some(row_to_backfill(&updated)?))
}

async fn count_backfill_executions_tx(
    tx: &mut Transaction<'_, Postgres>,
    backfill_id: Uuid,
) -> StorageResult<(i64, i32, i32)> {
    let rows = sqlx::query(
        "SELECT status, COUNT(*) AS cnt FROM executions WHERE backfill_id = $1 GROUP BY status",
    )
    .bind(backfill_id)
    .fetch_all(&mut **tx)
    .await?;

    let mut active = 0_i64;
    let mut completed = 0_i32;
    let mut failed = 0_i32;
    for row in rows {
        let status: String = row.try_get("status")?;
        let cnt: i64 = row.try_get("cnt")?;
        match status.as_str() {
            "pending" | "running" | "canceling" => active += cnt,
            "succeeded" | "skipped" => completed += cnt as i32,
            "failed" | "timed_out" | "canceled" => failed += cnt as i32,
            _ => {}
        }
    }
    Ok((active, completed, failed))
}

pub(super) async fn advance_active_backfills(
    store: &PostgresStore,
    limit: i64,
) -> StorageResult<usize> {
    if limit <= 0 {
        return Ok(0);
    }
    let mut tx = store.pool().begin().await?;

    let rows = sqlx::query(
        r#"
        SELECT * FROM backfills
        WHERE status IN ('pending', 'running')
        ORDER BY created_at ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
        "#,
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut spawned_ready_tasks = 0usize;
    for row in rows {
        let bf = row_to_backfill(&row)?;
        let (mut active, completed, failed) = count_backfill_executions_tx(&mut tx, bf.id).await?;
        let mut next_idx = bf.next_slot_index.max(0) as usize;
        let mut skipped = bf.skipped_slots;
        let mut next_status = BackfillStatus::Running;
        let mut finished_at: Option<DateTime<Utc>> = None;

        while (active as i32) < bf.max_active_runs && next_idx < bf.slots.len() {
            let slot_ts = bf.slots[next_idx];
            next_idx += 1;

            if !bf.reprocess_existing {
                let exists: bool = sqlx::query_scalar(
                    r#"
                    SELECT EXISTS (
                        SELECT 1 FROM executions
                        WHERE target_kind = $1 AND target_id = $2 AND scheduled_time = $3
                    )
                    "#,
                )
                .bind(bf.target_kind.as_str())
                .bind(bf.target_id)
                .bind(slot_ts)
                .fetch_one(&mut *tx)
                .await?;
                if exists {
                    skipped += 1;
                    continue;
                }
            }

            let created = match bf.target_kind {
                TargetKind::Job => {
                    let Some(job_row) = sqlx::query("SELECT * FROM jobs WHERE id = $1")
                        .bind(bf.target_id)
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        next_status = BackfillStatus::Failed;
                        finished_at = Some(Utc::now());
                        break;
                    };
                    let job = row_to_job(&job_row)?;
                    let params = merge_json_params(&job.default_params, &bf.params_override);
                    insert_job_execution_and_tasks(
                        &mut tx,
                        &job,
                        TriggerKind::Backfill,
                        Some(slot_ts),
                        params,
                        None,
                        TaskInstanceStatus::Ready,
                        None,
                        Some(bf.id),
                    )
                    .await?
                }
                TargetKind::Workflow => {
                    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1")
                        .bind(bf.target_id)
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        next_status = BackfillStatus::Failed;
                        finished_at = Some(Utc::now());
                        break;
                    };
                    let wf = row_to_workflow(&wf_row)?;
                    let dag = load_active_dag_tx(&mut tx, &wf).await?;
                    insert_workflow_execution_and_tasks(
                        &mut tx,
                        &wf,
                        &dag,
                        TriggerKind::Backfill,
                        Some(slot_ts),
                        bf.params_override.clone(),
                        None,
                        false,
                        None,
                        Some(bf.id),
                    )
                    .await?
                }
            };

            if let Some((exec, tasks)) = created {
                if !exec.status.is_terminal() {
                    active += 1;
                }
                spawned_ready_tasks += tasks
                    .iter()
                    .filter(|t| t.status == TaskInstanceStatus::Ready)
                    .count();
            }
        }

        if next_status != BackfillStatus::Failed && next_idx >= bf.slots.len() && active == 0 {
            next_status = BackfillStatus::Completed;
            finished_at = Some(Utc::now());
        }

        sqlx::query(
            r#"
            UPDATE backfills
            SET status = $1,
                next_slot_index = $2,
                completed_slots = $3,
                failed_slots = $4,
                skipped_slots = $5,
                finished_at = COALESCE(finished_at, $6),
                updated_at = NOW()
            WHERE id = $7
            "#,
        )
        .bind(next_status.as_str())
        .bind(next_idx as i32)
        .bind(completed)
        .bind(failed)
        .bind(skipped)
        .bind(finished_at)
        .bind(bf.id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(spawned_ready_tasks)
}
