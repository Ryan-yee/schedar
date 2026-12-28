//! SQLite batch backfill creation, cancellation, and sliding-window slot advancement.

use chrono::{DateTime, Utc};
use schedar_core::{
    Backfill, BackfillOrder, BackfillStatus, TargetKind, TaskInstanceStatus, TriggerKind,
};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::rows::{row_to_job, row_to_workflow};
use super::schedule::insert_job_execution_and_tasks;
use super::workflows::{insert_workflow_execution_and_tasks, load_active_dag_tx};
use super::SqliteStore;
use crate::common::{
    merge_json_params, ms_to_dt, opt_ms_to_dt, parse_enum, parse_json, parse_uuid,
};
use crate::error::{StorageError, StorageResult};
use crate::traits::{BackfillFilter, CreateBackfill};

fn row_to_backfill(row: &SqliteRow) -> StorageResult<Backfill> {
    let target_kind: String = row.try_get("target_kind")?;
    let order_dir: String = row.try_get("order_dir")?;
    let status: String = row.try_get("status")?;
    let params_raw: String = row.try_get("params_override")?;
    let slots_raw: String = row.try_get("slots_json")?;
    let slots_ms: Vec<i64> = serde_json::from_str(&slots_raw)
        .map_err(|e| StorageError::Internal(format!("invalid backfills.slots_json: {e}")))?;
    let mut slots = Vec::with_capacity(slots_ms.len());
    for ms in slots_ms {
        slots.push(ms_to_dt("backfills.slots_json", ms)?);
    }

    Ok(Backfill {
        id: parse_uuid("backfills.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("backfills.namespace_id", row.try_get("namespace_id")?)?,
        target_kind: parse_enum("backfills.target_kind", &target_kind)?,
        target_id: parse_uuid("backfills.target_id", row.try_get("target_id")?)?,
        start_time: ms_to_dt("backfills.start_time", row.try_get("start_time")?)?,
        end_time: ms_to_dt("backfills.end_time", row.try_get("end_time")?)?,
        order_dir: parse_enum("backfills.order_dir", &order_dir)?,
        max_active_runs: row.try_get::<i64, _>("max_active_runs")? as i32,
        reprocess_existing: row.try_get::<i64, _>("reprocess_existing")? != 0,
        params_override: parse_json("backfills.params_override", &params_raw)?,
        status: parse_enum("backfills.status", &status)?,
        total_slots: row.try_get::<i64, _>("total_slots")? as i32,
        next_slot_index: row.try_get::<i64, _>("next_slot_index")? as i32,
        slots,
        completed_slots: row.try_get::<i64, _>("completed_slots")? as i32,
        failed_slots: row.try_get::<i64, _>("failed_slots")? as i32,
        skipped_slots: row.try_get::<i64, _>("skipped_slots")? as i32,
        created_by: row.try_get("created_by")?,
        created_at: ms_to_dt("backfills.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("backfills.updated_at", row.try_get("updated_at")?)?,
        finished_at: opt_ms_to_dt("backfills.finished_at", row.try_get("finished_at")?)?,
    })
}

pub(super) async fn create_backfill(
    store: &SqliteStore,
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
    let slots_ms: Vec<i64> = slots.iter().map(DateTime::timestamp_millis).collect();
    let total_slots = slots_ms.len() as i32;
    let initial_status = if total_slots == 0 {
        BackfillStatus::Completed
    } else {
        BackfillStatus::Pending
    };
    let now_ms = Utc::now().timestamp_millis();
    let finished_at = if initial_status == BackfillStatus::Completed {
        Some(now_ms)
    } else {
        None
    };

    let id = Uuid::now_v7();
    let params_str = serde_json::to_string(&req.params_override)?;
    let slots_str = serde_json::to_string(&slots_ms)?;

    sqlx::query(
        r#"
        INSERT INTO backfills (
            id, namespace_id, target_kind, target_id, start_time, end_time,
            order_dir, max_active_runs, reprocess_existing, params_override,
            status, total_slots, next_slot_index, slots_json,
            completed_slots, failed_slots, skipped_slots, created_by,
            created_at, updated_at, finished_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, 0, 0, ?, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(req.target_kind.as_str())
    .bind(req.target_id.to_string())
    .bind(req.start_time.timestamp_millis())
    .bind(req.end_time.timestamp_millis())
    .bind(req.order_dir.as_str())
    .bind(req.max_active_runs)
    .bind(if req.reprocess_existing { 1_i64 } else { 0_i64 })
    .bind(&params_str)
    .bind(initial_status.as_str())
    .bind(total_slots)
    .bind(&slots_str)
    .bind(if req.created_by.trim().is_empty() {
        "anonymous"
    } else {
        req.created_by.trim()
    })
    .bind(now_ms)
    .bind(now_ms)
    .bind(finished_at)
    .execute(store.write_pool())
    .await?;

    let row = sqlx::query("SELECT * FROM backfills WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_backfill(&row)
}

pub(super) async fn get_backfill(
    store: &SqliteStore,
    backfill_id: Uuid,
) -> StorageResult<Option<Backfill>> {
    let row = sqlx::query("SELECT * FROM backfills WHERE id = ?")
        .bind(backfill_id.to_string())
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_backfill).transpose()
}

pub(super) async fn list_backfills(
    store: &SqliteStore,
    filter: BackfillFilter,
) -> StorageResult<Vec<Backfill>> {
    let limit = filter.limit.unwrap_or(50).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|id| id.to_string());
    let tk = filter.target_kind.map(|k| k.as_str().to_string());
    let tid = filter.target_id.map(|id| id.to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM backfills
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR target_kind = ?)
          AND (? IS NULL OR target_id = ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(&tk)
    .bind(&tk)
    .bind(&tid)
    .bind(&tid)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_backfill).collect()
}

pub(super) async fn cancel_backfill(
    store: &SqliteStore,
    backfill_id: Uuid,
) -> StorageResult<Option<Backfill>> {
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;
    let Some(row) = sqlx::query("SELECT * FROM backfills WHERE id = ?")
        .bind(backfill_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
    else {
        tx.commit().await?;
        return Ok(None);
    };
    let bf = row_to_backfill(&row)?;
    if matches!(bf.status, BackfillStatus::Pending | BackfillStatus::Running) {
        sqlx::query(
            "UPDATE backfills SET status = 'canceled', finished_at = ?, updated_at = ? WHERE id = ?",
        )
        .bind(now_ms)
        .bind(now_ms)
        .bind(backfill_id.to_string())
        .execute(&mut *tx)
        .await?;
    }
    let updated = sqlx::query("SELECT * FROM backfills WHERE id = ?")
        .bind(backfill_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(row_to_backfill(&updated)?))
}

async fn count_backfill_executions_tx(
    tx: &mut Transaction<'_, Sqlite>,
    backfill_id: Uuid,
) -> StorageResult<(i64, i32, i32)> {
    let rows = sqlx::query(
        "SELECT status, COUNT(*) AS cnt FROM executions WHERE backfill_id = ? GROUP BY status",
    )
    .bind(backfill_id.to_string())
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
    store: &SqliteStore,
    limit: i64,
) -> StorageResult<usize> {
    if limit <= 0 {
        return Ok(0);
    }
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let rows = sqlx::query(
        r#"
        SELECT * FROM backfills
        WHERE status IN ('pending', 'running')
        ORDER BY created_at ASC
        LIMIT ?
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
        let mut finished_at: Option<i64> = None;

        while (active as i32) < bf.max_active_runs && next_idx < bf.slots.len() {
            let slot_ts = bf.slots[next_idx];
            next_idx += 1;

            if !bf.reprocess_existing {
                let exists: i64 = sqlx::query_scalar(
                    r#"
                    SELECT EXISTS (
                        SELECT 1 FROM executions
                        WHERE target_kind = ? AND target_id = ? AND scheduled_time = ?
                    )
                    "#,
                )
                .bind(bf.target_kind.as_str())
                .bind(bf.target_id.to_string())
                .bind(slot_ts.timestamp_millis())
                .fetch_one(&mut *tx)
                .await?;
                if exists != 0 {
                    skipped += 1;
                    continue;
                }
            }

            let created = match bf.target_kind {
                TargetKind::Job => {
                    let Some(job_row) = sqlx::query("SELECT * FROM jobs WHERE id = ?")
                        .bind(bf.target_id.to_string())
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        next_status = BackfillStatus::Failed;
                        finished_at = Some(now_ms);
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
                        now,
                        None,
                        Some(bf.id),
                    )
                    .await?
                }
                TargetKind::Workflow => {
                    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = ?")
                        .bind(bf.target_id.to_string())
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        next_status = BackfillStatus::Failed;
                        finished_at = Some(now_ms);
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
                        now,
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
            finished_at = Some(now_ms);
        }

        sqlx::query(
            r#"
            UPDATE backfills
            SET status = ?,
                next_slot_index = ?,
                completed_slots = ?,
                failed_slots = ?,
                skipped_slots = ?,
                finished_at = COALESCE(finished_at, ?),
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(next_status.as_str())
        .bind(next_idx as i32)
        .bind(completed)
        .bind(failed)
        .bind(skipped)
        .bind(finished_at)
        .bind(now_ms)
        .bind(bf.id.to_string())
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(spawned_ready_tasks)
}
