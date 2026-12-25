//! SQLite worker registration, heartbeat lease renewal, and status updates.

use chrono::Utc;
use schedar_core::{ExecutorType, TaskInstanceStatus, Worker, WorkerStatus};
use sqlx::Row;
use uuid::Uuid;

use super::rows::row_to_worker;
use super::SqliteStore;
use crate::common::{parse_enum, parse_opt_uuid, parse_uuid};
use crate::error::StorageResult;
use crate::traits::{RegisterWorkerRequest, RevokeAttempt, RevokeReason};

pub(super) async fn upsert_worker_register(
    store: &SqliteStore,
    req: RegisterWorkerRequest,
) -> StorageResult<(Worker, Vec<Uuid>)> {
    let now_ms = Utc::now().timestamp_millis();
    let lease_expires_ms = now_ms + req.lease_ttl_secs.saturating_mul(1000);
    let tags_str = serde_json::to_string(&req.tags)?;
    let executors_raw: Vec<&str> = req.executors.iter().map(ExecutorType::as_str).collect();
    let executors_str = serde_json::to_string(&executors_raw)?;
    let caps_str = serde_json::to_string(&req.capabilities)?;

    let mut tx = store.begin_immediate().await?;
    let new_id = Uuid::now_v7();
    sqlx::query(
        r#"
        INSERT INTO workers (
            id, worker_key, worker_group, hostname, ip_addr,
            tags, executors, capabilities, version,
            max_slots, used_slots, status, connected_scheduler,
            last_heartbeat_at, metrics_json, registered_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'online', ?, ?, '{}', ?, ?)
        ON CONFLICT (worker_key) DO UPDATE SET
            worker_group = excluded.worker_group,
            hostname = excluded.hostname,
            ip_addr = excluded.ip_addr,
            tags = excluded.tags,
            executors = excluded.executors,
            capabilities = excluded.capabilities,
            version = excluded.version,
            max_slots = excluded.max_slots,
            used_slots = excluded.used_slots,
            status = 'online',
            connected_scheduler = excluded.connected_scheduler,
            last_heartbeat_at = excluded.last_heartbeat_at,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(new_id.to_string())
    .bind(&req.worker_key)
    .bind(&req.worker_group)
    .bind(&req.hostname)
    .bind(&req.ip_addr)
    .bind(&tags_str)
    .bind(&executors_str)
    .bind(&caps_str)
    .bind(&req.version)
    .bind(req.max_slots)
    .bind(req.used_slots)
    .bind(&req.connected_scheduler)
    .bind(now_ms)
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut *tx)
    .await?;

    let worker_row = sqlx::query("SELECT * FROM workers WHERE worker_key = ?")
        .bind(&req.worker_key)
        .fetch_one(&mut *tx)
        .await?;
    let worker = row_to_worker(&worker_row)?;

    let mut revoke_ids = Vec::new();
    for attempt_id in &req.active_attempt_ids {
        let row = sqlx::query(
            r#"
            SELECT ti.id AS task_id, ti.current_attempt_id, ti.leased_worker_id,
                   ti.status, ti.cancel_requested_at
            FROM task_attempts a
            JOIN task_instances ti ON ti.id = a.task_instance_id
            WHERE a.id = ?
            "#,
        )
        .bind(attempt_id.to_string())
        .fetch_optional(&mut *tx)
        .await?;

        let valid = if let Some(r) = row {
            let cur_att = parse_opt_uuid("current_attempt_id", r.try_get("current_attempt_id")?)?;
            let leased_w = parse_opt_uuid("leased_worker_id", r.try_get("leased_worker_id")?)?;
            let st: TaskInstanceStatus = parse_enum("status", r.try_get("status")?)?;
            let cancel_req: Option<i64> = r.try_get("cancel_requested_at")?;
            let task_id: String = r.try_get("task_id")?;

            let ok = cur_att == Some(*attempt_id)
                && leased_w == Some(worker.id)
                && matches!(
                    st,
                    TaskInstanceStatus::Dispatched | TaskInstanceStatus::Running
                )
                && cancel_req.is_none();
            if ok {
                sqlx::query(
                    "UPDATE task_instances SET lease_expires_at = ?, updated_at = ? WHERE id = ?",
                )
                .bind(lease_expires_ms)
                .bind(now_ms)
                .bind(&task_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query("UPDATE task_attempts SET lease_expires_at = ? WHERE id = ?")
                    .bind(lease_expires_ms)
                    .bind(attempt_id.to_string())
                    .execute(&mut *tx)
                    .await?;
            }
            ok
        } else {
            false
        };

        if !valid {
            revoke_ids.push(*attempt_id);
        }
    }

    tx.commit().await?;
    Ok((worker, revoke_ids))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn heartbeat_worker(
    store: &SqliteStore,
    worker_id: Uuid,
    scheduler_id: &str,
    used_slots: i32,
    max_slots: i32,
    metrics_json: serde_json::Value,
    active_attempt_ids: &[Uuid],
    lease_ttl_secs: i64,
) -> StorageResult<Vec<RevokeAttempt>> {
    let now_ms = Utc::now().timestamp_millis();
    let lease_expires_ms = now_ms + lease_ttl_secs.saturating_mul(1000);
    let metrics_str = serde_json::to_string(&metrics_json)?;

    let mut tx = store.begin_immediate().await?;
    sqlx::query(
        r#"
        UPDATE workers
        SET used_slots = ?,
            max_slots = ?,
            metrics_json = ?,
            connected_scheduler = ?,
            status = CASE WHEN status = 'draining' THEN 'draining' ELSE 'online' END,
            last_heartbeat_at = ?,
            updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(used_slots)
    .bind(max_slots)
    .bind(&metrics_str)
    .bind(scheduler_id)
    .bind(now_ms)
    .bind(now_ms)
    .bind(worker_id.to_string())
    .execute(&mut *tx)
    .await?;

    let mut revoked = Vec::new();
    for attempt_id in active_attempt_ids {
        let row = sqlx::query(
            r#"
            SELECT ti.id AS task_id, ti.current_attempt_id, ti.leased_worker_id,
                   ti.status, ti.cancel_requested_at
            FROM task_attempts a
            JOIN task_instances ti ON ti.id = a.task_instance_id
            WHERE a.id = ?
            "#,
        )
        .bind(attempt_id.to_string())
        .fetch_optional(&mut *tx)
        .await?;

        match row {
            None => revoked.push(RevokeAttempt {
                attempt_id: *attempt_id,
                task_instance_id: None,
                reason: RevokeReason::Stale,
            }),
            Some(r) => {
                let task_id = parse_uuid("task_instances.id", r.try_get("task_id")?)?;
                let cur_att =
                    parse_opt_uuid("current_attempt_id", r.try_get("current_attempt_id")?)?;
                let leased_w = parse_opt_uuid("leased_worker_id", r.try_get("leased_worker_id")?)?;
                let st: TaskInstanceStatus = parse_enum("status", r.try_get("status")?)?;
                let cancel_req: Option<i64> = r.try_get("cancel_requested_at")?;

                if cancel_req.is_some() {
                    revoked.push(RevokeAttempt {
                        attempt_id: *attempt_id,
                        task_instance_id: Some(task_id),
                        reason: RevokeReason::Canceled,
                    });
                } else if cur_att != Some(*attempt_id) || leased_w != Some(worker_id) {
                    revoked.push(RevokeAttempt {
                        attempt_id: *attempt_id,
                        task_instance_id: Some(task_id),
                        reason: RevokeReason::LeaseLost,
                    });
                } else if !matches!(
                    st,
                    TaskInstanceStatus::Dispatched | TaskInstanceStatus::Running
                ) {
                    revoked.push(RevokeAttempt {
                        attempt_id: *attempt_id,
                        task_instance_id: Some(task_id),
                        reason: RevokeReason::Stale,
                    });
                } else {
                    sqlx::query(
                        "UPDATE task_instances SET lease_expires_at = ?, updated_at = ? WHERE id = ?",
                    )
                    .bind(lease_expires_ms)
                    .bind(now_ms)
                    .bind(task_id.to_string())
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("UPDATE task_attempts SET lease_expires_at = ? WHERE id = ?")
                        .bind(lease_expires_ms)
                        .bind(attempt_id.to_string())
                        .execute(&mut *tx)
                        .await?;
                }
            }
        }
    }

    tx.commit().await?;
    Ok(revoked)
}

pub(super) async fn set_worker_status(
    store: &SqliteStore,
    worker_id: Uuid,
    status: WorkerStatus,
) -> StorageResult<Option<Worker>> {
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;
    let res = sqlx::query("UPDATE workers SET status = ?, updated_at = ? WHERE id = ?")
        .bind(status.as_str())
        .bind(now_ms)
        .bind(worker_id.to_string())
        .execute(&mut *tx)
        .await?;
    if res.rows_affected() == 0 {
        tx.commit().await?;
        return Ok(None);
    }
    let row = sqlx::query("SELECT * FROM workers WHERE id = ?")
        .bind(worker_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(row_to_worker(&row)?))
}

pub(super) async fn list_workers(store: &SqliteStore) -> StorageResult<Vec<Worker>> {
    let rows = sqlx::query("SELECT * FROM workers ORDER BY registered_at ASC")
        .fetch_all(store.read_pool())
        .await?;
    rows.iter().map(row_to_worker).collect()
}
