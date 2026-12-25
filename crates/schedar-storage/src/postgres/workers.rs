//! PostgreSQL worker registration, heartbeat lease renewal, and status updates.

use chrono::{DateTime, Utc};
use schedar_core::{ExecutorType, TaskInstanceStatus, Worker, WorkerStatus};
use sqlx::Row;
use uuid::Uuid;

use super::rows::row_to_worker;
use super::PostgresStore;
use crate::common::parse_enum;
use crate::error::StorageResult;
use crate::traits::{RegisterWorkerRequest, RevokeAttempt, RevokeReason};

pub(super) async fn upsert_worker_register(
    store: &PostgresStore,
    req: RegisterWorkerRequest,
) -> StorageResult<(Worker, Vec<Uuid>)> {
    let executors_raw: Vec<&str> = req.executors.iter().map(ExecutorType::as_str).collect();
    let mut tx = store.pool().begin().await?;
    let new_id = Uuid::now_v7();

    let worker_row = sqlx::query(
        r#"
        INSERT INTO workers (
            id, worker_key, worker_group, hostname, ip_addr,
            tags, executors, capabilities, version,
            max_slots, used_slots, status, connected_scheduler,
            last_heartbeat_at, metrics_json, registered_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'online', $12, NOW(), '{}'::jsonb, NOW(), NOW())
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
            last_heartbeat_at = NOW(),
            updated_at = NOW()
        RETURNING *
        "#,
    )
    .bind(new_id)
    .bind(&req.worker_key)
    .bind(&req.worker_group)
    .bind(&req.hostname)
    .bind(&req.ip_addr)
    .bind(&req.tags)
    .bind(&executors_raw)
    .bind(&req.capabilities)
    .bind(&req.version)
    .bind(req.max_slots)
    .bind(req.used_slots)
    .bind(&req.connected_scheduler)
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
            WHERE a.id = $1
            FOR UPDATE OF ti
            "#,
        )
        .bind(attempt_id)
        .fetch_optional(&mut *tx)
        .await?;

        let valid = if let Some(r) = row {
            let cur_att: Option<Uuid> = r.try_get("current_attempt_id")?;
            let leased_w: Option<Uuid> = r.try_get("leased_worker_id")?;
            let st: TaskInstanceStatus = parse_enum("status", r.try_get("status")?)?;
            let cancel_req: Option<DateTime<Utc>> = r.try_get("cancel_requested_at")?;
            let task_id: Uuid = r.try_get("task_id")?;

            let ok = cur_att == Some(*attempt_id)
                && leased_w == Some(worker.id)
                && matches!(
                    st,
                    TaskInstanceStatus::Dispatched | TaskInstanceStatus::Running
                )
                && cancel_req.is_none();
            if ok {
                sqlx::query(
                    "UPDATE task_instances SET lease_expires_at = NOW() + make_interval(secs => $1), updated_at = NOW() WHERE id = $2",
                )
                .bind(req.lease_ttl_secs as f64)
                .bind(task_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE task_attempts SET lease_expires_at = NOW() + make_interval(secs => $1) WHERE id = $2",
                )
                .bind(req.lease_ttl_secs as f64)
                .bind(attempt_id)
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
    store: &PostgresStore,
    worker_id: Uuid,
    scheduler_id: &str,
    used_slots: i32,
    max_slots: i32,
    metrics_json: serde_json::Value,
    active_attempt_ids: &[Uuid],
    lease_ttl_secs: i64,
) -> StorageResult<Vec<RevokeAttempt>> {
    let mut tx = store.pool().begin().await?;

    // RFC-0002 section 5.4 step 1: update worker heartbeat & slots
    sqlx::query(
        r#"
        UPDATE workers
        SET used_slots          = $2,
            max_slots           = $3,
            metrics_json        = $4,
            connected_scheduler = $5,
            status              = CASE WHEN status = 'draining' THEN 'draining' ELSE 'online' END,
            last_heartbeat_at   = NOW(),
            updated_at          = NOW()
        WHERE id = $1
        "#,
    )
    .bind(worker_id)
    .bind(used_slots)
    .bind(max_slots)
    .bind(&metrics_json)
    .bind(scheduler_id)
    .execute(&mut *tx)
    .await?;

    if active_attempt_ids.is_empty() {
        tx.commit().await?;
        return Ok(Vec::new());
    }

    // step 2: renew valid leases
    sqlx::query(
        r#"
        UPDATE task_instances
        SET lease_expires_at = NOW() + make_interval(secs => $3),
            updated_at       = NOW()
        WHERE current_attempt_id = ANY($1::uuid[])
          AND leased_worker_id = $2
          AND status IN ('dispatched', 'running')
          AND cancel_requested_at IS NULL
        "#,
    )
    .bind(active_attempt_ids)
    .bind(worker_id)
    .bind(lease_ttl_secs as f64)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE task_attempts a
        SET lease_expires_at = NOW() + make_interval(secs => $3)
        FROM task_instances ti
        WHERE a.id = ti.current_attempt_id
          AND a.id = ANY($1::uuid[])
          AND ti.leased_worker_id = $2
          AND ti.status IN ('dispatched', 'running')
          AND ti.cancel_requested_at IS NULL
        "#,
    )
    .bind(active_attempt_ids)
    .bind(worker_id)
    .bind(lease_ttl_secs as f64)
    .execute(&mut *tx)
    .await?;

    // step 3: identify revoked/lost/stale attempts
    let rows = sqlx::query(
        r#"
        SELECT req.attempt_id,
               ti.id AS task_instance_id,
               CASE
                   WHEN a.id IS NULL THEN 'stale'
                   WHEN ti.cancel_requested_at IS NOT NULL THEN 'canceled'
                   WHEN ti.current_attempt_id IS DISTINCT FROM a.id THEN 'lease_lost'
                   WHEN ti.leased_worker_id IS DISTINCT FROM $2 THEN 'lease_lost'
                   ELSE 'stale'
               END AS revoke_reason
        FROM unnest($1::uuid[]) AS req(attempt_id)
        LEFT JOIN task_attempts a ON a.id = req.attempt_id
        LEFT JOIN task_instances ti ON ti.id = a.task_instance_id
        WHERE a.id IS NULL
           OR ti.current_attempt_id IS DISTINCT FROM a.id
           OR ti.leased_worker_id IS DISTINCT FROM $2
           OR ti.status NOT IN ('dispatched', 'running')
           OR ti.cancel_requested_at IS NOT NULL
        "#,
    )
    .bind(active_attempt_ids)
    .bind(worker_id)
    .fetch_all(&mut *tx)
    .await?;

    let mut revoked = Vec::with_capacity(rows.len());
    for row in rows {
        let reason = match row.try_get::<String, _>("revoke_reason")?.as_str() {
            "canceled" => RevokeReason::Canceled,
            "lease_lost" => RevokeReason::LeaseLost,
            _ => RevokeReason::Stale,
        };
        revoked.push(RevokeAttempt {
            attempt_id: row.try_get("attempt_id")?,
            task_instance_id: row.try_get("task_instance_id")?,
            reason,
        });
    }

    tx.commit().await?;
    Ok(revoked)
}

pub(super) async fn set_worker_status(
    store: &PostgresStore,
    worker_id: Uuid,
    status: WorkerStatus,
) -> StorageResult<Option<Worker>> {
    let row =
        sqlx::query("UPDATE workers SET status = $1, updated_at = NOW() WHERE id = $2 RETURNING *")
            .bind(status.as_str())
            .bind(worker_id)
            .fetch_optional(store.pool())
            .await?;
    row.as_ref().map(row_to_worker).transpose()
}

pub(super) async fn list_workers(store: &PostgresStore) -> StorageResult<Vec<Worker>> {
    let rows = sqlx::query("SELECT * FROM workers ORDER BY registered_at ASC")
        .fetch_all(store.pool())
        .await?;
    rows.iter().map(row_to_worker).collect()
}
