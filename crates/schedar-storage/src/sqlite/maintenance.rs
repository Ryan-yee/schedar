//! SQLite lease reaper, retry promoter, scheduler node metadata, and cluster stats.

use chrono::{DateTime, Utc};
use schedar_core::{
    compute_retry_ready_at, AlertEventKind, ClusterStats, SchedulerNode, TargetKind,
    TaskInstanceStatus,
};
use sqlx::Row;
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;

use super::executions::recompute_execution_status_tx;
use super::rows::{row_to_scheduler_node, row_to_task_instance};
use super::SqliteStore;
use crate::common::{parse_enum, parse_uuid};
use crate::error::StorageResult;
use crate::traits::{GcPurgeStats, PromotedRetry, ReapExpiredResult, UpsertSchedulerNodeRequest};

pub(super) async fn mark_stale_workers_offline(
    store: &SqliteStore,
    stale_after_secs: i64,
) -> StorageResult<Vec<Uuid>> {
    if stale_after_secs <= 0 {
        return Ok(Vec::new());
    }
    let now_ms = Utc::now().timestamp_millis();
    let cutoff_ms = now_ms - stale_after_secs.saturating_mul(1000);
    let mut tx = store.begin_immediate().await?;

    let rows = sqlx::query(
        r#"
        SELECT id FROM workers
        WHERE status IN ('online', 'draining')
          AND last_heartbeat_at < ?
        "#,
    )
    .bind(cutoff_ms)
    .fetch_all(&mut *tx)
    .await?;

    if rows.is_empty() {
        tx.commit().await?;
        return Ok(Vec::new());
    }

    let mut offlined = Vec::with_capacity(rows.len());
    for row in rows {
        let id_str: String = row.try_get("id")?;
        offlined.push(parse_uuid("workers.id", &id_str)?);
    }

    sqlx::query(
        r#"
        UPDATE workers
        SET status = 'offline',
            used_slots = 0,
            updated_at = ?
        WHERE status IN ('online', 'draining')
          AND last_heartbeat_at < ?
        "#,
    )
    .bind(now_ms)
    .bind(cutoff_ms)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(offlined)
}

pub(super) async fn reap_expired_leases(
    store: &SqliteStore,
    limit: i64,
) -> StorageResult<Vec<ReapExpiredResult>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let rows = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE status IN ('dispatched', 'running')
          AND lease_expires_at < ?
        ORDER BY lease_expires_at ASC
        LIMIT ?
        "#,
    )
    .bind(now_ms)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let ti = row_to_task_instance(&row)?;
        if let Some(attempt_id) = ti.current_attempt_id {
            sqlx::query(
                r#"
                UPDATE task_attempts
                SET status = 'lost',
                    error_code = 'LEASE_EXPIRED',
                    error_message = 'worker heartbeat lease expired',
                    finished_at = ?
                WHERE id = ? AND status IN ('dispatched', 'running')
                "#,
            )
            .bind(now_ms)
            .bind(attempt_id.to_string())
            .execute(&mut *tx)
            .await?;
        }

        let (new_status, new_ready_at, finished_at) = if ti.cancel_requested_at.is_some() {
            (TaskInstanceStatus::Canceled, ti.ready_at, Some(now_ms))
        } else if ti.attempt_count < ti.max_attempts {
            let retry_at = compute_retry_ready_at(
                now,
                ti.attempt_count,
                ti.retry_backoff_ms,
                ti.retry_backoff_factor,
                ti.retry_max_backoff_ms,
            );
            (TaskInstanceStatus::RetryWait, retry_at, None)
        } else {
            (TaskInstanceStatus::Failed, ti.ready_at, Some(now_ms))
        };

        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = ?,
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                ready_at = ?,
                finished_at = ?,
                error_code = 'LEASE_EXPIRED',
                error_message = 'worker heartbeat lease expired',
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(new_status.as_str())
        .bind(new_ready_at.timestamp_millis())
        .bind(finished_at)
        .bind(now_ms)
        .bind(ti.id.to_string())
        .execute(&mut *tx)
        .await?;

        if new_status == TaskInstanceStatus::Failed
            && ti.max_attempts > 1
            && ti.attempt_count >= ti.max_attempts
        {
            if let Some(exec_meta) =
                sqlx::query("SELECT target_kind, target_id FROM executions WHERE id = ?")
                    .bind(ti.execution_id.to_string())
                    .fetch_optional(&mut *tx)
                    .await?
            {
                let target_kind: TargetKind =
                    parse_enum("executions.target_kind", exec_meta.try_get("target_kind")?)?;
                let target_id =
                    parse_uuid("executions.target_id", exec_meta.try_get("target_id")?)?;
                enqueue_alerts_tx(
                    &mut tx,
                    ti.namespace_id,
                    AlertEventKind::RetryExhausted,
                    ti.execution_id,
                    Some(ti.id),
                    target_kind,
                    target_id,
                    new_status.as_str(),
                    Some(ti.attempt_count),
                    Some(ti.max_attempts),
                    Some("worker heartbeat lease expired"),
                    now_ms,
                )
                .await?;
            }
        }

        let execution_status = recompute_execution_status_tx(
            &mut tx,
            ti.execution_id,
            now_ms,
            Some("worker heartbeat lease expired"),
        )
        .await?;

        results.push(ReapExpiredResult {
            task_instance_id: ti.id,
            attempt_id: ti.current_attempt_id,
            execution_id: ti.execution_id,
            task_status: new_status,
            execution_status,
        });
    }

    tx.commit().await?;
    Ok(results)
}

pub(super) async fn promote_due_retries(
    store: &SqliteStore,
    limit: i64,
) -> StorageResult<Vec<PromotedRetry>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let rows = sqlx::query(
        r#"
        SELECT id, target_group FROM task_instances
        WHERE status = 'retry_wait'
          AND ready_at <= ?
          AND cancel_requested_at IS NULL
        ORDER BY ready_at ASC
        LIMIT ?
        "#,
    )
    .bind(now_ms)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut promoted = Vec::with_capacity(rows.len());
    for row in rows {
        let id_str: String = row.try_get("id")?;
        let target_group: String = row.try_get("target_group")?;
        sqlx::query("UPDATE task_instances SET status = 'ready', updated_at = ? WHERE id = ?")
            .bind(now_ms)
            .bind(&id_str)
            .execute(&mut *tx)
            .await?;
        promoted.push(PromotedRetry {
            task_instance_id: parse_uuid("task_instances.id", &id_str)?,
            target_group,
        });
    }

    tx.commit().await?;
    Ok(promoted)
}

pub(super) async fn upsert_scheduler_node(
    store: &SqliteStore,
    req: UpsertSchedulerNodeRequest,
) -> StorageResult<SchedulerNode> {
    let now_ms = Utc::now().timestamp_millis();
    sqlx::query(
        r#"
        INSERT INTO scheduler_nodes (id, advertise_addr, status, version, started_at, last_heartbeat_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (id) DO UPDATE SET
            advertise_addr = excluded.advertise_addr,
            status = excluded.status,
            version = excluded.version,
            last_heartbeat_at = excluded.last_heartbeat_at
        "#,
    )
    .bind(&req.id)
    .bind(&req.advertise_addr)
    .bind(req.status.as_str())
    .bind(&req.version)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await?;

    let row = sqlx::query("SELECT * FROM scheduler_nodes WHERE id = ?")
        .bind(&req.id)
        .fetch_one(store.write_pool())
        .await?;
    row_to_scheduler_node(&row)
}

pub(super) async fn get_cluster_stats(store: &SqliteStore) -> StorageResult<ClusterStats> {
    let total_jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs")
        .fetch_one(store.read_pool())
        .await?;
    let enabled_jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE enabled = 1")
        .fetch_one(store.read_pool())
        .await?;
    let pending_executions: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM executions WHERE status = 'pending'")
            .fetch_one(store.read_pool())
            .await?;
    let running_executions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM executions WHERE status IN ('running', 'canceling')",
    )
    .fetch_one(store.read_pool())
    .await?;
    let ready_tasks: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE status = 'ready'")
            .fetch_one(store.read_pool())
            .await?;
    let running_tasks: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_instances WHERE status IN ('dispatched', 'running')",
    )
    .fetch_one(store.read_pool())
    .await?;
    let retry_wait_tasks: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE status = 'retry_wait'")
            .fetch_one(store.read_pool())
            .await?;
    let online_workers: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workers WHERE status = 'online'")
            .fetch_one(store.read_pool())
            .await?;
    let draining_workers: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workers WHERE status = 'draining'")
            .fetch_one(store.read_pool())
            .await?;
    let total_worker_slots: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(max_slots), 0) FROM workers WHERE status IN ('online', 'draining')",
    )
    .fetch_one(store.read_pool())
    .await?;
    let used_worker_slots: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(used_slots), 0) FROM workers WHERE status IN ('online', 'draining')",
    )
    .fetch_one(store.read_pool())
    .await?;
    let online_schedulers: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM scheduler_nodes WHERE status = 'online'")
            .fetch_one(store.read_pool())
            .await?;

    Ok(ClusterStats {
        total_jobs,
        enabled_jobs,
        pending_executions,
        running_executions,
        ready_tasks,
        running_tasks,
        retry_wait_tasks,
        online_workers,
        draining_workers,
        total_worker_slots,
        used_worker_slots,
        online_schedulers,
    })
}

pub(super) async fn purge_expired_history(
    store: &SqliteStore,
    cutoff: DateTime<Utc>,
    batch_size: i64,
) -> StorageResult<GcPurgeStats> {
    let limit = batch_size.clamp(1, 5000);
    let cutoff_ms = cutoff.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let del_deliveries = sqlx::query(
        r#"
        DELETE FROM alert_deliveries
        WHERE id IN (
            SELECT id FROM alert_deliveries
            WHERE status IN ('succeeded', 'failed') AND updated_at < ?
            LIMIT ?
        )
        "#,
    )
    .bind(cutoff_ms)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    sqlx::query(
        r#"
        UPDATE executions
        SET parent_execution_id = NULL
        WHERE parent_execution_id IN (
            SELECT id FROM executions
            WHERE status IN ('succeeded', 'failed', 'canceled', 'timed_out', 'skipped')
              AND COALESCE(finished_at, updated_at) < ?
            LIMIT ?
        )
        "#,
    )
    .bind(cutoff_ms)
    .bind(limit)
    .execute(&mut *tx)
    .await?;

    let del_execs = sqlx::query(
        r#"
        DELETE FROM executions
        WHERE id IN (
            SELECT id FROM executions
            WHERE status IN ('succeeded', 'failed', 'canceled', 'timed_out', 'skipped')
              AND COALESCE(finished_at, updated_at) < ?
            LIMIT ?
        )
        "#,
    )
    .bind(cutoff_ms)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    let del_audits = sqlx::query(
        r#"
        DELETE FROM audit_logs
        WHERE id IN (
            SELECT id FROM audit_logs
            WHERE created_at < ?
            LIMIT ?
        )
        "#,
    )
    .bind(cutoff_ms)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    tx.commit().await?;
    Ok(GcPurgeStats {
        deleted_executions: del_execs,
        deleted_alert_deliveries: del_deliveries,
        deleted_audit_logs: del_audits,
    })
}
