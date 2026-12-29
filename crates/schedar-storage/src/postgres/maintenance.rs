//! PostgreSQL lease reaper, retry promoter, scheduler node metadata, and cluster stats.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use schedar_core::{
    compute_retry_ready_at, AlertEventKind, ClusterStats, SchedulerNode, TargetKind,
    TaskInstanceStatus,
};
use sqlx::Row;
use uuid::Uuid;

use super::alerts::enqueue_alerts_tx;

use super::events::notify_task_ready_tx;
use super::executions::recompute_execution_status_tx;
use super::rows::{row_to_scheduler_node, row_to_task_instance};
use super::PostgresStore;
use crate::common::parse_enum;
use crate::error::StorageResult;
use crate::traits::{GcPurgeStats, PromotedRetry, ReapExpiredResult, UpsertSchedulerNodeRequest};

pub(super) async fn mark_stale_workers_offline(
    store: &PostgresStore,
    stale_after_secs: i64,
) -> StorageResult<Vec<Uuid>> {
    if stale_after_secs <= 0 {
        return Ok(Vec::new());
    }
    let ids: Vec<Uuid> = sqlx::query_scalar(
        r#"
        UPDATE workers
        SET status = 'offline',
            used_slots = 0,
            updated_at = NOW()
        WHERE status IN ('online', 'draining')
          AND last_heartbeat_at < NOW() - make_interval(secs => $1)
        RETURNING id
        "#,
    )
    .bind(stale_after_secs as f64)
    .fetch_all(store.pool())
    .await?;
    Ok(ids)
}

pub(super) async fn reap_expired_leases(
    store: &PostgresStore,
    limit: i64,
) -> StorageResult<Vec<ReapExpiredResult>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now = Utc::now();
    let mut tx = store.pool().begin().await?;

    // Lock expired rows with FOR UPDATE SKIP LOCKED
    let rows = sqlx::query(
        r#"
        SELECT * FROM task_instances
        WHERE status IN ('dispatched', 'running')
          AND lease_expires_at < NOW()
        ORDER BY lease_expires_at ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
        "#,
    )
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
                    finished_at = NOW()
                WHERE id = $1 AND status IN ('dispatched', 'running')
                "#,
            )
            .bind(attempt_id)
            .execute(&mut *tx)
            .await?;
            super::events::notify_attempt_done_tx(
                &mut tx,
                attempt_id,
                schedar_core::TaskAttemptStatus::Lost,
            )
            .await?;
        }

        let (new_status, new_ready_at, finished_at) = if ti.cancel_requested_at.is_some() {
            (TaskInstanceStatus::Canceled, ti.ready_at, Some(now))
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
            (TaskInstanceStatus::Failed, ti.ready_at, Some(now))
        };

        sqlx::query(
            r#"
            UPDATE task_instances
            SET status = $1,
                current_attempt_id = NULL,
                leased_worker_id = NULL,
                lease_expires_at = NULL,
                ready_at = $2,
                finished_at = $3,
                error_code = 'LEASE_EXPIRED',
                error_message = 'worker heartbeat lease expired',
                updated_at = NOW()
            WHERE id = $4
            "#,
        )
        .bind(new_status.as_str())
        .bind(new_ready_at)
        .bind(finished_at)
        .bind(ti.id)
        .execute(&mut *tx)
        .await?;

        if new_status == TaskInstanceStatus::Failed
            && ti.max_attempts > 1
            && ti.attempt_count >= ti.max_attempts
        {
            if let Some(exec_meta) =
                sqlx::query("SELECT target_kind, target_id FROM executions WHERE id = $1")
                    .bind(ti.execution_id)
                    .fetch_optional(&mut *tx)
                    .await?
            {
                let target_kind: TargetKind =
                    parse_enum("executions.target_kind", exec_meta.try_get("target_kind")?)?;
                let target_id: Uuid = exec_meta.try_get("target_id")?;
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
                )
                .await?;
            }
        }

        let execution_status = recompute_execution_status_tx(
            &mut tx,
            ti.execution_id,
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
    store: &PostgresStore,
    limit: i64,
) -> StorageResult<Vec<PromotedRetry>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    // Promote due retry_wait tasks back to ready
    let mut tx = store.pool().begin().await?;
    let rows = sqlx::query(
        r#"
        WITH due_retries AS (
            SELECT id
            FROM task_instances
            WHERE status = 'retry_wait'
              AND ready_at <= NOW()
              AND cancel_requested_at IS NULL
            ORDER BY ready_at ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE task_instances ti
        SET status     = 'ready',
            updated_at = NOW()
        FROM due_retries r
        WHERE ti.id = r.id
        RETURNING ti.id, ti.target_group
        "#,
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut promoted = Vec::with_capacity(rows.len());
    let mut notified_groups = HashSet::new();
    for row in rows {
        let target_group: String = row.try_get("target_group")?;
        if notified_groups.insert(target_group.clone()) {
            notify_task_ready_tx(&mut tx, &target_group).await?;
        }
        promoted.push(PromotedRetry {
            task_instance_id: row.try_get("id")?,
            target_group,
        });
    }
    tx.commit().await?;
    Ok(promoted)
}

pub(super) async fn upsert_scheduler_node(
    store: &PostgresStore,
    req: UpsertSchedulerNodeRequest,
) -> StorageResult<SchedulerNode> {
    let row = sqlx::query(
        r#"
        INSERT INTO scheduler_nodes (id, advertise_addr, status, version, started_at, last_heartbeat_at)
        VALUES ($1, $2, $3, $4, NOW(), NOW())
        ON CONFLICT (id) DO UPDATE SET
            advertise_addr = excluded.advertise_addr,
            status = excluded.status,
            version = excluded.version,
            last_heartbeat_at = NOW()
        RETURNING *
        "#,
    )
    .bind(&req.id)
    .bind(&req.advertise_addr)
    .bind(req.status.as_str())
    .bind(&req.version)
    .fetch_one(store.pool())
    .await?;
    row_to_scheduler_node(&row)
}

pub(super) async fn get_cluster_stats(store: &PostgresStore) -> StorageResult<ClusterStats> {
    let row = sqlx::query(
        r#"
        SELECT
            (SELECT COUNT(*) FROM jobs) AS total_jobs,
            (SELECT COUNT(*) FROM jobs WHERE enabled = TRUE) AS enabled_jobs,
            (SELECT COUNT(*) FROM executions WHERE status = 'pending') AS pending_executions,
            (SELECT COUNT(*) FROM executions WHERE status IN ('running', 'canceling')) AS running_executions,
            (SELECT COUNT(*) FROM task_instances WHERE status = 'ready') AS ready_tasks,
            (SELECT COUNT(*) FROM task_instances WHERE status IN ('dispatched', 'running')) AS running_tasks,
            (SELECT COUNT(*) FROM task_instances WHERE status = 'retry_wait') AS retry_wait_tasks,
            (SELECT COUNT(*) FROM workers WHERE status = 'online') AS online_workers,
            (SELECT COUNT(*) FROM workers WHERE status = 'draining') AS draining_workers,
            (SELECT COALESCE(SUM(max_slots), 0)::bigint FROM workers WHERE status IN ('online', 'draining')) AS total_worker_slots,
            (SELECT COALESCE(SUM(used_slots), 0)::bigint FROM workers WHERE status IN ('online', 'draining')) AS used_worker_slots,
            (SELECT COUNT(*) FROM scheduler_nodes WHERE status = 'online') AS online_schedulers
        "#,
    )
    .fetch_one(store.pool())
    .await?;

    Ok(ClusterStats {
        total_jobs: row.try_get("total_jobs")?,
        enabled_jobs: row.try_get("enabled_jobs")?,
        pending_executions: row.try_get("pending_executions")?,
        running_executions: row.try_get("running_executions")?,
        ready_tasks: row.try_get("ready_tasks")?,
        running_tasks: row.try_get("running_tasks")?,
        retry_wait_tasks: row.try_get("retry_wait_tasks")?,
        online_workers: row.try_get("online_workers")?,
        draining_workers: row.try_get("draining_workers")?,
        total_worker_slots: row.try_get("total_worker_slots")?,
        used_worker_slots: row.try_get("used_worker_slots")?,
        online_schedulers: row.try_get("online_schedulers")?,
    })
}

pub(super) async fn purge_expired_history(
    store: &PostgresStore,
    cutoff: DateTime<Utc>,
    batch_size: i64,
) -> StorageResult<GcPurgeStats> {
    let limit = batch_size.clamp(1, 5000);
    let mut tx = store.pool().begin().await?;

    let del_deliveries = sqlx::query(
        r#"
        DELETE FROM alert_deliveries
        WHERE id IN (
            SELECT id FROM alert_deliveries
            WHERE status IN ('succeeded', 'failed') AND updated_at < $1
            LIMIT $2
        )
        "#,
    )
    .bind(cutoff)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    sqlx::query(
        r#"
        WITH candidates AS (
            SELECT id FROM executions
            WHERE status IN ('succeeded', 'failed', 'canceled', 'timed_out', 'skipped')
              AND COALESCE(finished_at, updated_at) < $1
            LIMIT $2
        )
        UPDATE executions AS child
        SET parent_execution_id = NULL
        WHERE child.parent_execution_id IN (SELECT id FROM candidates)
        "#,
    )
    .bind(cutoff)
    .bind(limit)
    .execute(&mut *tx)
    .await?;

    let del_execs = sqlx::query(
        r#"
        DELETE FROM executions
        WHERE id IN (
            SELECT id FROM executions
            WHERE status IN ('succeeded', 'failed', 'canceled', 'timed_out', 'skipped')
              AND COALESCE(finished_at, updated_at) < $1
            LIMIT $2
        )
        "#,
    )
    .bind(cutoff)
    .bind(limit)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    let del_audits = sqlx::query(
        r#"
        DELETE FROM audit_logs
        WHERE id IN (
            SELECT id FROM audit_logs
            WHERE created_at < $1
            LIMIT $2
        )
        "#,
    )
    .bind(cutoff)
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
