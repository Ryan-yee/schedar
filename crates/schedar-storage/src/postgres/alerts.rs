//! PostgreSQL alert channel CRUD, transactional outbox enqueueing, and delivery claiming.

use chrono::Utc;
use schedar_core::{
    compute_retry_ready_at, AlertChannel, AlertDelivery, AlertDeliveryStatus, AlertEventKind,
    AlertEventPayload, TargetKind,
};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::{map_pg_conflict, PostgresStore};
use crate::common::parse_enum;
use crate::error::{StorageError, StorageResult};
use crate::traits::{
    AlertDeliveryFilter, ClaimedAlertDelivery, CompleteAlertDeliveryRequest, CreateAlertChannel,
    UpdateAlertChannel,
};

fn row_to_alert_channel(row: &PgRow) -> StorageResult<AlertChannel> {
    let kind: String = row.try_get("kind")?;
    let event_strs: Vec<String> = row.try_get("events")?;
    let events = event_strs
        .iter()
        .map(|s| parse_enum("alert_channels.events", s))
        .collect::<StorageResult<Vec<AlertEventKind>>>()?;

    Ok(AlertChannel {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        kind: parse_enum("alert_channels.kind", &kind)?,
        enabled: row.try_get("enabled")?,
        events,
        config_json: row.try_get("config_json")?,
        max_retries: row.try_get("max_retries")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn row_to_alert_delivery(row: &PgRow) -> StorageResult<AlertDelivery> {
    let event_kind: String = row.try_get("event_kind")?;
    let status: String = row.try_get("status")?;

    Ok(AlertDelivery {
        id: row.try_get("id")?,
        channel_id: row.try_get("channel_id")?,
        namespace_id: row.try_get("namespace_id")?,
        event_kind: parse_enum("alert_deliveries.event_kind", &event_kind)?,
        execution_id: row.try_get("execution_id")?,
        task_instance_id: row.try_get("task_instance_id")?,
        payload_json: row.try_get("payload_json")?,
        status: parse_enum("alert_deliveries.status", &status)?,
        attempt_count: row.try_get("attempt_count")?,
        max_attempts: row.try_get("max_attempts")?,
        next_attempt_at: row.try_get("next_attempt_at")?,
        last_http_status: row.try_get("last_http_status")?,
        last_error: row.try_get("last_error")?,
        delivered_at: row.try_get("delivered_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue_alerts_tx(
    tx: &mut Transaction<'_, Postgres>,
    namespace_id: Uuid,
    event_kind: AlertEventKind,
    execution_id: Uuid,
    task_instance_id: Option<Uuid>,
    target_kind: TargetKind,
    target_id: Uuid,
    status_str: &str,
    attempt_count: Option<i32>,
    max_attempts: Option<i32>,
    error_message: Option<&str>,
) -> StorageResult<usize> {
    let channel_rows = sqlx::query(
        r#"
        SELECT * FROM alert_channels
        WHERE namespace_id = $1
          AND enabled = TRUE
          AND $2 = ANY(events)
        "#,
    )
    .bind(namespace_id)
    .bind(event_kind.as_str())
    .fetch_all(&mut **tx)
    .await?;

    if channel_rows.is_empty() {
        return Ok(0);
    }

    let mut matched = Vec::with_capacity(channel_rows.len());
    for row in channel_rows {
        matched.push(row_to_alert_channel(&row)?);
    }

    let namespace_name: String = sqlx::query_scalar("SELECT name FROM namespaces WHERE id = $1")
        .bind(namespace_id)
        .fetch_optional(&mut **tx)
        .await?
        .unwrap_or_else(|| "default".to_string());

    let target_name: String = match target_kind {
        TargetKind::Job => sqlx::query_scalar("SELECT name FROM jobs WHERE id = $1")
            .bind(target_id)
            .fetch_optional(&mut **tx)
            .await?
            .unwrap_or_else(|| target_id.to_string()),
        TargetKind::Workflow => sqlx::query_scalar("SELECT name FROM workflows WHERE id = $1")
            .bind(target_id)
            .fetch_optional(&mut **tx)
            .await?
            .unwrap_or_else(|| target_id.to_string()),
    };

    let payload = AlertEventPayload {
        event: event_kind,
        namespace: namespace_name,
        job_id: target_id,
        job_name: target_name,
        execution_id,
        task_instance_id,
        status: status_str.to_string(),
        attempt_count,
        max_attempts,
        error_message: error_message.map(str::to_string),
        occurred_at: Utc::now(),
    };
    let payload_val = serde_json::to_value(&payload)?;

    let mut count = 0usize;
    for ch in matched {
        let delivery_id = Uuid::now_v7();
        sqlx::query(
            r#"
            INSERT INTO alert_deliveries (
                id, channel_id, namespace_id, event_kind, execution_id, task_instance_id,
                payload_json, status, attempt_count, max_attempts, next_attempt_at,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', 0, $8, NOW(), NOW(), NOW())
            "#,
        )
        .bind(delivery_id)
        .bind(ch.id)
        .bind(namespace_id)
        .bind(event_kind.as_str())
        .bind(execution_id)
        .bind(task_instance_id)
        .bind(&payload_val)
        .bind(ch.max_retries.max(1))
        .execute(&mut **tx)
        .await?;
        count += 1;
    }

    Ok(count)
}

pub(super) async fn create_alert_channel(
    store: &PostgresStore,
    req: CreateAlertChannel,
) -> StorageResult<AlertChannel> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "alert channel name cannot be empty".into(),
        ));
    }
    if req.max_retries < 1 {
        return Err(StorageError::InvalidArgument(
            "max_retries must be >= 1".into(),
        ));
    }

    let id = Uuid::now_v7();
    let events: Vec<&str> = req.events.iter().map(AlertEventKind::as_str).collect();

    let row = sqlx::query(
        r#"
        INSERT INTO alert_channels (
            id, namespace_id, name, kind, enabled, events, config_json, max_retries,
            created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW())
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(req.name.trim())
    .bind(req.kind.as_str())
    .bind(req.enabled)
    .bind(&events)
    .bind(&req.config_json)
    .bind(req.max_retries)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "alert channel already exists"))?;

    row_to_alert_channel(&row)
}

pub(super) async fn get_alert_channel(
    store: &PostgresStore,
    channel_id: Uuid,
) -> StorageResult<Option<AlertChannel>> {
    let row = sqlx::query("SELECT * FROM alert_channels WHERE id = $1")
        .bind(channel_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_alert_channel).transpose()
}

pub(super) async fn list_alert_channels(
    store: &PostgresStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<AlertChannel>> {
    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_channels
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
        ORDER BY name ASC
        "#,
    )
    .bind(namespace_id)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_alert_channel).collect()
}

pub(super) async fn update_alert_channel(
    store: &PostgresStore,
    channel_id: Uuid,
    req: UpdateAlertChannel,
) -> StorageResult<AlertChannel> {
    let mut tx = store.pool().begin().await?;
    let row = sqlx::query("SELECT * FROM alert_channels WHERE id = $1 FOR UPDATE")
        .bind(channel_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "alert_channel",
            id: channel_id.to_string(),
        })?;
    let mut existing = row_to_alert_channel(&row)?;

    if let Some(name) = req.name {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(StorageError::InvalidArgument(
                "alert channel name cannot be empty".into(),
            ));
        }
        existing.name = trimmed.to_string();
    }
    if let Some(kind) = req.kind {
        existing.kind = kind;
    }
    if let Some(enabled) = req.enabled {
        existing.enabled = enabled;
    }
    if let Some(events) = req.events {
        existing.events = events;
    }
    if let Some(config_json) = req.config_json {
        existing.config_json = config_json;
    }
    if let Some(max_retries) = req.max_retries {
        if max_retries < 1 {
            return Err(StorageError::InvalidArgument(
                "max_retries must be >= 1".into(),
            ));
        }
        existing.max_retries = max_retries;
    }

    let events: Vec<&str> = existing.events.iter().map(AlertEventKind::as_str).collect();
    let updated_row = sqlx::query(
        r#"
        UPDATE alert_channels
        SET name = $1, kind = $2, enabled = $3, events = $4, config_json = $5,
            max_retries = $6, updated_at = NOW()
        WHERE id = $7
        RETURNING *
        "#,
    )
    .bind(&existing.name)
    .bind(existing.kind.as_str())
    .bind(existing.enabled)
    .bind(&events)
    .bind(&existing.config_json)
    .bind(existing.max_retries)
    .bind(channel_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| map_pg_conflict(e, "alert channel name conflict"))?;

    tx.commit().await?;
    row_to_alert_channel(&updated_row)
}

pub(super) async fn delete_alert_channel(
    store: &PostgresStore,
    channel_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM alert_channels WHERE id = $1")
        .bind(channel_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn list_alert_deliveries(
    store: &PostgresStore,
    filter: AlertDeliveryFilter,
) -> StorageResult<Vec<AlertDelivery>> {
    let limit = filter.limit.unwrap_or(50).clamp(1, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let st = filter.status.map(|s| s.as_str().to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_deliveries
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::uuid IS NULL OR channel_id = $2)
          AND ($3::text IS NULL OR status = $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(filter.channel_id)
    .bind(&st)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_alert_delivery).collect()
}

pub(super) async fn claim_due_alert_deliveries(
    store: &PostgresStore,
    limit: i64,
    lease_secs: i64,
) -> StorageResult<Vec<ClaimedAlertDelivery>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let mut tx = store.pool().begin().await?;
    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_deliveries
        WHERE (status = 'pending' AND next_attempt_at <= NOW())
           OR (status = 'delivering' AND updated_at <= NOW() - make_interval(secs => $1))
        ORDER BY next_attempt_at ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
        "#,
    )
    .bind(lease_secs.max(1) as f64)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in rows {
        let mut delivery = row_to_alert_delivery(&row)?;
        let Some(ch_row) = sqlx::query("SELECT * FROM alert_channels WHERE id = $1")
            .bind(delivery.channel_id)
            .fetch_optional(&mut *tx)
            .await?
        else {
            continue;
        };
        let channel = row_to_alert_channel(&ch_row)?;
        let updated_at = sqlx::query_scalar(
            "UPDATE alert_deliveries SET status = 'delivering', updated_at = NOW() WHERE id = $1 RETURNING updated_at",
        )
        .bind(delivery.id)
        .fetch_one(&mut *tx)
        .await?;

        delivery.status = AlertDeliveryStatus::Delivering;
        delivery.updated_at = updated_at;
        claimed.push(ClaimedAlertDelivery { delivery, channel });
    }

    tx.commit().await?;
    Ok(claimed)
}

pub(super) async fn complete_alert_delivery(
    store: &PostgresStore,
    req: CompleteAlertDeliveryRequest,
) -> StorageResult<bool> {
    let now = Utc::now();
    let mut tx = store.pool().begin().await?;
    let Some(row) = sqlx::query(
        "SELECT attempt_count, max_attempts FROM alert_deliveries WHERE id = $1 FOR UPDATE",
    )
    .bind(req.delivery_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };

    let attempt_count = row.try_get::<i32, _>("attempt_count")? + 1;
    let max_attempts = row.try_get::<i32, _>("max_attempts")?;

    if req.succeeded {
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'succeeded',
                attempt_count = $1,
                last_http_status = $2,
                last_error = NULL,
                delivered_at = NOW(),
                updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(attempt_count)
        .bind(req.http_status)
        .bind(req.delivery_id)
        .execute(&mut *tx)
        .await?;
    } else if attempt_count >= max_attempts {
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'failed',
                attempt_count = $1,
                last_http_status = $2,
                last_error = $3,
                updated_at = NOW()
            WHERE id = $4
            "#,
        )
        .bind(attempt_count)
        .bind(req.http_status)
        .bind(&req.error_message)
        .bind(req.delivery_id)
        .execute(&mut *tx)
        .await?;
    } else {
        let next_at = compute_retry_ready_at(now, attempt_count, 5_000, 2.0, 300_000);
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'pending',
                attempt_count = $1,
                next_attempt_at = $2,
                last_http_status = $3,
                last_error = $4,
                updated_at = NOW()
            WHERE id = $5
            "#,
        )
        .bind(attempt_count)
        .bind(next_at)
        .bind(req.http_status)
        .bind(&req.error_message)
        .bind(req.delivery_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(true)
}
