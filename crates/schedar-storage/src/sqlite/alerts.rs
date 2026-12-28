//! SQLite alert channel CRUD, transactional outbox enqueueing, and delivery claiming.

use chrono::{DateTime, Utc};
use schedar_core::{
    compute_retry_ready_at, AlertChannel, AlertChannelKind, AlertDelivery, AlertDeliveryStatus,
    AlertEventKind, AlertEventPayload, TargetKind,
};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::{map_sqlite_conflict, SqliteStore};
use crate::common::{ms_to_dt, opt_ms_to_dt, parse_enum, parse_json, parse_opt_uuid, parse_uuid};
use crate::error::{StorageError, StorageResult};
use crate::traits::{
    AlertDeliveryFilter, ClaimedAlertDelivery, CompleteAlertDeliveryRequest, CreateAlertChannel,
    UpdateAlertChannel,
};

fn row_to_alert_channel(row: &SqliteRow) -> StorageResult<AlertChannel> {
    let kind: String = row.try_get("kind")?;
    let enabled: i64 = row.try_get("enabled")?;
    let events_raw: String = row.try_get("events")?;
    let event_strs: Vec<String> = serde_json::from_str(&events_raw)
        .map_err(|e| StorageError::Internal(format!("invalid alert_channels.events JSON: {e}")))?;
    let events = event_strs
        .iter()
        .map(|s| parse_enum("alert_channels.events", s))
        .collect::<StorageResult<Vec<AlertEventKind>>>()?;
    let config_raw: String = row.try_get("config_json")?;

    Ok(AlertChannel {
        id: parse_uuid("alert_channels.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("alert_channels.namespace_id", row.try_get("namespace_id")?)?,
        name: row.try_get("name")?,
        kind: parse_enum("alert_channels.kind", &kind)?,
        enabled: enabled != 0,
        events,
        config_json: parse_json("alert_channels.config_json", &config_raw)?,
        max_retries: row.try_get::<i64, _>("max_retries")? as i32,
        created_at: ms_to_dt("alert_channels.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("alert_channels.updated_at", row.try_get("updated_at")?)?,
    })
}

fn row_to_alert_delivery(row: &SqliteRow) -> StorageResult<AlertDelivery> {
    let event_kind: String = row.try_get("event_kind")?;
    let status: String = row.try_get("status")?;
    let payload_raw: String = row.try_get("payload_json")?;
    let last_http_status: Option<i64> = row.try_get("last_http_status")?;

    Ok(AlertDelivery {
        id: parse_uuid("alert_deliveries.id", row.try_get("id")?)?,
        channel_id: parse_uuid("alert_deliveries.channel_id", row.try_get("channel_id")?)?,
        namespace_id: parse_uuid(
            "alert_deliveries.namespace_id",
            row.try_get("namespace_id")?,
        )?,
        event_kind: parse_enum("alert_deliveries.event_kind", &event_kind)?,
        execution_id: parse_uuid(
            "alert_deliveries.execution_id",
            row.try_get("execution_id")?,
        )?,
        task_instance_id: parse_opt_uuid(
            "alert_deliveries.task_instance_id",
            row.try_get("task_instance_id")?,
        )?,
        payload_json: parse_json("alert_deliveries.payload_json", &payload_raw)?,
        status: parse_enum("alert_deliveries.status", &status)?,
        attempt_count: row.try_get::<i64, _>("attempt_count")? as i32,
        max_attempts: row.try_get::<i64, _>("max_attempts")? as i32,
        next_attempt_at: ms_to_dt(
            "alert_deliveries.next_attempt_at",
            row.try_get("next_attempt_at")?,
        )?,
        last_http_status: last_http_status.map(|v| v as i32),
        last_error: row.try_get("last_error")?,
        delivered_at: opt_ms_to_dt(
            "alert_deliveries.delivered_at",
            row.try_get("delivered_at")?,
        )?,
        created_at: ms_to_dt("alert_deliveries.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("alert_deliveries.updated_at", row.try_get("updated_at")?)?,
    })
}

fn events_to_json(events: &[AlertEventKind]) -> StorageResult<String> {
    let vals: Vec<&str> = events.iter().map(AlertEventKind::as_str).collect();
    Ok(serde_json::to_string(&vals)?)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue_alerts_tx(
    tx: &mut Transaction<'_, Sqlite>,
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
    now_ms: i64,
) -> StorageResult<usize> {
    let channel_rows = sqlx::query(
        r#"
        SELECT * FROM alert_channels
        WHERE namespace_id = ? AND enabled = 1
        "#,
    )
    .bind(namespace_id.to_string())
    .fetch_all(&mut **tx)
    .await?;

    if channel_rows.is_empty() {
        return Ok(0);
    }

    let mut matched = Vec::new();
    for row in channel_rows {
        let ch = row_to_alert_channel(&row)?;
        if ch.events.contains(&event_kind) {
            matched.push(ch);
        }
    }
    if matched.is_empty() {
        return Ok(0);
    }

    let namespace_name: String = sqlx::query_scalar("SELECT name FROM namespaces WHERE id = ?")
        .bind(namespace_id.to_string())
        .fetch_optional(&mut **tx)
        .await?
        .unwrap_or_else(|| "default".to_string());

    let target_name: String = match target_kind {
        TargetKind::Job => sqlx::query_scalar("SELECT name FROM jobs WHERE id = ?")
            .bind(target_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .unwrap_or_else(|| target_id.to_string()),
        TargetKind::Workflow => sqlx::query_scalar("SELECT name FROM workflows WHERE id = ?")
            .bind(target_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
            .unwrap_or_else(|| target_id.to_string()),
    };

    let occurred_at = DateTime::from_timestamp_millis(now_ms).unwrap_or_else(Utc::now);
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
        occurred_at,
    };
    let payload_str = serde_json::to_string(&payload)?;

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
            VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?)
            "#,
        )
        .bind(delivery_id.to_string())
        .bind(ch.id.to_string())
        .bind(namespace_id.to_string())
        .bind(event_kind.as_str())
        .bind(execution_id.to_string())
        .bind(task_instance_id.map(|id| id.to_string()))
        .bind(&payload_str)
        .bind(ch.max_retries.max(1))
        .bind(now_ms)
        .bind(now_ms)
        .bind(now_ms)
        .execute(&mut **tx)
        .await?;
        count += 1;
    }

    Ok(count)
}

pub(super) async fn create_alert_channel(
    store: &SqliteStore,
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
    let now_ms = Utc::now().timestamp_millis();
    let events_str = events_to_json(&req.events)?;
    let config_str = serde_json::to_string(&req.config_json)?;

    sqlx::query(
        r#"
        INSERT INTO alert_channels (
            id, namespace_id, name, kind, enabled, events, config_json, max_retries,
            created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(req.name.trim())
    .bind(req.kind.as_str())
    .bind(if req.enabled { 1_i64 } else { 0_i64 })
    .bind(&events_str)
    .bind(&config_str)
    .bind(req.max_retries)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "alert channel already exists"))?;

    let row = sqlx::query("SELECT * FROM alert_channels WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_alert_channel(&row)
}

pub(super) async fn get_alert_channel(
    store: &SqliteStore,
    channel_id: Uuid,
) -> StorageResult<Option<AlertChannel>> {
    let row = sqlx::query("SELECT * FROM alert_channels WHERE id = ?")
        .bind(channel_id.to_string())
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_alert_channel).transpose()
}

pub(super) async fn list_alert_channels(
    store: &SqliteStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<AlertChannel>> {
    let ns = namespace_id.map(|id| id.to_string());
    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_channels
        WHERE (? IS NULL OR namespace_id = ?)
        ORDER BY name ASC
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_alert_channel).collect()
}

pub(super) async fn update_alert_channel(
    store: &SqliteStore,
    channel_id: Uuid,
    req: UpdateAlertChannel,
) -> StorageResult<AlertChannel> {
    let mut tx = store.begin_immediate().await?;
    let row = sqlx::query("SELECT * FROM alert_channels WHERE id = ?")
        .bind(channel_id.to_string())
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

    let now_ms = Utc::now().timestamp_millis();
    let events_str = events_to_json(&existing.events)?;
    let config_str = serde_json::to_string(&existing.config_json)?;

    sqlx::query(
        r#"
        UPDATE alert_channels
        SET name = ?, kind = ?, enabled = ?, events = ?, config_json = ?, max_retries = ?, updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(&existing.name)
    .bind(existing.kind.as_str())
    .bind(if existing.enabled { 1_i64 } else { 0_i64 })
    .bind(&events_str)
    .bind(&config_str)
    .bind(existing.max_retries)
    .bind(now_ms)
    .bind(channel_id.to_string())
    .execute(&mut *tx)
    .await
    .map_err(|e| map_sqlite_conflict(e, "alert channel name conflict"))?;

    let updated_row = sqlx::query("SELECT * FROM alert_channels WHERE id = ?")
        .bind(channel_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    row_to_alert_channel(&updated_row)
}

pub(super) async fn delete_alert_channel(
    store: &SqliteStore,
    channel_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM alert_channels WHERE id = ?")
        .bind(channel_id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn list_alert_deliveries(
    store: &SqliteStore,
    filter: AlertDeliveryFilter,
) -> StorageResult<Vec<AlertDelivery>> {
    let limit = filter.limit.unwrap_or(50).clamp(1, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|id| id.to_string());
    let ch = filter.channel_id.map(|id| id.to_string());
    let st = filter.status.map(|s| s.as_str().to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_deliveries
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR channel_id = ?)
          AND (? IS NULL OR status = ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(&ch)
    .bind(&ch)
    .bind(&st)
    .bind(&st)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_alert_delivery).collect()
}

pub(super) async fn claim_due_alert_deliveries(
    store: &SqliteStore,
    limit: i64,
    lease_secs: i64,
) -> StorageResult<Vec<ClaimedAlertDelivery>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let now_ms = Utc::now().timestamp_millis();
    let stale_before_ms = now_ms - lease_secs.max(1).saturating_mul(1000);
    let mut tx = store.begin_immediate().await?;

    let rows = sqlx::query(
        r#"
        SELECT * FROM alert_deliveries
        WHERE (status = 'pending' AND next_attempt_at <= ?)
           OR (status = 'delivering' AND updated_at <= ?)
        ORDER BY next_attempt_at ASC
        LIMIT ?
        "#,
    )
    .bind(now_ms)
    .bind(stale_before_ms)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in rows {
        let mut delivery = row_to_alert_delivery(&row)?;
        let Some(ch_row) = sqlx::query("SELECT * FROM alert_channels WHERE id = ?")
            .bind(delivery.channel_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
        else {
            continue;
        };
        let channel = row_to_alert_channel(&ch_row)?;
        sqlx::query(
            "UPDATE alert_deliveries SET status = 'delivering', updated_at = ? WHERE id = ?",
        )
        .bind(now_ms)
        .bind(delivery.id.to_string())
        .execute(&mut *tx)
        .await?;

        delivery.status = AlertDeliveryStatus::Delivering;
        delivery.updated_at = DateTime::from_timestamp_millis(now_ms).unwrap_or_else(Utc::now);
        claimed.push(ClaimedAlertDelivery { delivery, channel });
    }

    tx.commit().await?;
    Ok(claimed)
}

pub(super) async fn complete_alert_delivery(
    store: &SqliteStore,
    req: CompleteAlertDeliveryRequest,
) -> StorageResult<bool> {
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut tx = store.begin_immediate().await?;

    let Some(row) =
        sqlx::query("SELECT attempt_count, max_attempts FROM alert_deliveries WHERE id = ?")
            .bind(req.delivery_id.to_string())
            .fetch_optional(&mut *tx)
            .await?
    else {
        tx.commit().await?;
        return Ok(false);
    };
    let attempt_count = (row.try_get::<i64, _>("attempt_count")? as i32) + 1;
    let max_attempts = row.try_get::<i64, _>("max_attempts")? as i32;

    if req.succeeded {
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'succeeded',
                attempt_count = ?,
                last_http_status = ?,
                last_error = NULL,
                delivered_at = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(attempt_count)
        .bind(req.http_status)
        .bind(now_ms)
        .bind(now_ms)
        .bind(req.delivery_id.to_string())
        .execute(&mut *tx)
        .await?;
    } else if attempt_count >= max_attempts {
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'failed',
                attempt_count = ?,
                last_http_status = ?,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(attempt_count)
        .bind(req.http_status)
        .bind(&req.error_message)
        .bind(now_ms)
        .bind(req.delivery_id.to_string())
        .execute(&mut *tx)
        .await?;
    } else {
        let next_at = compute_retry_ready_at(now, attempt_count, 5_000, 2.0, 300_000);
        sqlx::query(
            r#"
            UPDATE alert_deliveries
            SET status = 'pending',
                attempt_count = ?,
                next_attempt_at = ?,
                last_http_status = ?,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(attempt_count)
        .bind(next_at.timestamp_millis())
        .bind(req.http_status)
        .bind(&req.error_message)
        .bind(now_ms)
        .bind(req.delivery_id.to_string())
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(true)
}

#[allow(dead_code)]
fn _kind_guard(_: AlertChannelKind) {}
