//! Asynchronous alert outbox dispatcher delivering Webhook, Feishu, Slack, and DingTalk notifications.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use schedar_core::{prepare_alert_request, AlertEventPayload};
use schedar_storage::{AlertStore, ClaimedAlertDelivery, CompleteAlertDeliveryRequest};
use tokio_util::sync::CancellationToken;

/// Configuration for the background alert outbox dispatcher.
#[derive(Debug, Clone)]
pub struct AlertDispatcherConfig {
    pub poll_interval: Duration,
    pub batch_size: i64,
    pub http_timeout: Duration,
    pub lease_secs: i64,
}

impl Default for AlertDispatcherConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            batch_size: 50,
            http_timeout: Duration::from_secs(10),
            lease_secs: 60,
        }
    }
}

/// Runs the alert outbox delivery loop until `shutdown` is cancelled.
pub async fn run_alert_dispatcher_loop(
    storage: Arc<dyn AlertStore>,
    config: AlertDispatcherConfig,
    shutdown: CancellationToken,
) {
    let client = match Client::builder().timeout(config.http_timeout).build() {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(error = %err, "failed to build HTTP client for alert dispatcher");
            return;
        }
    };

    let mut ticker = tokio::time::interval(config.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        poll_interval_ms = config.poll_interval.as_millis() as u64,
        batch_size = config.batch_size,
        "alert dispatcher started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("alert dispatcher shutting down");
                break;
            }
            _ = ticker.tick() => {
                dispatch_due_alerts(&*storage, &client, &config).await;
            }
        }
    }
}

/// Claims and delivers a single batch of due alert notifications (public for deterministic testing).
pub async fn dispatch_due_alerts(
    storage: &dyn AlertStore,
    client: &Client,
    config: &AlertDispatcherConfig,
) -> usize {
    let claimed = match storage
        .claim_due_alert_deliveries(config.batch_size, config.lease_secs)
        .await
    {
        Ok(items) => items,
        Err(err) => {
            tracing::warn!(error = %err, "failed to claim due alert deliveries");
            return 0;
        }
    };

    let count = claimed.len();
    for item in claimed {
        deliver_one(storage, client, item).await;
    }
    count
}

async fn deliver_one(storage: &dyn AlertStore, client: &Client, item: ClaimedAlertDelivery) {
    let delivery_id = item.delivery.id;
    let kind_label = item.channel.kind.as_str();

    let payload: AlertEventPayload = match serde_json::from_value(item.delivery.payload_json) {
        Ok(p) => p,
        Err(err) => {
            complete_failed(
                storage,
                delivery_id,
                kind_label,
                None,
                format!("invalid alert payload JSON: {err}"),
            )
            .await;
            return;
        }
    };

    let prepared = match prepare_alert_request(&item.channel, &payload, Utc::now()) {
        Ok(req) => req,
        Err(err) => {
            complete_failed(storage, delivery_id, kind_label, None, err.to_string()).await;
            return;
        }
    };

    let mut headers = HeaderMap::new();
    for (k, v) in &prepared.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(name, val);
        }
    }

    let body_bytes = match serde_json::to_vec(&prepared.body) {
        Ok(b) => b,
        Err(err) => {
            complete_failed(
                storage,
                delivery_id,
                kind_label,
                None,
                format!("failed to encode alert request body: {err}"),
            )
            .await;
            return;
        }
    };

    match client
        .post(&prepared.url)
        .headers(headers)
        .body(body_bytes)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let code = i32::from(status.as_u16());
            if status.is_success() {
                metrics::counter!(
                    "schedar_alert_deliveries_total",
                    "kind" => kind_label,
                    "status" => "succeeded"
                )
                .increment(1);
                if let Err(err) = storage
                    .complete_alert_delivery(CompleteAlertDeliveryRequest {
                        delivery_id,
                        succeeded: true,
                        http_status: Some(code),
                        error_message: None,
                    })
                    .await
                {
                    tracing::warn!(delivery_id = %delivery_id, error = %err, "failed to mark alert delivery succeeded");
                }
            } else {
                let text = resp.text().await.unwrap_or_default();
                let snippet: String = text.chars().take(512).collect();
                let msg = if snippet.is_empty() {
                    format!("HTTP {code}")
                } else {
                    format!("HTTP {code}: {snippet}")
                };
                complete_failed(storage, delivery_id, kind_label, Some(code), msg).await;
            }
        }
        Err(err) => {
            complete_failed(storage, delivery_id, kind_label, None, err.to_string()).await;
        }
    }
}

async fn complete_failed(
    storage: &dyn AlertStore,
    delivery_id: uuid::Uuid,
    kind_label: &'static str,
    http_status: Option<i32>,
    error_message: String,
) {
    metrics::counter!(
        "schedar_alert_deliveries_total",
        "kind" => kind_label,
        "status" => "failed"
    )
    .increment(1);
    tracing::warn!(
        delivery_id = %delivery_id,
        kind = kind_label,
        http_status = ?http_status,
        error = %error_message,
        "alert delivery attempt failed"
    );
    if let Err(err) = storage
        .complete_alert_delivery(CompleteAlertDeliveryRequest {
            delivery_id,
            succeeded: false,
            http_status,
            error_message: Some(error_message),
        })
        .await
    {
        tracing::warn!(delivery_id = %delivery_id, error = %err, "failed to persist alert delivery failure");
    }
}
