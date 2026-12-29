//! Alert channels and transactional outbox delivery storage sub-trait.

use async_trait::async_trait;
use schedar_core::{
    AlertChannel, AlertChannelKind, AlertDelivery, AlertDeliveryStatus, AlertEventKind,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateAlertChannel {
    pub namespace_id: Uuid,
    pub name: String,
    pub kind: AlertChannelKind,
    pub enabled: bool,
    pub events: Vec<AlertEventKind>,
    pub config_json: serde_json::Value,
    pub max_retries: i32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateAlertChannel {
    pub name: Option<String>,
    pub kind: Option<AlertChannelKind>,
    pub enabled: Option<bool>,
    pub events: Option<Vec<AlertEventKind>>,
    pub config_json: Option<serde_json::Value>,
    pub max_retries: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AlertDeliveryFilter {
    pub namespace_id: Option<Uuid>,
    pub channel_id: Option<Uuid>,
    pub status: Option<AlertDeliveryStatus>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedAlertDelivery {
    pub delivery: AlertDelivery,
    pub channel: AlertChannel,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteAlertDeliveryRequest {
    pub delivery_id: Uuid,
    pub succeeded: bool,
    pub http_status: Option<i32>,
    pub error_message: Option<String>,
}

#[async_trait]
pub trait AlertStore: Send + Sync + 'static {
    async fn create_alert_channel(&self, _req: CreateAlertChannel) -> StorageResult<AlertChannel> {
        Err(StorageError::Internal(
            "alert channels are not supported by this storage implementation".into(),
        ))
    }

    async fn get_alert_channel(&self, _channel_id: Uuid) -> StorageResult<Option<AlertChannel>> {
        Ok(None)
    }

    async fn list_alert_channels(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<AlertChannel>> {
        Ok(Vec::new())
    }

    async fn update_alert_channel(
        &self,
        _channel_id: Uuid,
        _req: UpdateAlertChannel,
    ) -> StorageResult<AlertChannel> {
        Err(StorageError::Internal(
            "alert channels are not supported by this storage implementation".into(),
        ))
    }

    async fn delete_alert_channel(&self, _channel_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn list_alert_deliveries(
        &self,
        _filter: AlertDeliveryFilter,
    ) -> StorageResult<Vec<AlertDelivery>> {
        Ok(Vec::new())
    }

    async fn claim_due_alert_deliveries(
        &self,
        _limit: i64,
        _lease_secs: i64,
    ) -> StorageResult<Vec<ClaimedAlertDelivery>> {
        Ok(Vec::new())
    }

    async fn complete_alert_delivery(
        &self,
        _req: CompleteAlertDeliveryRequest,
    ) -> StorageResult<bool> {
        Ok(false)
    }
}
