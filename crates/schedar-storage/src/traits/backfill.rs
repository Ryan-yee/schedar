//! Batch cron window backfill storage sub-trait.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{Backfill, BackfillOrder, TargetKind};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBackfill {
    pub namespace_id: Uuid,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    pub order_dir: BackfillOrder,
    pub max_active_runs: i32,
    pub reprocess_existing: bool,
    pub params_override: serde_json::Value,
    pub slots: Vec<DateTime<Utc>>,
    pub created_by: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackfillFilter {
    pub namespace_id: Option<Uuid>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[async_trait]
pub trait BackfillStore: Send + Sync + 'static {
    async fn create_backfill(&self, _req: CreateBackfill) -> StorageResult<Backfill> {
        Err(StorageError::Internal(
            "backfills are not supported by this storage implementation".into(),
        ))
    }

    async fn get_backfill(&self, _backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        Ok(None)
    }

    async fn list_backfills(&self, _filter: BackfillFilter) -> StorageResult<Vec<Backfill>> {
        Ok(Vec::new())
    }

    async fn cancel_backfill(&self, _backfill_id: Uuid) -> StorageResult<Option<Backfill>> {
        Ok(None)
    }

    async fn advance_active_backfills(&self, _limit: i64) -> StorageResult<usize> {
        Ok(0)
    }
}
