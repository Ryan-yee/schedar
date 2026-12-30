//! Configuration for the Schedar scheduler engine.

use std::sync::Arc;
use std::time::Duration;

use schedar_core::{
    new_id, MasterKeyRing, CLAIM_TTL_SECS, DISPATCH_ACK_TIMEOUT_SECS, HEARTBEAT_INTERVAL_SECS,
    LEASE_TTL_SECS, PREFETCH_WINDOW_SECS,
};
use schedar_storage::LogArchiveStore;

/// Configuration for the Schedar scheduler engine.
#[derive(Clone)]
pub struct SchedulerConfig {
    pub scheduler_id: String,
    pub advertise_addr: String,
    pub version: String,
    pub worker_token: Option<String>,
    pub secret_master_key: Option<Arc<MasterKeyRing>>,
    pub log_archive: Option<Arc<dyn LogArchiveStore>>,
    pub log_archive_after: Duration,
    pub log_archive_interval: Duration,
    pub prefetch_window_secs: i64,
    pub claim_ttl_secs: i64,
    pub trigger_poll_interval: Duration,
    pub trigger_batch_size: i64,
    pub dispatch_poll_interval: Duration,
    pub dispatch_ack_timeout_secs: i64,
    pub reaper_interval: Duration,
    pub reaper_batch_size: i64,
    pub heartbeat_interval_secs: i64,
    pub lease_ttl_secs: i64,
    pub scheduler_heartbeat_interval: Duration,
    pub go_away_reconnect_delay_ms: u32,
    pub alert_poll_interval: Duration,
    pub backfill_poll_interval: Duration,
    pub retention_days: u32,
    pub gc_interval: Duration,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        let short_id = new_id().to_string();
        Self {
            scheduler_id: format!("schedar-{}", &short_id[..8]),
            advertise_addr: "127.0.0.1:50051".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            worker_token: None,
            secret_master_key: None,
            log_archive: None,
            log_archive_after: Duration::from_secs(3600),
            log_archive_interval: Duration::from_secs(30),
            prefetch_window_secs: PREFETCH_WINDOW_SECS,
            claim_ttl_secs: CLAIM_TTL_SECS,
            trigger_poll_interval: Duration::from_millis(500),
            trigger_batch_size: 100,
            dispatch_poll_interval: Duration::from_millis(500),
            dispatch_ack_timeout_secs: DISPATCH_ACK_TIMEOUT_SECS,
            reaper_interval: Duration::from_secs(1),
            reaper_batch_size: 100,
            heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
            lease_ttl_secs: LEASE_TTL_SECS,
            scheduler_heartbeat_interval: Duration::from_secs(10),
            go_away_reconnect_delay_ms: 1_000,
            alert_poll_interval: Duration::from_secs(1),
            backfill_poll_interval: Duration::from_secs(1),
            retention_days: 0,
            gc_interval: Duration::from_secs(3600),
        }
    }
}
