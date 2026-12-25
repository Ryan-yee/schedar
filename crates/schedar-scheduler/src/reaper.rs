//! Lease reaper, retry-wait promoter, and scheduler node heartbeat loop.

use std::sync::Arc;
use std::time::Duration;

use schedar_core::WorkerStatus;
use schedar_storage::{Storage, UpsertSchedulerNodeRequest};
use tokio_util::sync::CancellationToken;

use crate::hub::ControlHub;

/// Configuration subset used by the Lease Reaper and scheduler heartbeat loop.
#[derive(Debug, Clone)]
pub struct ReaperConfig {
    pub scheduler_id: String,
    pub advertise_addr: String,
    pub version: String,
    pub interval: Duration,
    pub batch_size: i64,
    pub scheduler_heartbeat_interval: Duration,
}

/// Runs periodic lease reaping and due retry promotion until `shutdown` is cancelled.
pub async fn run_reaper_loop(
    storage: Arc<dyn Storage>,
    hub: ControlHub,
    config: ReaperConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        interval_ms = config.interval.as_millis() as u64,
        batch_size = config.batch_size,
        "lease reaper started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("lease reaper shutting down");
                break;
            }
            _ = ticker.tick() => {
                reap_and_promote(&*storage, &hub, config.batch_size).await;
            }
        }
    }
}

async fn reap_and_promote(storage: &dyn Storage, hub: &ControlHub, batch_size: i64) {
    match storage.reap_expired_leases(batch_size).await {
        Ok(reaped) if !reaped.is_empty() => {
            metrics::counter!("schedar_lease_failovers_total").increment(reaped.len() as u64);
            tracing::warn!(count = reaped.len(), "reaped expired task leases");
            if reaped.iter().any(|r| r.execution_status.is_terminal()) {
                hub.notify_task_ready();
            }
        }
        Ok(_) => {}
        Err(err) => {
            tracing::warn!(error = %err, "failed to reap expired leases");
        }
    }

    match storage.promote_due_retries(batch_size).await {
        Ok(promoted) if !promoted.is_empty() => {
            tracing::info!(
                count = promoted.len(),
                "promoted due retry_wait tasks to ready"
            );
            hub.notify_task_ready();
        }
        Ok(_) => {}
        Err(err) => {
            tracing::warn!(error = %err, "failed to promote due retries");
        }
    }
}

/// Periodically refreshes `scheduler_nodes` liveness and prunes idle log channels.
pub async fn run_scheduler_heartbeat_loop(
    storage: Arc<dyn Storage>,
    hub: ControlHub,
    config: ReaperConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.scheduler_heartbeat_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            _ = ticker.tick() => {
                let req = UpsertSchedulerNodeRequest {
                    id: config.scheduler_id.clone(),
                    advertise_addr: config.advertise_addr.clone(),
                    status: WorkerStatus::Online,
                    version: config.version.clone(),
                };
                if let Err(err) = storage.upsert_scheduler_node(req).await {
                    tracing::warn!(error = %err, "failed to update scheduler node heartbeat");
                }
                hub.log_hub().cleanup_idle_channels().await;
            }
        }
    }
}
