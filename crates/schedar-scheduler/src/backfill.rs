//! Background loop advancing active batch backfills within `max_active_runs`.

use std::sync::Arc;
use std::time::Duration;

use schedar_storage::BackfillStore;
use tokio_util::sync::CancellationToken;

use crate::hub::ControlHub;

/// Configuration for the backfill advancement loop.
#[derive(Debug, Clone)]
pub struct BackfillLoopConfig {
    pub poll_interval: Duration,
    pub batch_size: i64,
}

impl Default for BackfillLoopConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            batch_size: 32,
        }
    }
}

/// Periodically advances active backfills and wakes the dispatcher when new tasks become ready.
pub async fn run_backfill_loop(
    storage: Arc<dyn BackfillStore>,
    hub: ControlHub,
    config: BackfillLoopConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("backfill loop shutting down");
                break;
            }
            _ = ticker.tick() => {
                match storage.advance_active_backfills(config.batch_size).await {
                    Ok(ready_count) => {
                        if ready_count > 0 {
                            tracing::debug!(ready_count, "backfill loop activated ready tasks");
                            hub.notify_task_ready();
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to advance active backfills");
                    }
                }
            }
        }
    }
}
