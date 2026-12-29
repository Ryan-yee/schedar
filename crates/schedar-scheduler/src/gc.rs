//! Background history retention garbage collector loop.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use schedar_storage::ExecutionStore;
use tokio_util::sync::CancellationToken;

/// Configuration for the history retention GC loop.
#[derive(Debug, Clone)]
pub struct GcConfig {
    pub retention_days: u32,
    pub interval: Duration,
    pub batch_size: i64,
}

/// Periodically deletes terminal executions, alert deliveries, and audit logs older than
/// `retention_days`. Disabled when `retention_days == 0`.
pub async fn run_gc_loop(
    storage: Arc<dyn ExecutionStore>,
    config: GcConfig,
    shutdown: CancellationToken,
) {
    if config.retention_days == 0 {
        return;
    }

    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        retention_days = config.retention_days,
        interval_secs = config.interval.as_secs(),
        "history GC loop started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("history GC loop shutting down");
                break;
            }
            _ = ticker.tick() => {
                let cutoff = Utc::now() - chrono::Duration::days(i64::from(config.retention_days));
                match storage.purge_expired_history(cutoff, config.batch_size).await {
                    Ok(stats) => {
                        if stats.deleted_executions > 0 {
                            metrics::counter!("schedar_gc_purged_total", "resource" => "executions")
                                .increment(stats.deleted_executions);
                        }
                        if stats.deleted_alert_deliveries > 0 {
                            metrics::counter!(
                                "schedar_gc_purged_total",
                                "resource" => "alert_deliveries"
                            )
                            .increment(stats.deleted_alert_deliveries);
                        }
                        if stats.deleted_audit_logs > 0 {
                            metrics::counter!("schedar_gc_purged_total", "resource" => "audit_logs")
                                .increment(stats.deleted_audit_logs);
                        }
                        let total = stats.deleted_executions
                            + stats.deleted_alert_deliveries
                            + stats.deleted_audit_logs;
                        if total > 0 {
                            tracing::info!(
                                deleted_executions = stats.deleted_executions,
                                deleted_alert_deliveries = stats.deleted_alert_deliveries,
                                deleted_audit_logs = stats.deleted_audit_logs,
                                cutoff = %cutoff,
                                "purged expired history rows"
                            );
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to purge expired history");
                    }
                }
            }
        }
    }
}
