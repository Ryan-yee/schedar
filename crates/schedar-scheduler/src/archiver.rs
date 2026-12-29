//! Background task log archiver moving finished attempts from DB chunks to cold object storage.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use schedar_storage::{encode_log_chunks_ndjson, ExecutionStore, LogArchiveStore};
use tokio_util::sync::CancellationToken;

/// Configuration for the background log archival loop.
#[derive(Debug, Clone)]
pub struct LogArchiverConfig {
    pub poll_interval: Duration,
    pub archive_after: Duration,
    pub batch_size: i64,
}

impl Default for LogArchiverConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(30),
            archive_after: Duration::from_secs(3600),
            batch_size: 50,
        }
    }
}

/// Periodically archives finished `task_attempts` whose logs are still stored in `task_log_chunks`.
pub async fn run_log_archiver_loop(
    storage: Arc<dyn ExecutionStore>,
    archive: Arc<dyn LogArchiveStore>,
    config: LogArchiverConfig,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(config.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        poll_interval_secs = config.poll_interval.as_secs(),
        archive_after_secs = config.archive_after.as_secs(),
        "log archiver started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("log archiver shutting down");
                break;
            }
            _ = ticker.tick() => {
                archive_due_attempts(&*storage, &*archive, &config).await;
            }
        }
    }
}

/// Runs one archival pass (public for deterministic testing).
pub async fn archive_due_attempts(
    storage: &dyn ExecutionStore,
    archive: &dyn LogArchiveStore,
    config: &LogArchiverConfig,
) -> usize {
    let cutoff = Utc::now()
        - chrono::Duration::from_std(config.archive_after)
            .unwrap_or_else(|_| chrono::Duration::seconds(3600));
    let attempts = match storage
        .list_archivable_attempts(cutoff, config.batch_size)
        .await
    {
        Ok(list) => list,
        Err(err) => {
            tracing::warn!(error = %err, "failed to list archivable task attempts");
            return 0;
        }
    };

    let mut archived_count = 0usize;
    for attempt in attempts {
        let mut all_chunks = Vec::new();
        let mut after_seq = None;
        let mut read_failed = false;

        loop {
            match storage.list_log_chunks(attempt.id, after_seq, 1000).await {
                Ok(page) => {
                    let len = page.len();
                    if let Some(last) = page.last() {
                        after_seq = Some(last.seq);
                    }
                    all_chunks.extend(page);
                    if len < 1000 {
                        break;
                    }
                }
                Err(err) => {
                    tracing::warn!(attempt_id = %attempt.id, error = %err, "failed to read log chunks for archival");
                    read_failed = true;
                    break;
                }
            }
        }

        if read_failed || all_chunks.is_empty() {
            continue;
        }

        let payload = match encode_log_chunks_ndjson(&all_chunks) {
            Ok(bytes) => bytes,
            Err(err) => {
                tracing::warn!(attempt_id = %attempt.id, error = %err, "failed to encode archived log NDJSON");
                metrics::counter!("schedar_log_archives_total", "status" => "error").increment(1);
                continue;
            }
        };

        let key = format!("logs/{}/{}.ndjson", attempt.execution_id, attempt.id);
        match archive.put_object(&key, payload).await {
            Ok(uri) => {
                if let Err(err) = storage.mark_attempt_logs_archived(attempt.id, &uri).await {
                    tracing::warn!(attempt_id = %attempt.id, uri = %uri, error = %err, "failed to mark attempt logs archived");
                    metrics::counter!("schedar_log_archives_total", "status" => "error")
                        .increment(1);
                } else {
                    metrics::counter!("schedar_log_archives_total", "status" => "ok").increment(1);
                    archived_count += 1;
                }
            }
            Err(err) => {
                tracing::warn!(attempt_id = %attempt.id, error = %err, "failed to upload archived logs");
                metrics::counter!("schedar_log_archives_total", "status" => "error").increment(1);
            }
        }
    }

    archived_count
}
