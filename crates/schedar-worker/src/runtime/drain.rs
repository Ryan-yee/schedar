use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use schedar_proto::v1;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{wrap_worker_message, DrainState, WorkerAgent};

impl WorkerAgent {
    pub(super) fn begin_drain(
        &self,
        control_tx: &mpsc::Sender<v1::WorkerMessage>,
        drain_state: &mut DrainState,
    ) {
        self.draining.store(true, Ordering::SeqCst);
        if drain_state.deadline.is_none() {
            drain_state.deadline =
                Some(Instant::now() + Duration::from_millis(self.config.shutdown_grace_period_ms));
        }
        if !drain_state.msg_queued {
            drain_state.msg_queued = true;
            let drain_msg =
                wrap_worker_message(v1::worker_message::Payload::Drain(v1::DrainRequest {
                    reason: "shutdown".to_string(),
                }));
            let _ = control_tx.try_send(drain_msg);
        }
        info!(
            worker_key = %self.config.worker_key,
            active_tasks = self.active_task_count(),
            grace_ms = self.config.shutdown_grace_period_ms,
            "worker entering draining state"
        );
    }

    pub(super) async fn sleep_or_drain(
        &self,
        delay: Duration,
        shutdown: &CancellationToken,
        control_tx: &mpsc::Sender<v1::WorkerMessage>,
        drain_state: &mut DrainState,
    ) -> bool {
        if self.draining.load(Ordering::SeqCst) {
            return self.wait_or_cancel_remaining(drain_state).await;
        }

        tokio::select! {
            _ = tokio::time::sleep(delay) => false,
            _ = shutdown.cancelled() => {
                self.begin_drain(control_tx, drain_state);
                self.wait_or_cancel_remaining(drain_state).await
            }
        }
    }

    pub(super) async fn wait_or_cancel_remaining(&self, drain_state: &mut DrainState) -> bool {
        let deadline = drain_state.deadline.unwrap_or_else(|| {
            Instant::now() + Duration::from_millis(self.config.shutdown_grace_period_ms)
        });

        while self.active_task_count() > 0 {
            let now = Instant::now();
            if now >= deadline {
                if !drain_state.force_cancel_sent {
                    drain_state.force_cancel_sent = true;
                    let remaining = self.active_attempt_ids();
                    warn!(
                        count = remaining.len(),
                        "shutdown grace period expired; canceling remaining tasks"
                    );
                    for attempt_id in remaining {
                        self.cancel_attempt(&attempt_id, Some(self.config.cancel_grace_period_ms));
                    }
                    let cancel_wait = Duration::from_millis(
                        u64::from(self.config.cancel_grace_period_ms).saturating_add(2_000),
                    );
                    let cancel_deadline = Instant::now() + cancel_wait;
                    while self.active_task_count() > 0 && Instant::now() < cancel_deadline {
                        let rem = cancel_deadline.saturating_duration_since(Instant::now());
                        tokio::select! {
                            _ = self.tasks_changed.notified() => {},
                            _ = tokio::time::sleep(rem.min(Duration::from_millis(100))) => {},
                        }
                    }
                }
                break;
            }

            let rem = deadline.saturating_duration_since(now);
            tokio::select! {
                _ = self.tasks_changed.notified() => {},
                _ = tokio::time::sleep(rem.min(Duration::from_millis(100))) => {},
            }
        }
        true
    }
}

pub(super) async fn flush_remaining(
    wire_tx: &mpsc::Sender<v1::WorkerMessage>,
    control_rx: &mut mpsc::Receiver<v1::WorkerMessage>,
    log_rx: &mut mpsc::Receiver<v1::LogBatch>,
    timeout: Duration,
) {
    let _ = tokio::time::timeout(timeout, async {
        // Flush final log chunks before terminal control messages when shutting down.
        while let Ok(batch) = log_rx.try_recv() {
            if wire_tx
                .send(wrap_worker_message(v1::worker_message::Payload::LogBatch(
                    batch,
                )))
                .await
                .is_err()
            {
                return;
            }
        }
        while let Ok(ctrl_msg) = control_rx.try_recv() {
            if wire_tx.send(ctrl_msg).await.is_err() {
                return;
            }
        }
    })
    .await;
}
