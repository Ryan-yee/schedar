mod dispatch;
mod drain;
mod session;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::Utc;
use rand::Rng;
use schedar_proto::v1;
use tokio::sync::{mpsc, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use crate::config::{detect_hostname, WorkerConfig};
use crate::error::WorkerError;
use crate::executors::{PendingSpawnsMap, SdkTaskDispatcher};

pub(crate) const BACKOFF_INITIAL_MS: u64 = 200;
pub(crate) const BACKOFF_MAX_MS: u64 = 10_000;
pub(crate) const WIRE_QUEUE_CAPACITY: usize = 32;
pub(crate) const SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_millis(1_500);
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct ActiveTask {
    pub(crate) cancel_token: CancellationToken,
    pub(crate) cancel_grace_period_ms: Arc<std::sync::atomic::AtomicU32>,
}

pub(crate) struct DrainState {
    pub(crate) deadline: Option<Instant>,
    pub(crate) msg_queued: bool,
    pub(crate) force_cancel_sent: bool,
}

impl DrainState {
    fn new() -> Self {
        Self {
            deadline: None,
            msg_queued: false,
            force_cancel_sent: false,
        }
    }
}

pub(crate) struct StreamChannels<'a> {
    pub(crate) control_tx: &'a mpsc::Sender<v1::WorkerMessage>,
    pub(crate) control_rx: &'a mut mpsc::Receiver<v1::WorkerMessage>,
    pub(crate) log_tx: &'a mpsc::Sender<v1::LogBatch>,
    pub(crate) log_rx: &'a mut mpsc::Receiver<v1::LogBatch>,
}

pub(crate) enum SessionOutcome {
    ShutdownComplete,
    GoAway { reconnect_delay_ms: u32 },
    Disconnected,
}

/// Stateful worker/agent runtime managing the gRPC control/log stream, slots, and executors.
pub struct WorkerAgent {
    pub(crate) config: WorkerConfig,
    pub(crate) hostname: String,
    pub(crate) active_tasks: Arc<Mutex<HashMap<String, ActiveTask>>>,
    pub(crate) pending_spawns: PendingSpawnsMap,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) worker_id: Arc<Mutex<Option<String>>>,
    pub(crate) tasks_changed: Arc<Notify>,
    pub(crate) sdk_dispatcher: Option<Arc<dyn SdkTaskDispatcher>>,
}

impl WorkerAgent {
    /// Creates a new `WorkerAgent` after validating `config`.
    pub fn new(config: WorkerConfig) -> Result<Self, WorkerError> {
        config.validate()?;
        Ok(Self {
            config,
            hostname: detect_hostname(),
            active_tasks: Arc::new(Mutex::new(HashMap::new())),
            pending_spawns: Arc::new(Mutex::new(HashMap::new())),
            draining: Arc::new(AtomicBool::new(false)),
            worker_id: Arc::new(Mutex::new(None)),
            tasks_changed: Arc::new(Notify::new()),
            sdk_dispatcher: None,
        })
    }

    /// Attaches a dispatcher for handling `ExecutorType::Sdk` tasks.
    pub fn with_sdk_dispatcher(mut self, dispatcher: Arc<dyn SdkTaskDispatcher>) -> Self {
        self.sdk_dispatcher = Some(dispatcher);
        self
    }

    /// Runs the worker loop until `shutdown` is triggered and graceful draining completes.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let (control_tx, mut control_rx) =
            mpsc::channel::<v1::WorkerMessage>(self.config.control_queue_capacity);
        let (log_tx, mut log_rx) = mpsc::channel::<v1::LogBatch>(self.config.log_queue_capacity);

        let mut backoff_ms = BACKOFF_INITIAL_MS;
        let mut drain_state = DrainState::new();

        loop {
            if shutdown.is_cancelled() && !self.draining.load(Ordering::SeqCst) {
                self.begin_drain(&control_tx, &mut drain_state);
            }

            if self.draining.load(Ordering::SeqCst) && self.active_task_count() == 0 {
                break;
            }

            let mut channels = StreamChannels {
                control_tx: &control_tx,
                control_rx: &mut control_rx,
                log_tx: &log_tx,
                log_rx: &mut log_rx,
            };
            let mut registered = false;

            let outcome = self
                .connect_and_serve(&shutdown, &mut channels, &mut drain_state, &mut registered)
                .await;

            match outcome {
                Ok(SessionOutcome::ShutdownComplete) => {
                    info!(worker_key = %self.config.worker_key, "worker shutdown complete");
                    break;
                }
                Ok(SessionOutcome::GoAway { reconnect_delay_ms }) => {
                    backoff_ms = BACKOFF_INITIAL_MS;
                    let delay = jittered_delay(reconnect_delay_ms.max(100) as u64);
                    info!(
                        worker_key = %self.config.worker_key,
                        delay_ms = delay.as_millis() as u64,
                        "received GoAway; reconnecting"
                    );
                    if self
                        .sleep_or_drain(delay, &shutdown, &control_tx, &mut drain_state)
                        .await
                    {
                        break;
                    }
                }
                Ok(SessionOutcome::Disconnected) => {
                    let delay_base = next_backoff_ms(backoff_ms, registered);
                    let delay = jittered_delay(delay_base);
                    warn!(
                        worker_key = %self.config.worker_key,
                        delay_ms = delay.as_millis() as u64,
                        active_tasks = self.active_task_count(),
                        "scheduler stream closed; reconnecting"
                    );
                    backoff_ms = advance_backoff_ms(delay_base);
                    if self
                        .sleep_or_drain(delay, &shutdown, &control_tx, &mut drain_state)
                        .await
                    {
                        break;
                    }
                }
                Err(WorkerError::RegistrationRejected(reason)) => {
                    return Err(WorkerError::RegistrationRejected(reason));
                }
                Err(err) => {
                    let delay_base = next_backoff_ms(backoff_ms, registered);
                    let delay = jittered_delay(delay_base);
                    warn!(
                        worker_key = %self.config.worker_key,
                        error = %err,
                        delay_ms = delay.as_millis() as u64,
                        active_tasks = self.active_task_count(),
                        "failed to connect to scheduler; retrying"
                    );
                    backoff_ms = advance_backoff_ms(delay_base);
                    if self
                        .sleep_or_drain(delay, &shutdown, &control_tx, &mut drain_state)
                        .await
                    {
                        break;
                    }
                }
            }
        }

        // If shutdown ended while disconnected with remaining tasks, ensure cleanup finishes.
        if self.active_task_count() > 0 {
            self.wait_or_cancel_remaining(&mut drain_state).await;
        }

        Ok(())
    }
}

pub(crate) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn wrap_worker_message(payload: v1::worker_message::Payload) -> v1::WorkerMessage {
    v1::WorkerMessage {
        message_id: Uuid::now_v7().to_string(),
        timestamp_ms: Utc::now().timestamp_millis(),
        payload: Some(payload),
    }
}

/// Resets backoff to the initial delay when a session successfully registered before dropping.
pub(crate) fn next_backoff_ms(current_ms: u64, registered: bool) -> u64 {
    if registered {
        BACKOFF_INITIAL_MS
    } else {
        current_ms
    }
}

fn advance_backoff_ms(base_ms: u64) -> u64 {
    base_ms.saturating_mul(2).min(BACKOFF_MAX_MS)
}

fn jittered_delay(base_ms: u64) -> Duration {
    let low = (base_ms as f64 * 0.75) as u64;
    let high = (base_ms as f64 * 1.25) as u64;
    let ms = if high > low {
        rand::thread_rng().gen_range(low..=high)
    } else {
        base_ms
    };
    Duration::from_millis(ms.max(50))
}

/// Convenience entrypoint that constructs a `WorkerAgent` and runs it until `shutdown` fires.
pub async fn run_worker(
    config: WorkerConfig,
    shutdown: CancellationToken,
) -> Result<(), WorkerError> {
    let agent = WorkerAgent::new(config)?;
    agent.run(shutdown).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    #[test]
    fn backoff_resets_after_registered_session_and_caps_otherwise() {
        assert_eq!(next_backoff_ms(6_400, true), BACKOFF_INITIAL_MS);
        assert_eq!(next_backoff_ms(6_400, false), 6_400);
        assert_eq!(
            advance_backoff_ms(BACKOFF_INITIAL_MS),
            BACKOFF_INITIAL_MS * 2
        );
        assert_eq!(advance_backoff_ms(BACKOFF_MAX_MS), BACKOFF_MAX_MS);
        assert_eq!(advance_backoff_ms(BACKOFF_MAX_MS - 10), BACKOFF_MAX_MS);
    }

    #[test]
    fn active_snapshot_reads_count_and_ids_together() {
        let cfg = WorkerConfig::new("http://127.0.0.1:50051", "test-worker");
        let agent = WorkerAgent::new(cfg).unwrap();

        {
            let mut active = lock_unpoisoned(&agent.active_tasks);
            for id in ["a1", "a2"] {
                active.insert(
                    id.to_string(),
                    ActiveTask {
                        cancel_token: CancellationToken::new(),
                        cancel_grace_period_ms: Arc::new(AtomicU32::new(1_000)),
                    },
                );
            }
        }

        let (used_slots, mut ids) = agent.active_snapshot();
        ids.sort();
        assert_eq!(used_slots, 2);
        assert_eq!(ids, vec!["a1".to_string(), "a2".to_string()]);
    }
}
