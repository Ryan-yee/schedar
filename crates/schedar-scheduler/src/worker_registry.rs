//! Locally connected gRPC worker registry with slot accounting and stream push helpers.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use schedar_core::{ExecutorType, Worker, WorkerStatus};
use schedar_proto::v1;
use thiserror::Error;
use tokio::sync::{mpsc, RwLock};
use tonic::Status;
use uuid::Uuid;

/// Outbound gRPC stream sender for messages pushed from Scheduler to Worker.
pub type WorkerOutbound = mpsc::Sender<Result<v1::SchedulerMessage, Status>>;

/// Timeout applied when pushing a message onto a worker's bounded outbound channel.
const PUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Error returned when pushing a message to a locally connected worker.
#[derive(Debug, Error)]
pub enum PushError {
    #[error("worker `{0}` is not connected to this scheduler")]
    NotConnected(Uuid),

    #[error("worker `{0}` outbound channel is closed")]
    Closed(Uuid),

    #[error("timed out pushing message to worker `{0}`")]
    Timeout(Uuid),
}

/// Immutable snapshot of a locally connected worker entry.
#[derive(Debug, Clone)]
pub struct WorkerSnapshot {
    pub worker_id: Uuid,
    pub worker_key: String,
    pub worker_group: String,
    pub tags: Vec<String>,
    pub executors: Vec<ExecutorType>,
    pub max_slots: u32,
    pub used_slots: u32,
    pub reserved_slots: u32,
    pub pending_attempts: usize,
    pub draining: bool,
}

impl WorkerSnapshot {
    /// Number of free slots immediately available for dispatch.
    pub fn available_slots(&self) -> u32 {
        if self.draining {
            return 0;
        }
        let occupied = self
            .used_slots
            .saturating_add(self.reserved_slots)
            .saturating_add(self.pending_attempts as u32);
        self.max_slots.saturating_sub(occupied)
    }
}

/// Candidate worker returned to the Dispatcher for claiming ready tasks.
#[derive(Debug, Clone)]
pub struct DispatchCandidate {
    pub worker_id: Uuid,
    pub worker_group: String,
    pub tags: Vec<String>,
    pub executors: Vec<ExecutorType>,
    pub available_slots: u32,
}

struct WorkerEntry {
    conn_id: Uuid,
    worker_id: Uuid,
    worker_key: String,
    worker_group: String,
    tags: Vec<String>,
    executors: Vec<ExecutorType>,
    max_slots: u32,
    used_slots: u32,
    /// Anonymous slots reserved while claiming from storage, before attempt IDs are assigned.
    reserved_slots: u32,
    /// Attempts dispatched over this stream that have not yet been observed in heartbeat `active_attempt_ids`.
    pending_attempts: HashSet<Uuid>,
    draining: bool,
    tx: WorkerOutbound,
}

impl WorkerEntry {
    fn available_slots(&self) -> u32 {
        if self.draining {
            return 0;
        }
        let occupied = self
            .used_slots
            .saturating_add(self.reserved_slots)
            .saturating_add(self.pending_attempts.len() as u32);
        self.max_slots.saturating_sub(occupied)
    }

    fn snapshot(&self) -> WorkerSnapshot {
        WorkerSnapshot {
            worker_id: self.worker_id,
            worker_key: self.worker_key.clone(),
            worker_group: self.worker_group.clone(),
            tags: self.tags.clone(),
            executors: self.executors.clone(),
            max_slots: self.max_slots,
            used_slots: self.used_slots,
            reserved_slots: self.reserved_slots,
            pending_attempts: self.pending_attempts.len(),
            draining: self.draining,
        }
    }
}

/// Thread-safe registry of workers connected directly to this Scheduler node.
#[derive(Clone, Default)]
pub struct LocalWorkerRegistry {
    inner: Arc<RwLock<HashMap<Uuid, WorkerEntry>>>,
}

impl LocalWorkerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers (or replaces) a worker connection in the local registry.
    pub async fn register(&self, conn_id: Uuid, worker: &Worker, tx: WorkerOutbound) {
        let entry = WorkerEntry {
            conn_id,
            worker_id: worker.id,
            worker_key: worker.worker_key.clone(),
            worker_group: worker.worker_group.clone(),
            tags: worker.tags.clone(),
            executors: worker.executors.clone(),
            max_slots: worker.max_slots.max(0) as u32,
            used_slots: worker.used_slots.max(0) as u32,
            reserved_slots: 0,
            pending_attempts: HashSet::new(),
            draining: worker.status == WorkerStatus::Draining,
            tx,
        };

        let mut guard = self.inner.write().await;
        guard.insert(worker.id, entry);
        metrics::gauge!("schedar_connected_workers").set(guard.len() as f64);
    }

    /// Removes a worker entry only if it still matches `conn_id` (prevents stale disconnects
    /// from tearing down a newer reconnection).
    pub async fn unregister(&self, worker_id: Uuid, conn_id: Uuid) -> bool {
        let mut guard = self.inner.write().await;
        let matches = guard
            .get(&worker_id)
            .map(|entry| entry.conn_id == conn_id)
            .unwrap_or(false);
        if matches {
            guard.remove(&worker_id);
            metrics::gauge!("schedar_connected_workers").set(guard.len() as f64);
            true
        } else {
            false
        }
    }

    /// Returns a snapshot of a connected worker, if present.
    pub async fn get(&self, worker_id: Uuid) -> Option<WorkerSnapshot> {
        let guard = self.inner.read().await;
        guard.get(&worker_id).map(WorkerEntry::snapshot)
    }

    /// Returns the number of currently connected workers.
    pub async fn connected_count(&self) -> usize {
        self.inner.read().await.len()
    }

    /// Lists all non-draining workers with at least one free slot.
    pub async fn list_dispatch_candidates(&self) -> Vec<DispatchCandidate> {
        let guard = self.inner.read().await;
        guard
            .values()
            .filter_map(|entry| {
                let available = entry.available_slots();
                if available == 0 {
                    return None;
                }
                Some(DispatchCandidate {
                    worker_id: entry.worker_id,
                    worker_group: entry.worker_group.clone(),
                    tags: entry.tags.clone(),
                    executors: entry.executors.clone(),
                    available_slots: available,
                })
            })
            .collect()
    }

    /// Reserves a single slot on the worker if available and not draining.
    pub async fn reserve_slot(&self, worker_id: Uuid) -> bool {
        self.reserve_slots(worker_id, 1).await == 1
    }

    /// Reserves up to `max` available slots on the worker, returning the actual count reserved.
    pub async fn reserve_slots(&self, worker_id: Uuid, max: u32) -> u32 {
        if max == 0 {
            return 0;
        }
        let mut guard = self.inner.write().await;
        let Some(entry) = guard.get_mut(&worker_id) else {
            return 0;
        };
        let to_reserve = entry.available_slots().min(max);
        entry.reserved_slots = entry.reserved_slots.saturating_add(to_reserve);
        to_reserve
    }

    /// Releases a single anonymously reserved slot on the worker.
    pub async fn release_slot(&self, worker_id: Uuid) {
        self.release_slots(worker_id, 1).await;
    }

    /// Releases `count` anonymously reserved slots on the worker.
    pub async fn release_slots(&self, worker_id: Uuid, count: u32) {
        if count == 0 {
            return;
        }
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(&worker_id) {
            entry.reserved_slots = entry.reserved_slots.saturating_sub(count);
        }
    }

    /// Converts one anonymous reservation into a tracked dispatched attempt.
    pub async fn commit_reserved_attempt(&self, worker_id: Uuid, attempt_id: Uuid) {
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(&worker_id) {
            entry.reserved_slots = entry.reserved_slots.saturating_sub(1);
            entry.pending_attempts.insert(attempt_id);
        }
    }

    /// Releases a slot held by a dispatched or completed attempt.
    ///
    /// If the attempt was still tracked as pending (not yet seen in a worker heartbeat),
    /// it is removed from `pending_attempts`. Otherwise, `used_slots` is decremented so
    /// capacity becomes available immediately before the next heartbeat arrives.
    pub async fn release_attempt(&self, worker_id: Uuid, attempt_id: Uuid) {
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(&worker_id) {
            if !entry.pending_attempts.remove(&attempt_id) {
                entry.used_slots = entry.used_slots.saturating_sub(1);
            }
        }
    }

    /// Reconciles local slot tracking with a worker `Heartbeat`.
    pub async fn update_heartbeat(
        &self,
        worker_id: Uuid,
        used_slots: u32,
        max_slots: u32,
        active_attempt_ids: &[Uuid],
    ) {
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(&worker_id) {
            entry.used_slots = used_slots;
            entry.max_slots = max_slots;
            for attempt_id in active_attempt_ids {
                entry.pending_attempts.remove(attempt_id);
            }
        }
    }

    /// Marks whether a locally connected worker is draining.
    pub async fn set_draining(&self, worker_id: Uuid, draining: bool) {
        let mut guard = self.inner.write().await;
        if let Some(entry) = guard.get_mut(&worker_id) {
            entry.draining = draining;
        }
    }

    /// Pushes a `SchedulerMessage` to a locally connected worker without holding the registry lock.
    pub async fn push_to_worker(
        &self,
        worker_id: Uuid,
        msg: v1::SchedulerMessage,
    ) -> Result<(), PushError> {
        let tx = {
            let guard = self.inner.read().await;
            guard.get(&worker_id).map(|entry| entry.tx.clone())
        }
        .ok_or(PushError::NotConnected(worker_id))?;

        match tokio::time::timeout(PUSH_TIMEOUT, tx.send(Ok(msg))).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(PushError::Closed(worker_id)),
            Err(_) => Err(PushError::Timeout(worker_id)),
        }
    }

    /// Sends `GoAway` to all connected workers during graceful shutdown.
    /// Returns the number of workers that accepted the frame.
    pub async fn send_go_away_all(&self, reason: &str, reconnect_delay_ms: u32) -> usize {
        let targets: Vec<(Uuid, WorkerOutbound)> = {
            let guard = self.inner.read().await;
            guard
                .values()
                .map(|entry| (entry.worker_id, entry.tx.clone()))
                .collect()
        };

        let mut sent = 0usize;
        for (worker_id, tx) in targets {
            let msg = v1::SchedulerMessage {
                message_id: schedar_core::new_id().to_string(),
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
                payload: Some(v1::scheduler_message::Payload::GoAway(v1::GoAway {
                    reason: reason.to_string(),
                    reconnect_delay_ms,
                })),
            };
            if let Ok(Ok(())) = tokio::time::timeout(PUSH_TIMEOUT, tx.send(Ok(msg))).await {
                sent += 1;
            } else {
                tracing::debug!(worker_id = %worker_id, "failed to send GoAway during shutdown");
            }
        }
        sent
    }
}
