//! In-process control notifications and real-time log pub/sub hub.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use schedar_core::{new_id, TaskAttemptStatus, TaskLogChunk, CANCEL_GRACE_PERIOD_MS};
use schedar_proto::v1;
use tokio::sync::{broadcast, Notify, RwLock};
use uuid::Uuid;

use crate::worker_registry::{LocalWorkerRegistry, PushError};

const LOG_CHANNEL_CAPACITY: usize = 1024;
const DONE_CHANNEL_CAPACITY: usize = 8;

/// Broadcast hub delivering live task log chunks and attempt terminal events to SSE subscribers.
#[derive(Default)]
pub struct LogHub {
    logs: RwLock<HashMap<Uuid, broadcast::Sender<TaskLogChunk>>>,
    done: RwLock<HashMap<Uuid, broadcast::Sender<TaskAttemptStatus>>>,
}

impl LogHub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes newly persisted log chunks to any active subscribers for `attempt_id`.
    pub async fn publish_log_chunks(&self, attempt_id: Uuid, chunks: &[TaskLogChunk]) {
        if chunks.is_empty() {
            return;
        }
        let sender = {
            let guard = self.logs.read().await;
            guard.get(&attempt_id).cloned()
        };
        if let Some(tx) = sender {
            for chunk in chunks {
                let _ = tx.send(chunk.clone());
            }
        }
    }

    /// Subscribes to live log chunks emitted for `attempt_id`.
    pub async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        let mut guard = self.logs.write().await;
        let tx = guard
            .entry(attempt_id)
            .or_insert_with(|| broadcast::channel(LOG_CHANNEL_CAPACITY).0);
        tx.subscribe()
    }

    /// Publishes the terminal status of a task attempt to any active observers.
    pub async fn publish_task_done(&self, attempt_id: Uuid, status: TaskAttemptStatus) {
        let sender = {
            let guard = self.done.read().await;
            guard.get(&attempt_id).cloned()
        };
        if let Some(tx) = sender {
            let _ = tx.send(status);
        }
    }

    /// Subscribes to the terminal status notification for `attempt_id`.
    pub async fn subscribe_task_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        let mut guard = self.done.write().await;
        let tx = guard
            .entry(attempt_id)
            .or_insert_with(|| broadcast::channel(DONE_CHANNEL_CAPACITY).0);
        tx.subscribe()
    }

    /// Returns `true` if at least one local subscriber is currently listening for logs.
    pub async fn has_log_subscribers(&self, attempt_id: Uuid) -> bool {
        let guard = self.logs.read().await;
        guard
            .get(&attempt_id)
            .is_some_and(|tx| tx.receiver_count() > 0)
    }

    /// Returns `true` if at least one local subscriber is currently listening for completion.
    pub async fn has_done_subscribers(&self, attempt_id: Uuid) -> bool {
        let guard = self.done.read().await;
        guard
            .get(&attempt_id)
            .is_some_and(|tx| tx.receiver_count() > 0)
    }

    /// Drops broadcast channels that currently have no subscribers to avoid unbounded growth.
    pub async fn cleanup_idle_channels(&self) {
        {
            let mut guard = self.logs.write().await;
            guard.retain(|_, tx| tx.receiver_count() > 0);
        }
        {
            let mut guard = self.done.write().await;
            guard.retain(|_, tx| tx.receiver_count() > 0);
        }
    }
}

/// Shared coordination hub connecting Trigger, Dispatcher, Reaper, gRPC server, and REST/SSE API.
#[derive(Clone)]
pub struct ControlHub {
    task_ready: Arc<Notify>,
    logs: Arc<LogHub>,
    workers: LocalWorkerRegistry,
}

impl ControlHub {
    pub fn new(workers: LocalWorkerRegistry) -> Self {
        Self {
            task_ready: Arc::new(Notify::new()),
            logs: Arc::new(LogHub::new()),
            workers,
        }
    }

    /// Wakes the Dispatcher loop to claim and push newly ready tasks.
    pub fn notify_task_ready(&self) {
        self.task_ready.notify_one();
    }

    /// Accessor for the underlying `tokio::sync::Notify` used to wake the Dispatcher.
    pub fn notify_ready(&self) -> Arc<Notify> {
        Arc::clone(&self.task_ready)
    }

    /// Accessor for the real-time log and completion broadcast hub.
    pub fn log_hub(&self) -> Arc<LogHub> {
        Arc::clone(&self.logs)
    }

    /// Accessor for the local worker registry.
    pub fn workers(&self) -> &LocalWorkerRegistry {
        &self.workers
    }

    /// Pushes a `CancelTask` frame directly to a locally connected worker.
    pub async fn notify_cancel(
        &self,
        worker_id: Uuid,
        task_instance_id: Uuid,
        attempt_id: Uuid,
        reason: v1::CancelReason,
    ) -> Result<(), PushError> {
        let msg = v1::SchedulerMessage {
            message_id: new_id().to_string(),
            timestamp_ms: Utc::now().timestamp_millis(),
            payload: Some(v1::scheduler_message::Payload::CancelTask(v1::CancelTask {
                attempt_id: attempt_id.to_string(),
                task_instance_id: task_instance_id.to_string(),
                reason: reason as i32,
                grace_period_ms: CANCEL_GRACE_PERIOD_MS,
            })),
        };
        self.workers.push_to_worker(worker_id, msg).await
    }

    /// Publishes newly appended log chunks to active SSE subscribers.
    pub async fn publish_log_chunks(&self, attempt_id: Uuid, chunks: &[TaskLogChunk]) {
        self.logs.publish_log_chunks(attempt_id, chunks).await;
    }

    /// Subscribes to real-time log chunks for `attempt_id`.
    pub async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        self.logs.subscribe_logs(attempt_id).await
    }

    /// Publishes a terminal attempt status to active observers.
    pub async fn publish_task_done(&self, attempt_id: Uuid, status: TaskAttemptStatus) {
        self.logs.publish_task_done(attempt_id, status).await;
    }

    /// Subscribes to the terminal status notification for `attempt_id`.
    pub async fn subscribe_task_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        self.logs.subscribe_task_done(attempt_id).await
    }
}
