//! Decoupled bridge trait connecting `schedar-api` to the scheduler runtime.

use async_trait::async_trait;
use schedar_core::{TaskAttemptStatus, TaskLogChunk};
use schedar_storage::CancelAffectedTask;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Lightweight runtime interface implemented by a small adapter over `SchedulerHandle`.
///
/// Keeping this trait inside `schedar-api` avoids a hard compile-time coupling to
/// `schedar-scheduler` internals and makes API integration tests straightforward.
#[async_trait]
pub trait SchedulerBridge: Send + Sync + 'static {
    /// Wakes the dispatcher because new ready tasks were inserted (e.g., manual trigger).
    fn notify_task_ready(&self);

    /// Pushes cancellation notifications for active attempts affected by an execution cancel.
    async fn dispatch_cancel(&self, affected: &[CancelAffectedTask]);

    /// Subscribes to live log chunks appended for `attempt_id`.
    async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk>;

    /// Subscribes to the terminal status notification for `attempt_id`.
    async fn subscribe_attempt_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus>;

    /// Returns whether the scheduler runtime is ready to accept traffic.
    fn is_ready(&self) -> bool;

    /// Marks whether a locally connected worker is draining.
    async fn set_worker_draining(&self, _worker_id: Uuid, _draining: bool) {}
}

/// No-op bridge useful for unit tests and read-only HTTP server modes.
#[derive(Debug, Default, Clone)]
pub struct NoopBridge {
    ready: bool,
}

impl NoopBridge {
    pub fn new() -> Self {
        Self { ready: true }
    }

    pub fn with_ready(ready: bool) -> Self {
        Self { ready }
    }
}

#[async_trait]
impl SchedulerBridge for NoopBridge {
    fn notify_task_ready(&self) {}

    async fn dispatch_cancel(&self, _affected: &[CancelAffectedTask]) {}

    async fn subscribe_logs(&self, _attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        let (_tx, rx) = broadcast::channel(16);
        rx
    }

    async fn subscribe_attempt_done(
        &self,
        _attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        let (_tx, rx) = broadcast::channel(4);
        rx
    }

    fn is_ready(&self) -> bool {
        self.ready
    }
}
