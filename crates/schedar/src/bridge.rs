//! Adapter exposing `SchedulerHandle` through `schedar_api::SchedulerBridge`.

use async_trait::async_trait;
use schedar_api::SchedulerBridge;
use schedar_core::{TaskAttemptStatus, TaskLogChunk};
use schedar_scheduler::SchedulerHandle;
use schedar_storage::CancelAffectedTask;
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Clone)]
pub struct SchedulerHandleBridge(pub SchedulerHandle);

#[async_trait]
impl SchedulerBridge for SchedulerHandleBridge {
    fn notify_task_ready(&self) {
        self.0.notify_task_ready();
    }

    async fn dispatch_cancel(&self, affected: &[CancelAffectedTask]) {
        self.0.dispatch_cancel(affected).await;
    }

    async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        self.0.subscribe_logs(attempt_id).await
    }

    async fn subscribe_attempt_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        self.0.subscribe_attempt_done(attempt_id).await
    }

    fn is_ready(&self) -> bool {
        self.0.is_ready()
    }

    async fn set_worker_draining(&self, worker_id: Uuid, draining: bool) {
        self.0.set_worker_draining(worker_id, draining).await;
    }
}
