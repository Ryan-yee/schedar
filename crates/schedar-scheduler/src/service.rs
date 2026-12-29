//! High-level `SchedulerService` and cloneable `SchedulerHandle`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use schedar_core::{TaskAttemptStatus, TaskLogChunk, WorkerStatus};
use schedar_proto::v1;
use schedar_proto::v1::worker_service_server::WorkerServiceServer;
use schedar_storage::{CancelAffectedTask, Storage, UpsertSchedulerNodeRequest};
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use crate::alerts::{dispatch_due_alerts, run_alert_dispatcher_loop, AlertDispatcherConfig};
pub use crate::archiver::{archive_due_attempts, run_log_archiver_loop, LogArchiverConfig};
pub use crate::backfill::{run_backfill_loop, BackfillLoopConfig};
pub use crate::config::SchedulerConfig;
use crate::dispatcher::{run_dispatcher_loop, DispatcherConfig};
pub use crate::error::SchedulerError;
use crate::events::run_event_listener_loop;
pub use crate::gc::{run_gc_loop, GcConfig};
use crate::grpc::{GrpcConfig, WorkerGrpcService};
use crate::hub::{ControlHub, LogHub};
use crate::reaper::{run_reaper_loop, run_scheduler_heartbeat_loop, ReaperConfig};
use crate::trigger::{run_trigger_loop, TriggerConfig};
use crate::worker_registry::LocalWorkerRegistry;

/// Cloneable control handle exposed to `schedar-api` for wakeup, cancel push, logs, and readiness.
#[derive(Clone)]
pub struct SchedulerHandle {
    scheduler_id: String,
    hub: ControlHub,
    ready: Arc<AtomicBool>,
}

impl SchedulerHandle {
    /// Returns this scheduler node's unique ID.
    pub fn scheduler_id(&self) -> &str {
        &self.scheduler_id
    }

    /// Returns `true` when the scheduler engine is active and accepting traffic.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    /// Returns the number of workers currently connected directly to this scheduler.
    pub async fn connected_workers(&self) -> usize {
        self.hub.workers().connected_count().await
    }

    /// Wakes the dispatcher loop immediately after new tasks become `ready`.
    pub fn notify_task_ready(&self) {
        self.hub.notify_task_ready();
    }

    /// Returns the underlying `tokio::sync::Notify` used for task-ready wakeups.
    pub fn notify_ready(&self) -> Arc<Notify> {
        self.hub.notify_ready()
    }

    /// Returns the underlying real-time log and terminal event hub.
    pub fn log_hub(&self) -> Arc<LogHub> {
        self.hub.log_hub()
    }

    /// Pushes `CancelTask(USER_CANCELED)` frames to any affected tasks owned by local workers.
    pub async fn dispatch_cancel(&self, affected_tasks: &[CancelAffectedTask]) {
        for task in affected_tasks {
            let Some(worker_id) = task.worker_id else {
                continue;
            };
            if let Err(err) = self
                .hub
                .notify_cancel(
                    worker_id,
                    task.task_instance_id,
                    task.attempt_id,
                    v1::CancelReason::UserCanceled,
                )
                .await
            {
                tracing::debug!(
                    worker_id = %worker_id,
                    task_instance_id = %task.task_instance_id,
                    attempt_id = %task.attempt_id,
                    error = %err,
                    "could not push CancelTask immediately (heartbeat reconciliation will catch it)"
                );
            }
        }
    }

    /// Subscribes to live log chunks emitted for `attempt_id`.
    pub async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        self.hub.subscribe_logs(attempt_id).await
    }

    /// Subscribes to the terminal status notification for `attempt_id`.
    pub async fn subscribe_attempt_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        self.hub.subscribe_task_done(attempt_id).await
    }

    /// Updates local draining state for a connected worker and wakes the dispatcher on resume.
    pub async fn set_worker_draining(&self, worker_id: Uuid, draining: bool) {
        self.hub.workers().set_draining(worker_id, draining).await;
        if !draining {
            self.hub.notify_task_ready();
        }
    }
}

/// Complete Schedar v0.1 scheduler engine (trigger, dispatcher, reaper, heartbeat, gRPC server).
pub struct SchedulerService {
    storage: Arc<dyn Storage>,
    config: SchedulerConfig,
    hub: ControlHub,
    ready: Arc<AtomicBool>,
}

impl SchedulerService {
    pub fn new(storage: Arc<dyn Storage>, config: SchedulerConfig) -> Self {
        let workers = LocalWorkerRegistry::new();
        let hub = ControlHub::new(workers);
        Self {
            storage,
            config,
            hub,
            ready: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns a cloneable control handle suitable for `schedar-api`.
    pub fn handle(&self) -> SchedulerHandle {
        SchedulerHandle {
            scheduler_id: self.config.scheduler_id.clone(),
            hub: self.hub.clone(),
            ready: Arc::clone(&self.ready),
        }
    }

    /// Returns the Tonic `WorkerServiceServer` to mount on the gRPC server.
    pub fn grpc_service(&self) -> WorkerServiceServer<WorkerGrpcService> {
        let service = WorkerGrpcService::new(
            Arc::clone(&self.storage),
            self.hub.clone(),
            GrpcConfig {
                scheduler_id: self.config.scheduler_id.clone(),
                worker_token: self.config.worker_token.clone(),
                heartbeat_interval_secs: self.config.heartbeat_interval_secs,
                lease_ttl_secs: self.config.lease_ttl_secs,
            },
        );
        WorkerServiceServer::new(service)
    }

    /// Runs all background scheduler loops until `shutdown` is cancelled, then gracefully drains.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), SchedulerError> {
        let node_req = UpsertSchedulerNodeRequest {
            id: self.config.scheduler_id.clone(),
            advertise_addr: self.config.advertise_addr.clone(),
            status: WorkerStatus::Online,
            version: self.config.version.clone(),
        };
        if let Err(err) = self.storage.upsert_scheduler_node(node_req).await {
            tracing::warn!(error = %err, "initial scheduler_nodes registration failed");
        }

        self.ready.store(true, Ordering::Relaxed);
        tracing::info!(
            scheduler_id = %self.config.scheduler_id,
            advertise_addr = %self.config.advertise_addr,
            "scheduler service ready"
        );

        let loop_token = shutdown.child_token();

        let trigger_handle = tokio::spawn(run_trigger_loop(
            Arc::clone(&self.storage),
            self.hub.clone(),
            TriggerConfig {
                scheduler_id: self.config.scheduler_id.clone(),
                prefetch_window_secs: self.config.prefetch_window_secs,
                claim_ttl_secs: self.config.claim_ttl_secs,
                poll_interval: self.config.trigger_poll_interval,
                batch_size: self.config.trigger_batch_size,
            },
            loop_token.clone(),
        ));

        let dispatcher_handle = tokio::spawn(run_dispatcher_loop(
            Arc::clone(&self.storage),
            self.hub.clone(),
            DispatcherConfig {
                scheduler_id: self.config.scheduler_id.clone(),
                poll_interval: self.config.dispatch_poll_interval,
                dispatch_ack_timeout_secs: self.config.dispatch_ack_timeout_secs,
                secret_master_key: self.config.secret_master_key.clone(),
            },
            loop_token.clone(),
        ));

        let reaper_cfg = ReaperConfig {
            scheduler_id: self.config.scheduler_id.clone(),
            advertise_addr: self.config.advertise_addr.clone(),
            version: self.config.version.clone(),
            interval: self.config.reaper_interval,
            batch_size: self.config.reaper_batch_size,
            worker_stale_secs: self.config.lease_ttl_secs.saturating_mul(2).max(1),
            scheduler_heartbeat_interval: self.config.scheduler_heartbeat_interval,
        };

        let reaper_handle = tokio::spawn(run_reaper_loop(
            Arc::clone(&self.storage),
            self.hub.clone(),
            reaper_cfg.clone(),
            loop_token.clone(),
        ));

        let heartbeat_handle = tokio::spawn(run_scheduler_heartbeat_loop(
            Arc::clone(&self.storage),
            self.hub.clone(),
            reaper_cfg,
            loop_token.clone(),
        ));

        let events_handle = tokio::spawn(run_event_listener_loop(
            Arc::clone(&self.storage),
            self.hub.clone(),
            loop_token.clone(),
        ));

        let alerts_handle = tokio::spawn(run_alert_dispatcher_loop(
            Arc::clone(&self.storage) as Arc<dyn schedar_storage::AlertStore>,
            AlertDispatcherConfig {
                poll_interval: self.config.alert_poll_interval,
                ..AlertDispatcherConfig::default()
            },
            loop_token.clone(),
        ));

        let backfill_handle = tokio::spawn(run_backfill_loop(
            Arc::clone(&self.storage) as Arc<dyn schedar_storage::BackfillStore>,
            self.hub.clone(),
            BackfillLoopConfig {
                poll_interval: self.config.backfill_poll_interval,
                ..BackfillLoopConfig::default()
            },
            loop_token.clone(),
        ));

        let gc_handle = (self.config.retention_days > 0).then(|| {
            tokio::spawn(run_gc_loop(
                Arc::clone(&self.storage) as Arc<dyn schedar_storage::ExecutionStore>,
                GcConfig {
                    retention_days: self.config.retention_days,
                    interval: self.config.gc_interval,
                    batch_size: 500,
                },
                loop_token.clone(),
            ))
        });

        let archiver_handle = self.config.log_archive.clone().map(|archive| {
            tokio::spawn(run_log_archiver_loop(
                Arc::clone(&self.storage) as Arc<dyn schedar_storage::ExecutionStore>,
                archive,
                LogArchiverConfig {
                    poll_interval: self.config.log_archive_interval,
                    archive_after: self.config.log_archive_after,
                    batch_size: 50,
                },
                loop_token.clone(),
            ))
        });

        shutdown.cancelled().await;
        tracing::info!(scheduler_id = %self.config.scheduler_id, "scheduler shutting down");

        self.ready.store(false, Ordering::Relaxed);
        loop_token.cancel();

        // Mark scheduler node as draining and notify connected workers to reconnect elsewhere.
        let draining_req = UpsertSchedulerNodeRequest {
            id: self.config.scheduler_id.clone(),
            advertise_addr: self.config.advertise_addr.clone(),
            status: WorkerStatus::Draining,
            version: self.config.version.clone(),
        };
        if let Err(err) = self.storage.upsert_scheduler_node(draining_req).await {
            tracing::warn!(error = %err, "failed to mark scheduler node draining");
        }

        let notified = self
            .hub
            .workers()
            .send_go_away_all(
                "scheduler shutting down",
                self.config.go_away_reconnect_delay_ms,
            )
            .await;
        tracing::info!(
            notified_workers = notified,
            "sent GoAway to connected workers"
        );

        let join_all = async {
            let _ = tokio::join!(
                trigger_handle,
                dispatcher_handle,
                reaper_handle,
                heartbeat_handle,
                events_handle,
                alerts_handle,
                backfill_handle,
            );
            if let Some(h) = archiver_handle {
                let _ = h.await;
            }
            if let Some(h) = gc_handle {
                let _ = h.await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(5), join_all).await;

        Ok(())
    }
}
