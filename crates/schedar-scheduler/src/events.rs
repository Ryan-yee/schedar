//! Cross-node storage event listener (e.g. PostgreSQL `LISTEN/NOTIFY`).

use std::sync::Arc;

use schedar_proto::v1;
use schedar_storage::{CancelNotifyReason, Storage, StorageEvent};
use tokio_util::sync::CancellationToken;

use crate::hub::ControlHub;
use crate::worker_registry::PushError;

/// Subscribes to backend push events (if supported) and routes task-ready wakeups
/// and cross-node cancellation requests to the local dispatcher and connected workers.
pub async fn run_event_listener_loop(
    storage: Arc<dyn Storage>,
    hub: ControlHub,
    shutdown: CancellationToken,
) {
    let mut rx = match storage.subscribe_events().await {
        Ok(Some(rx)) => rx,
        Ok(None) => {
            tracing::debug!("storage backend does not emit push events; polling remains active");
            return;
        }
        Err(err) => {
            tracing::warn!(
                error = %err,
                "failed to subscribe to storage push events; falling back to polling"
            );
            return;
        }
    };

    tracing::info!("storage event listener started");

    loop {
        let event = tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("storage event listener shutting down");
                break;
            }
            maybe_event = rx.recv() => match maybe_event {
                Some(ev) => ev,
                None => {
                    tracing::warn!("storage event stream closed; polling remains active");
                    break;
                }
            }
        };

        match event {
            StorageEvent::TaskReady { target_group } => {
                metrics::counter!("schedar_storage_events_total", "kind" => "task_ready")
                    .increment(1);
                tracing::trace!(target_group = %target_group, "received TaskReady storage event");
                hub.notify_task_ready();
            }
            StorageEvent::CancelTask {
                worker_id,
                task_instance_id,
                attempt_id,
                reason,
            } => {
                metrics::counter!("schedar_storage_events_total", "kind" => "cancel_task")
                    .increment(1);
                let Some(wid) = worker_id else {
                    continue;
                };
                let proto_reason = match reason {
                    CancelNotifyReason::UserCanceled => v1::CancelReason::UserCanceled,
                    CancelNotifyReason::ConcurrencyReplaced => {
                        v1::CancelReason::ConcurrencyReplaced
                    }
                };
                match hub
                    .notify_cancel(wid, task_instance_id, attempt_id, proto_reason)
                    .await
                {
                    Ok(()) => {
                        tracing::debug!(
                            worker_id = %wid,
                            task_instance_id = %task_instance_id,
                            attempt_id = %attempt_id,
                            reason = ?reason,
                            "forwarded cross-node CancelTask to local worker"
                        );
                    }
                    Err(PushError::NotConnected(_)) => {
                        // Another scheduler node holds this worker's gRPC stream.
                    }
                    Err(err) => {
                        tracing::debug!(
                            worker_id = %wid,
                            task_instance_id = %task_instance_id,
                            attempt_id = %attempt_id,
                            error = %err,
                            "could not forward cross-node CancelTask immediately"
                        );
                    }
                }
            }
        }
    }
}
