//! PostgreSQL `LISTEN/NOTIFY` cross-node wakeup and cancellation event bus.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgListener, PgPool};
use sqlx::{Postgres, Transaction};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::PostgresStore;
use crate::error::StorageResult;
use crate::traits::{CancelAffectedTask, CancelNotifyReason, StorageEvent};

pub(super) const CHANNEL_TASK_READY: &str = "schedar_task_ready";
pub(super) const CHANNEL_CANCEL_TASK: &str = "schedar_cancel_task";

const EVENT_CHANNEL_CAPACITY: usize = 256;
const RECONNECT_INITIAL_MS: u64 = 250;
const RECONNECT_MAX_MS: u64 = 5_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CancelTaskNotifyPayload {
    worker_id: Option<Uuid>,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    reason: CancelNotifyReason,
}

pub(super) async fn notify_task_ready_tx(
    tx: &mut Transaction<'_, Postgres>,
    target_group: &str,
) -> StorageResult<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL_TASK_READY)
        .bind(target_group)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn notify_cancel_tasks_tx(
    tx: &mut Transaction<'_, Postgres>,
    affected: &[CancelAffectedTask],
    reason: CancelNotifyReason,
) -> StorageResult<()> {
    for task in affected {
        let payload = serde_json::to_string(&CancelTaskNotifyPayload {
            worker_id: task.worker_id,
            task_instance_id: task.task_instance_id,
            attempt_id: task.attempt_id,
            reason,
        })?;
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(CHANNEL_CANCEL_TASK)
            .bind(payload)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

fn parse_notification(channel: &str, payload: &str) -> Option<StorageEvent> {
    match channel {
        CHANNEL_TASK_READY => Some(StorageEvent::TaskReady {
            target_group: payload.to_string(),
        }),
        CHANNEL_CANCEL_TASK => match serde_json::from_str::<CancelTaskNotifyPayload>(payload) {
            Ok(data) => Some(StorageEvent::CancelTask {
                worker_id: data.worker_id,
                task_instance_id: data.task_instance_id,
                attempt_id: data.attempt_id,
                reason: data.reason,
            }),
            Err(err) => {
                tracing::warn!(error = %err, "failed to parse schedar_cancel_task payload");
                None
            }
        },
        _ => None,
    }
}

async fn connect_listener(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener
        .listen_all([CHANNEL_TASK_READY, CHANNEL_CANCEL_TASK])
        .await?;
    Ok(listener)
}

pub(super) async fn subscribe_events(
    store: &PostgresStore,
) -> StorageResult<Option<mpsc::Receiver<StorageEvent>>> {
    let listener = connect_listener(store.pool()).await?;
    let pool = store.pool().clone();
    let (tx, rx) = mpsc::channel::<StorageEvent>(EVENT_CHANNEL_CAPACITY);

    tokio::spawn(async move {
        let mut listener = listener;
        let mut backoff_ms = RECONNECT_INITIAL_MS;

        loop {
            let next = tokio::select! {
                _ = tx.closed() => break,
                res = listener.recv() => res,
            };

            match next {
                Ok(notification) => {
                    backoff_ms = RECONNECT_INITIAL_MS;
                    if let Some(event) =
                        parse_notification(notification.channel(), notification.payload())
                    {
                        match tx.try_send(event) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                tracing::warn!(
                                    "postgres event channel full; dropping notification"
                                );
                            }
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        backoff_ms,
                        "postgres LISTEN connection error; reconnecting"
                    );
                    loop {
                        tokio::select! {
                            _ = tx.closed() => return,
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                        match connect_listener(&pool).await {
                            Ok(reconnected) => {
                                listener = reconnected;
                                backoff_ms = RECONNECT_INITIAL_MS;
                                tracing::info!("postgres LISTEN connection restored");
                                break;
                            }
                            Err(conn_err) => {
                                backoff_ms = (backoff_ms.saturating_mul(2)).min(RECONNECT_MAX_MS);
                                tracing::warn!(
                                    error = %conn_err,
                                    next_backoff_ms = backoff_ms,
                                    "postgres LISTEN reconnect failed"
                                );
                            }
                        }
                    }
                }
            }
        }
    });

    Ok(Some(rx))
}
