//! PostgreSQL `LISTEN/NOTIFY` cross-node wakeup, cancellation, and live log event bus.

use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use chrono::{DateTime, Utc};
use schedar_core::{LogStream, TaskAttemptStatus, TaskLogChunk};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgListener, PgPool};
use sqlx::{Postgres, Transaction};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::PostgresStore;
use crate::error::StorageResult;
use crate::traits::{CancelAffectedTask, CancelNotifyReason, NewLogChunk, StorageEvent};

pub(super) const CHANNEL_TASK_READY: &str = "schedar_task_ready";
pub(super) const CHANNEL_CANCEL_TASK: &str = "schedar_cancel_task";
pub(super) const CHANNEL_LOG_CHUNK: &str = "schedar_log_chunk";
pub(super) const CHANNEL_ATTEMPT_DONE: &str = "schedar_attempt_done";

const EVENT_CHANNEL_CAPACITY: usize = 2048;
const RECONNECT_INITIAL_MS: u64 = 250;
const RECONNECT_MAX_MS: u64 = 5_000;
const MAX_INLINE_RAW_BYTES: usize = 4_500;
const MAX_NOTIFY_PAYLOAD_BYTES: usize = 7_500;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CancelTaskNotifyPayload {
    worker_id: Option<Uuid>,
    task_instance_id: Uuid,
    attempt_id: Uuid,
    reason: CancelNotifyReason,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InlineLogChunk {
    seq: i64,
    stream: LogStream,
    data_b64: String,
    ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LogChunkNotifyPayload {
    attempt_id: Uuid,
    min_seq: i64,
    max_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chunks: Option<Vec<InlineLogChunk>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AttemptDoneNotifyPayload {
    attempt_id: Uuid,
    status: TaskAttemptStatus,
}

fn encode_log_notify_payload(
    attempt_id: Uuid,
    chunks: &[&NewLogChunk],
) -> StorageResult<Option<String>> {
    if chunks.is_empty() {
        return Ok(None);
    }

    let mut min_seq = i64::MAX;
    let mut max_seq = i64::MIN;
    let mut total_raw_bytes = 0usize;
    for chunk in chunks {
        min_seq = min_seq.min(chunk.seq);
        max_seq = max_seq.max(chunk.seq);
        total_raw_bytes = total_raw_bytes.saturating_add(chunk.data.len());
    }

    if total_raw_bytes <= MAX_INLINE_RAW_BYTES {
        let inline_chunks = chunks
            .iter()
            .map(|c| InlineLogChunk {
                seq: c.seq,
                stream: c.stream,
                data_b64: BASE64_STANDARD.encode(&c.data),
                ts_ms: c.ts.timestamp_millis(),
            })
            .collect();
        let payload = serde_json::to_string(&LogChunkNotifyPayload {
            attempt_id,
            min_seq,
            max_seq,
            chunks: Some(inline_chunks),
        })?;
        if payload.len() <= MAX_NOTIFY_PAYLOAD_BYTES {
            return Ok(Some(payload));
        }
    }

    let pointer_only = serde_json::to_string(&LogChunkNotifyPayload {
        attempt_id,
        min_seq,
        max_seq,
        chunks: None,
    })?;
    Ok(Some(pointer_only))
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

pub(super) async fn notify_log_chunks_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt_id: Uuid,
    chunks: &[&NewLogChunk],
) -> StorageResult<()> {
    let Some(payload) = encode_log_notify_payload(attempt_id, chunks)? else {
        return Ok(());
    };
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL_LOG_CHUNK)
        .bind(payload)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn notify_attempt_done_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt_id: Uuid,
    status: TaskAttemptStatus,
) -> StorageResult<()> {
    let payload = serde_json::to_string(&AttemptDoneNotifyPayload { attempt_id, status })?;
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL_ATTEMPT_DONE)
        .bind(payload)
        .execute(&mut **tx)
        .await?;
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
        CHANNEL_LOG_CHUNK => match serde_json::from_str::<LogChunkNotifyPayload>(payload) {
            Ok(data) => {
                let chunks = data.chunks.map(|items| {
                    items
                        .into_iter()
                        .filter_map(|item| {
                            let bytes = BASE64_STANDARD.decode(item.data_b64).ok()?;
                            let ts = DateTime::from_timestamp_millis(item.ts_ms)
                                .unwrap_or_else(Utc::now);
                            Some(TaskLogChunk {
                                attempt_id: data.attempt_id,
                                seq: item.seq,
                                stream: item.stream,
                                data: bytes,
                                ts,
                            })
                        })
                        .collect()
                });
                Some(StorageEvent::LogAppended {
                    attempt_id: data.attempt_id,
                    min_seq: data.min_seq,
                    max_seq: data.max_seq,
                    chunks,
                })
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to parse schedar_log_chunk payload");
                None
            }
        },
        CHANNEL_ATTEMPT_DONE => match serde_json::from_str::<AttemptDoneNotifyPayload>(payload) {
            Ok(data) => Some(StorageEvent::AttemptDone {
                attempt_id: data.attempt_id,
                status: data.status,
            }),
            Err(err) => {
                tracing::warn!(error = %err, "failed to parse schedar_attempt_done payload");
                None
            }
        },
        _ => None,
    }
}

async fn connect_listener(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener
        .listen_all([
            CHANNEL_TASK_READY,
            CHANNEL_CANCEL_TASK,
            CHANNEL_LOG_CHUNK,
            CHANNEL_ATTEMPT_DONE,
        ])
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_log_notify_round_trips_including_binary_bytes() {
        let attempt_id = Uuid::now_v7();
        let ts1 = DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();
        let ts2 = DateTime::from_timestamp_millis(1_700_000_000_456).unwrap();
        let c1 = NewLogChunk {
            seq: 3,
            stream: LogStream::Stdout,
            data: vec![0xff, 0x00, b'h', b'i'],
            ts: ts1,
        };
        let c2 = NewLogChunk {
            seq: 4,
            stream: LogStream::Stderr,
            data: b"oops\n".to_vec(),
            ts: ts2,
        };
        let refs = vec![&c1, &c2];
        let payload = encode_log_notify_payload(attempt_id, &refs)
            .unwrap()
            .expect("payload expected");
        assert!(payload.len() < 8_000);

        let parsed = parse_notification(CHANNEL_LOG_CHUNK, &payload).expect("should parse");
        match parsed {
            StorageEvent::LogAppended {
                attempt_id: got_id,
                min_seq,
                max_seq,
                chunks,
            } => {
                assert_eq!(got_id, attempt_id);
                assert_eq!(min_seq, 3);
                assert_eq!(max_seq, 4);
                let items = chunks.expect("small batch should be inline");
                assert_eq!(items.len(), 2);
                assert_eq!(items[0].data, vec![0xff, 0x00, b'h', b'i']);
                assert_eq!(items[0].stream, LogStream::Stdout);
                assert_eq!(items[0].ts, ts1);
                assert_eq!(items[1].data, b"oops\n".to_vec());
                assert_eq!(items[1].stream, LogStream::Stderr);
                assert_eq!(items[1].ts, ts2);
            }
            other => panic!("expected LogAppended, got {other:?}"),
        }
    }

    #[test]
    fn oversized_log_notify_falls_back_to_pointer_only() {
        let attempt_id = Uuid::now_v7();
        let now = Utc::now();
        let c1 = NewLogChunk {
            seq: 10,
            stream: LogStream::Stdout,
            data: vec![b'a'; 3_000],
            ts: now,
        };
        let c2 = NewLogChunk {
            seq: 12,
            stream: LogStream::Stdout,
            data: vec![b'b'; 2_000],
            ts: now,
        };
        let refs = vec![&c1, &c2];
        let payload = encode_log_notify_payload(attempt_id, &refs)
            .unwrap()
            .expect("payload expected");
        assert!(payload.len() < 8_000);

        let parsed = parse_notification(CHANNEL_LOG_CHUNK, &payload).expect("should parse");
        match parsed {
            StorageEvent::LogAppended {
                attempt_id: got_id,
                min_seq,
                max_seq,
                chunks,
            } => {
                assert_eq!(got_id, attempt_id);
                assert_eq!(min_seq, 10);
                assert_eq!(max_seq, 12);
                assert!(chunks.is_none(), "oversized batch must be pointer-only");
            }
            other => panic!("expected LogAppended, got {other:?}"),
        }
    }

    #[test]
    fn attempt_done_notify_round_trips() {
        let attempt_id = Uuid::now_v7();
        let payload = serde_json::to_string(&AttemptDoneNotifyPayload {
            attempt_id,
            status: TaskAttemptStatus::Succeeded,
        })
        .unwrap();
        let parsed = parse_notification(CHANNEL_ATTEMPT_DONE, &payload).expect("should parse");
        assert_eq!(
            parsed,
            StorageEvent::AttemptDone {
                attempt_id,
                status: TaskAttemptStatus::Succeeded,
            }
        );
    }
}
