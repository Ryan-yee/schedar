//! Task attempt log history (REST) and live SSE streaming handlers.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use futures::stream::Stream;
use schedar_core::{TaskAttemptStatus, TaskLogChunk};
use schedar_storage::Storage;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Receiver;
use uuid::Uuid;

use crate::auth::RequireViewer;
use crate::dto::{
    ListResponse, LogChunkDto, LogDoneEvent, LogListResponse, LogStreamQuery, LogsQuery,
};
use crate::error::ApiResult;
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/attempts/{id}/logs",
    tag = "logs",
    params(
        ("id" = Uuid, Path, description = "TaskAttempt ID"),
        LogsQuery
    ),
    responses((status = 200, description = "Log chunks after seq", body = LogListResponse))
)]
pub async fn list_attempt_logs(
    State(state): State<AppState>,
    _principal: RequireViewer,
    Path(id): Path<Uuid>,
    Query(query): Query<LogsQuery>,
) -> ApiResult<Json<ListResponse<LogChunkDto>>> {
    let limit = query.limit.unwrap_or(500).clamp(1, 2000);
    let after_seq = if query.after_seq > 0 {
        Some(query.after_seq)
    } else {
        None
    };
    let chunks = state.storage.list_log_chunks(id, after_seq, limit).await?;
    let items = chunks.into_iter().map(LogChunkDto::from).collect();
    Ok(Json(ListResponse::new(items)))
}

struct LogStreamState {
    storage: Arc<dyn Storage>,
    attempt_id: Uuid,
    log_rx: Receiver<TaskLogChunk>,
    done_rx: Receiver<TaskAttemptStatus>,
    pending: VecDeque<Event>,
    last_seq: i64,
    finished: bool,
}

fn make_log_event(dto: &LogChunkDto) -> Event {
    let data = serde_json::to_string(dto).unwrap_or_else(|_| "{}".to_string());
    Event::default().event("log").data(data)
}

fn make_done_event(status: String) -> Event {
    let data = serde_json::to_string(&LogDoneEvent { status })
        .unwrap_or_else(|_| r#"{"status":"done"}"#.to_string());
    Event::default().event("done").data(data)
}

async fn backfill_chunks(st: &mut LogStreamState) {
    const PAGE_SIZE: i64 = 500;
    loop {
        let after = if st.last_seq > 0 {
            Some(st.last_seq)
        } else {
            None
        };
        match st
            .storage
            .list_log_chunks(st.attempt_id, after, PAGE_SIZE)
            .await
        {
            Ok(chunks) => {
                let count = chunks.len();
                for chunk in chunks {
                    if chunk.seq > st.last_seq {
                        st.last_seq = chunk.seq;
                        st.pending
                            .push_back(make_log_event(&LogChunkDto::from(chunk)));
                    }
                }
                if (count as i64) < PAGE_SIZE {
                    break;
                }
            }
            Err(err) => {
                tracing::warn!(attempt_id = %st.attempt_id, error = %err, "failed to backfill log chunks for SSE");
                break;
            }
        }
    }
}

pub async fn stream_attempt_logs(
    State(state): State<AppState>,
    _principal: RequireViewer,
    Path(id): Path<Uuid>,
    Query(query): Query<LogStreamQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // Subscribe BEFORE flushing historical chunks from DB so no chunk emitted in between is lost.
    let log_rx = state.bridge.subscribe_logs(id).await;
    let done_rx = state.bridge.subscribe_attempt_done(id).await;

    let mut initial = LogStreamState {
        storage: state.storage.clone(),
        attempt_id: id,
        log_rx,
        done_rx,
        pending: VecDeque::new(),
        last_seq: query.after_seq.max(0),
        finished: false,
    };

    backfill_chunks(&mut initial).await;

    let stream = futures::stream::unfold(initial, |mut st| async move {
        if let Some(ev) = st.pending.pop_front() {
            return Some((Ok(ev), st));
        }
        if st.finished {
            return None;
        }

        loop {
            tokio::select! {
                biased;
                msg = st.log_rx.recv() => {
                    match msg {
                        Ok(chunk) => {
                            if chunk.seq > st.last_seq {
                                st.last_seq = chunk.seq;
                                let ev = make_log_event(&LogChunkDto::from(chunk));
                                return Some((Ok(ev), st));
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            backfill_chunks(&mut st).await;
                            if let Some(ev) = st.pending.pop_front() {
                                return Some((Ok(ev), st));
                            }
                        }
                        Err(RecvError::Closed) => {
                            backfill_chunks(&mut st).await;
                            let status = match st.done_rx.try_recv() {
                                Ok(s) => s.as_str().to_string(),
                                Err(_) => "closed".to_string(),
                            };
                            st.finished = true;
                            st.pending.push_back(make_done_event(status));
                            return st.pending.pop_front().map(|ev| (Ok(ev), st));
                        }
                    }
                }
                done = st.done_rx.recv() => {
                    let status = match done {
                        Ok(s) => s.as_str().to_string(),
                        Err(RecvError::Closed) | Err(RecvError::Lagged(_)) => "done".to_string(),
                    };
                    // Drain any live chunks that arrived just before completion.
                    while let Ok(chunk) = st.log_rx.try_recv() {
                        if chunk.seq > st.last_seq {
                            st.last_seq = chunk.seq;
                            st.pending.push_back(make_log_event(&LogChunkDto::from(chunk)));
                        }
                    }
                    // Final DB backfill to ensure nothing was missed during lag.
                    backfill_chunks(&mut st).await;
                    st.finished = true;
                    st.pending.push_back(make_done_event(status));
                    return st.pending.pop_front().map(|ev| (Ok(ev), st));
                }
            }
        }
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    )
}
