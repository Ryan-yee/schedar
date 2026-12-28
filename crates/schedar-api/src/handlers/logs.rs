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
use schedar_storage::{decode_log_chunks_ndjson, LogArchiveStore, Storage};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Receiver;
use uuid::Uuid;

use crate::auth::RequireViewer;
use crate::dto::{
    ListResponse, LogChunkDto, LogDoneEvent, LogListResponse, LogStreamQuery, LogsQuery,
};
use crate::error::ApiResult;
use crate::state::AppState;

async fn load_attempt_log_chunks(
    storage: &dyn Storage,
    archive: Option<&dyn LogArchiveStore>,
    attempt_id: Uuid,
    after_seq: Option<i64>,
    limit: i64,
) -> crate::error::ApiResult<Vec<TaskLogChunk>> {
    let chunks = storage
        .list_log_chunks(attempt_id, after_seq, limit)
        .await?;
    if !chunks.is_empty() {
        return Ok(chunks);
    }
    let Some(archive_store) = archive else {
        return Ok(chunks);
    };
    let Some(attempt) = storage.get_task_attempt(attempt_id).await? else {
        return Ok(chunks);
    };
    let Some(log_uri) = attempt.log_uri else {
        return Ok(chunks);
    };
    let raw = archive_store.get_object(&log_uri).await?;
    let all = decode_log_chunks_ndjson(attempt_id, &raw)?;
    let min_seq = after_seq.unwrap_or(0);
    let filtered = all
        .into_iter()
        .filter(|c| c.seq > min_seq)
        .take(limit.max(0) as usize)
        .collect();
    Ok(filtered)
}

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
    let chunks = load_attempt_log_chunks(
        &*state.storage,
        state.log_archive.as_deref(),
        id,
        after_seq,
        limit,
    )
    .await?;
    let items = chunks.into_iter().map(LogChunkDto::from).collect();
    Ok(Json(ListResponse::new(items)))
}

struct LogStreamState {
    storage: Arc<dyn Storage>,
    archive: Option<Arc<dyn LogArchiveStore>>,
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
        match load_attempt_log_chunks(
            &*st.storage,
            st.archive.as_deref(),
            st.attempt_id,
            after,
            PAGE_SIZE,
        )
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
        archive: state.log_archive.clone(),
        attempt_id: id,
        log_rx,
        done_rx,
        pending: VecDeque::new(),
        last_seq: query.after_seq.max(0),
        finished: false,
    };

    backfill_chunks(&mut initial).await;

    if let Ok(Some(attempt)) = state.storage.get_task_attempt(id).await {
        if attempt.status.is_terminal() {
            // Re-run backfill in case the final chunks landed right as the attempt finished.
            backfill_chunks(&mut initial).await;
            initial.finished = true;
            initial
                .pending
                .push_back(make_done_event(attempt.status.as_str().to_string()));
        }
    }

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
