//! Task attempt log history (REST) and sticky-less live SSE streaming handlers.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use futures::stream::Stream;
use schedar_core::{LogStream, TaskAttemptStatus, TaskLogChunk};
use schedar_storage::{decode_log_chunks_ndjson, LogArchiveStore, Storage};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Receiver;
use tokio::time::{Interval, MissedTickBehavior};
use uuid::Uuid;

use crate::auth::{AuthPrincipal, RequireViewer};
use crate::dto::{
    ListResponse, LogChunkDto, LogDoneEvent, LogListResponse, LogStreamQuery, LogsQuery,
};
use crate::error::ApiResult;
use crate::state::AppState;

/// Strips ANSI CSI escape sequences (`ESC [ ... <final byte 0x40..=0x7E>`) so keyword
/// search matches visible text regardless of terminal color codes.
fn strip_ansi_csi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for seq_ch in chars.by_ref() {
                if ('\x40'..='\x7e').contains(&seq_ch) {
                    break;
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn chunk_matches(
    chunk: &TaskLogChunk,
    stream_filter: Option<LogStream>,
    needle_lower: Option<&str>,
) -> bool {
    if let Some(expected) = stream_filter {
        if chunk.stream != expected {
            return false;
        }
    }
    if let Some(needle) = needle_lower {
        let text = String::from_utf8_lossy(&chunk.data);
        let plain = strip_ansi_csi(&text);
        if !plain.to_lowercase().contains(needle) {
            return false;
        }
    }
    true
}

async fn load_archived_log_chunks(
    storage: &dyn Storage,
    archive: Option<&dyn LogArchiveStore>,
    attempt_id: Uuid,
    after_seq: Option<i64>,
    limit: i64,
    stream_filter: Option<LogStream>,
    needle_lower: Option<&str>,
) -> ApiResult<Vec<TaskLogChunk>> {
    let Some(archive_store) = archive else {
        return Ok(Vec::new());
    };
    let Some(attempt) = storage.get_task_attempt(attempt_id).await? else {
        return Ok(Vec::new());
    };
    let Some(log_uri) = attempt.log_uri else {
        return Ok(Vec::new());
    };
    let raw = archive_store.get_object(&log_uri).await?;
    let all = decode_log_chunks_ndjson(attempt_id, &raw)?;
    let min_seq = after_seq.unwrap_or(0);
    let filtered = all
        .into_iter()
        .filter(|c| c.seq > min_seq && chunk_matches(c, stream_filter, needle_lower))
        .take(limit.max(0) as usize)
        .collect();
    Ok(filtered)
}

async fn load_attempt_log_chunks(
    storage: &dyn Storage,
    archive: Option<&dyn LogArchiveStore>,
    attempt_id: Uuid,
    after_seq: Option<i64>,
    limit: i64,
    stream_filter: Option<LogStream>,
    query: Option<&str>,
) -> ApiResult<Vec<TaskLogChunk>> {
    let needle_lower = query
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase);

    if stream_filter.is_none() && needle_lower.is_none() {
        let chunks = storage
            .list_log_chunks(attempt_id, after_seq, limit)
            .await?;
        if !chunks.is_empty() {
            return Ok(chunks);
        }
        return load_archived_log_chunks(
            storage, archive, attempt_id, after_seq, limit, None, None,
        )
        .await;
    }

    const SCAN_PAGE_SIZE: i64 = 500;
    let target = limit.max(0) as usize;
    let mut matched = Vec::new();
    let mut cursor = after_seq;
    let mut saw_any_db_chunk = false;

    while matched.len() < target {
        let page = storage
            .list_log_chunks(attempt_id, cursor, SCAN_PAGE_SIZE)
            .await?;
        if page.is_empty() {
            break;
        }
        saw_any_db_chunk = true;
        let page_len = page.len() as i64;
        for chunk in page {
            cursor = Some(chunk.seq);
            if chunk_matches(&chunk, stream_filter, needle_lower.as_deref()) {
                matched.push(chunk);
                if matched.len() >= target {
                    break;
                }
            }
        }
        if page_len < SCAN_PAGE_SIZE {
            break;
        }
    }

    if !saw_any_db_chunk && matched.is_empty() {
        // Distinguish "no chunks after cursor" from "chunks purged into cold archive".
        let any_in_db = after_seq.is_none()
            || !storage
                .list_log_chunks(attempt_id, None, 1)
                .await?
                .is_empty();
        if after_seq.is_none() || !any_in_db {
            return load_archived_log_chunks(
                storage,
                archive,
                attempt_id,
                after_seq,
                limit,
                stream_filter,
                needle_lower.as_deref(),
            )
            .await;
        }
    }

    Ok(matched)
}

async fn enforce_attempt_access(
    state: &AppState,
    principal: &AuthPrincipal,
    attempt_id: Uuid,
) -> ApiResult<()> {
    if principal.is_global() {
        return Ok(());
    }
    let Some(attempt) = state.storage.get_task_attempt(attempt_id).await? else {
        return Err(crate::error::ApiError::not_found(format!(
            "task attempt `{attempt_id}` not found"
        )));
    };
    let Some(execution) = state.storage.get_execution(attempt.execution_id).await? else {
        return Err(crate::error::ApiError::not_found(format!(
            "execution `{}` not found",
            attempt.execution_id
        )));
    };
    principal
        .require_namespace_id_role(
            &*state.storage,
            execution.namespace_id,
            schedar_core::Role::Viewer,
        )
        .await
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
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
    Query(query): Query<LogsQuery>,
) -> ApiResult<Json<ListResponse<LogChunkDto>>> {
    enforce_attempt_access(&state, &principal, id).await?;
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
        query.stream,
        query.q.as_deref(),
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
    log_rx_closed: bool,
    done_rx_closed: bool,
    tail_interval: Interval,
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
            None,
            None,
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

async fn finalize_with_status(st: &mut LogStreamState, status: String) {
    backfill_chunks(st).await;
    st.finished = true;
    st.pending.push_back(make_done_event(status));
}

pub async fn stream_attempt_logs(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
    Query(query): Query<LogStreamQuery>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    enforce_attempt_access(&state, &principal, id).await?;
    // Subscribe BEFORE flushing historical chunks from DB so no chunk emitted in between is lost.
    let log_rx = state.bridge.subscribe_logs(id).await;
    let done_rx = state.bridge.subscribe_attempt_done(id).await;

    let mut tail_interval =
        tokio::time::interval(state.sse_tail_poll_interval.max(Duration::from_millis(20)));
    tail_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate first tick; initial history is flushed right below.
    tail_interval.tick().await;

    let mut initial = LogStreamState {
        storage: state.storage.clone(),
        archive: state.log_archive.clone(),
        attempt_id: id,
        log_rx,
        done_rx,
        log_rx_closed: false,
        done_rx_closed: false,
        tail_interval,
        pending: VecDeque::new(),
        last_seq: query.after_seq.max(0),
        finished: false,
    };

    backfill_chunks(&mut initial).await;

    if let Ok(Some(attempt)) = state.storage.get_task_attempt(id).await {
        if attempt.status.is_terminal() {
            // Re-run backfill in case the final chunks landed right as the attempt finished.
            finalize_with_status(&mut initial, attempt.status.as_str().to_string()).await;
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
                msg = st.log_rx.recv(), if !st.log_rx_closed => {
                    match msg {
                        Ok(chunk) => {
                            if chunk.seq > st.last_seq {
                                // Fill any sequence gap from DB before emitting the newer chunk.
                                if chunk.seq > st.last_seq.saturating_add(1) {
                                    backfill_chunks(&mut st).await;
                                }
                                if chunk.seq > st.last_seq {
                                    st.last_seq = chunk.seq;
                                    st.pending.push_back(make_log_event(&LogChunkDto::from(chunk)));
                                }
                                st.tail_interval.reset();
                                if let Some(ev) = st.pending.pop_front() {
                                    return Some((Ok(ev), st));
                                }
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            backfill_chunks(&mut st).await;
                            if let Some(ev) = st.pending.pop_front() {
                                return Some((Ok(ev), st));
                            }
                        }
                        Err(RecvError::Closed) => {
                            st.log_rx_closed = true;
                            backfill_chunks(&mut st).await;
                            match st.storage.get_task_attempt(st.attempt_id).await {
                                Ok(Some(attempt)) if attempt.status.is_terminal() => {
                                    finalize_with_status(&mut st, attempt.status.as_str().to_string()).await;
                                }
                                Ok(None) if st.done_rx_closed => {
                                    st.finished = true;
                                    st.pending.push_back(make_done_event("closed".to_string()));
                                }
                                _ => {}
                            }
                            if let Some(ev) = st.pending.pop_front() {
                                return Some((Ok(ev), st));
                            }
                        }
                    }
                }
                done = st.done_rx.recv(), if !st.done_rx_closed => {
                    match done {
                        Ok(status) => {
                            // Drain any live chunks that arrived just before completion.
                            while let Ok(chunk) = st.log_rx.try_recv() {
                                if chunk.seq > st.last_seq {
                                    st.last_seq = chunk.seq;
                                    st.pending.push_back(make_log_event(&LogChunkDto::from(chunk)));
                                }
                            }
                            // Final DB backfill to ensure nothing was missed during lag.
                            finalize_with_status(&mut st, status.as_str().to_string()).await;
                            return st.pending.pop_front().map(|ev| (Ok(ev), st));
                        }
                        Err(RecvError::Lagged(_)) => {
                            if let Ok(Some(attempt)) = st.storage.get_task_attempt(st.attempt_id).await {
                                if attempt.status.is_terminal() {
                                    finalize_with_status(&mut st, attempt.status.as_str().to_string()).await;
                                    return st.pending.pop_front().map(|ev| (Ok(ev), st));
                                }
                            }
                            backfill_chunks(&mut st).await;
                            if let Some(ev) = st.pending.pop_front() {
                                return Some((Ok(ev), st));
                            }
                        }
                        Err(RecvError::Closed) => {
                            st.done_rx_closed = true;
                            match st.storage.get_task_attempt(st.attempt_id).await {
                                Ok(Some(attempt)) if attempt.status.is_terminal() => {
                                    finalize_with_status(&mut st, attempt.status.as_str().to_string()).await;
                                }
                                Ok(None) if st.log_rx_closed => {
                                    finalize_with_status(&mut st, "closed".to_string()).await;
                                }
                                _ => {}
                            }
                            if let Some(ev) = st.pending.pop_front() {
                                return Some((Ok(ev), st));
                            }
                        }
                    }
                }
                _ = st.tail_interval.tick() => {
                    backfill_chunks(&mut st).await;
                    if let Ok(Some(attempt)) = st.storage.get_task_attempt(st.attempt_id).await {
                        if attempt.status.is_terminal() {
                            finalize_with_status(&mut st, attempt.status.as_str().to_string()).await;
                        }
                    }
                    if let Some(ev) = st.pending.pop_front() {
                        return Some((Ok(ev), st));
                    }
                }
            }
        }
    });

    Ok(Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_ansi_csi_removes_sgr_sequences() {
        let raw = "\x1b[31mERROR\x1b[0m: connection \x1b[1;33mreset\x1b[0m";
        assert_eq!(strip_ansi_csi(raw), "ERROR: connection reset");
    }
}
