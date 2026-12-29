//! PostgreSQL task log chunk storage and querying.

use chrono::{DateTime, Utc};
use schedar_core::{TaskAttempt, TaskLogChunk};
use uuid::Uuid;

use super::rows::{row_to_log_chunk, row_to_task_attempt};
use super::PostgresStore;
use crate::error::StorageResult;
use crate::traits::NewLogChunk;

pub(super) async fn append_log_chunks(
    store: &PostgresStore,
    attempt_id: Uuid,
    chunks: &[NewLogChunk],
) -> StorageResult<i64> {
    let mut tx = store.pool().begin().await?;
    let mut added_bytes = 0_i64;
    let mut inserted: Vec<&NewLogChunk> = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let res = sqlx::query(
            r#"
            INSERT INTO task_log_chunks (attempt_id, seq, stream, data, ts)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (attempt_id, seq) DO NOTHING
            "#,
        )
        .bind(attempt_id)
        .bind(chunk.seq)
        .bind(chunk.stream.as_str())
        .bind(&chunk.data)
        .bind(chunk.ts)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() > 0 {
            added_bytes += chunk.data.len() as i64;
            inserted.push(chunk);
        }
    }

    if added_bytes > 0 {
        sqlx::query("UPDATE task_attempts SET log_bytes = log_bytes + $1 WHERE id = $2")
            .bind(added_bytes)
            .bind(attempt_id)
            .execute(&mut *tx)
            .await?;
    }

    let max_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM task_log_chunks WHERE attempt_id = $1",
    )
    .bind(attempt_id)
    .fetch_one(&mut *tx)
    .await?;

    if !inserted.is_empty() {
        super::events::notify_log_chunks_tx(&mut tx, attempt_id, &inserted).await?;
    }

    tx.commit().await?;
    Ok(max_seq)
}

pub(super) async fn list_log_chunks(
    store: &PostgresStore,
    attempt_id: Uuid,
    after_seq: Option<i64>,
    limit: i64,
) -> StorageResult<Vec<TaskLogChunk>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        SELECT * FROM task_log_chunks
        WHERE attempt_id = $1
          AND ($2::bigint IS NULL OR seq > $2)
        ORDER BY seq ASC
        LIMIT $3
        "#,
    )
    .bind(attempt_id)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_log_chunk).collect()
}

pub(super) async fn get_task_attempt(
    store: &PostgresStore,
    attempt_id: Uuid,
) -> StorageResult<Option<TaskAttempt>> {
    let row = sqlx::query("SELECT * FROM task_attempts WHERE id = $1")
        .bind(attempt_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_task_attempt).transpose()
}

pub(super) async fn list_archivable_attempts(
    store: &PostgresStore,
    finished_before: DateTime<Utc>,
    limit: i64,
) -> StorageResult<Vec<TaskAttempt>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        SELECT * FROM task_attempts
        WHERE log_uri IS NULL
          AND log_bytes > 0
          AND finished_at IS NOT NULL
          AND finished_at <= $1
        ORDER BY finished_at ASC
        LIMIT $2
        "#,
    )
    .bind(finished_before)
    .bind(limit)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_task_attempt).collect()
}

pub(super) async fn mark_attempt_logs_archived(
    store: &PostgresStore,
    attempt_id: Uuid,
    log_uri: &str,
) -> StorageResult<bool> {
    let mut tx = store.pool().begin().await?;
    let res =
        sqlx::query("UPDATE task_attempts SET log_uri = $1 WHERE id = $2 AND log_uri IS NULL")
            .bind(log_uri)
            .bind(attempt_id)
            .execute(&mut *tx)
            .await?;
    if res.rows_affected() == 0 {
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query("DELETE FROM task_log_chunks WHERE attempt_id = $1")
        .bind(attempt_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}
