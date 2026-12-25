//! SQLite task log chunk storage and querying.

use chrono::{DateTime, Utc};
use schedar_core::{TaskAttempt, TaskLogChunk};
use uuid::Uuid;

use super::rows::{row_to_log_chunk, row_to_task_attempt};
use super::SqliteStore;
use crate::error::StorageResult;
use crate::traits::NewLogChunk;

pub(super) async fn append_log_chunks(
    store: &SqliteStore,
    attempt_id: Uuid,
    chunks: &[NewLogChunk],
) -> StorageResult<i64> {
    let mut tx = store.begin_immediate().await?;
    let mut added_bytes = 0_i64;
    for chunk in chunks {
        let res = sqlx::query(
            r#"
            INSERT INTO task_log_chunks (attempt_id, seq, stream, data, ts)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (attempt_id, seq) DO NOTHING
            "#,
        )
        .bind(attempt_id.to_string())
        .bind(chunk.seq)
        .bind(chunk.stream.as_str())
        .bind(&chunk.data)
        .bind(chunk.ts.timestamp_millis())
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() > 0 {
            added_bytes += chunk.data.len() as i64;
        }
    }

    if added_bytes > 0 {
        sqlx::query("UPDATE task_attempts SET log_bytes = log_bytes + ? WHERE id = ?")
            .bind(added_bytes)
            .bind(attempt_id.to_string())
            .execute(&mut *tx)
            .await?;
    }

    let max_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM task_log_chunks WHERE attempt_id = ?",
    )
    .bind(attempt_id.to_string())
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(max_seq)
}

pub(super) async fn list_log_chunks(
    store: &SqliteStore,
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
        WHERE attempt_id = ?
          AND (? IS NULL OR seq > ?)
        ORDER BY seq ASC
        LIMIT ?
        "#,
    )
    .bind(attempt_id.to_string())
    .bind(after_seq)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_log_chunk).collect()
}

pub(super) async fn get_task_attempt(
    store: &SqliteStore,
    attempt_id: Uuid,
) -> StorageResult<Option<TaskAttempt>> {
    let row = sqlx::query("SELECT * FROM task_attempts WHERE id = ?")
        .bind(attempt_id.to_string())
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_task_attempt).transpose()
}

pub(super) async fn list_archivable_attempts(
    store: &SqliteStore,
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
          AND finished_at <= ?
        ORDER BY finished_at ASC
        LIMIT ?
        "#,
    )
    .bind(finished_before.timestamp_millis())
    .bind(limit)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_task_attempt).collect()
}

pub(super) async fn mark_attempt_logs_archived(
    store: &SqliteStore,
    attempt_id: Uuid,
    log_uri: &str,
) -> StorageResult<bool> {
    let mut tx = store.begin_immediate().await?;
    let res = sqlx::query("UPDATE task_attempts SET log_uri = ? WHERE id = ? AND log_uri IS NULL")
        .bind(log_uri)
        .bind(attempt_id.to_string())
        .execute(&mut *tx)
        .await?;
    if res.rows_affected() == 0 {
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query("DELETE FROM task_log_chunks WHERE attempt_id = ?")
        .bind(attempt_id.to_string())
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}
