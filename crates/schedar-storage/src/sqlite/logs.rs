//! SQLite task log chunk storage and querying.

use schedar_core::TaskLogChunk;
use uuid::Uuid;

use super::rows::row_to_log_chunk;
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
