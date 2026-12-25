//! PostgreSQL task log chunk storage and querying.

use schedar_core::TaskLogChunk;
use uuid::Uuid;

use super::rows::row_to_log_chunk;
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
