//! SQLite namespace persistence operations.

use chrono::Utc;
use schedar_core::{Namespace, DEFAULT_NAMESPACE};
use uuid::Uuid;

use super::rows::row_to_namespace;
use super::{map_sqlite_conflict, SqliteStore};
use crate::error::{StorageError, StorageResult};
use crate::traits::CreateNamespace;

pub(super) async fn ensure_default_namespace(store: &SqliteStore) -> StorageResult<Namespace> {
    let now_ms = Utc::now().timestamp_millis();
    let id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO namespaces (id, name, description, created_at, updated_at) VALUES (?, ?, 'Default namespace', ?, ?) ON CONFLICT (name) DO NOTHING",
    )
    .bind(id.to_string())
    .bind(DEFAULT_NAMESPACE)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await?;

    let row = sqlx::query("SELECT * FROM namespaces WHERE name = ?")
        .bind(DEFAULT_NAMESPACE)
        .fetch_one(store.write_pool())
        .await?;
    row_to_namespace(&row)
}

pub(super) async fn list_namespaces(store: &SqliteStore) -> StorageResult<Vec<Namespace>> {
    let rows = sqlx::query("SELECT * FROM namespaces ORDER BY name ASC")
        .fetch_all(store.read_pool())
        .await?;
    rows.iter().map(row_to_namespace).collect()
}

pub(super) async fn create_namespace(
    store: &SqliteStore,
    req: CreateNamespace,
) -> StorageResult<Namespace> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "namespace name cannot be empty".to_string(),
        ));
    }
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    sqlx::query(
        "INSERT INTO namespaces (id, name, description, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
    )
    .bind(id.to_string())
    .bind(&req.name)
    .bind(&req.description)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "namespace already exists"))?;

    let row = sqlx::query("SELECT * FROM namespaces WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_namespace(&row)
}

pub(super) async fn get_namespace_by_name(
    store: &SqliteStore,
    name: &str,
) -> StorageResult<Option<Namespace>> {
    let row = sqlx::query("SELECT * FROM namespaces WHERE name = ?")
        .bind(name)
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_namespace).transpose()
}
