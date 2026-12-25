//! PostgreSQL namespace persistence operations.

use schedar_core::{Namespace, DEFAULT_NAMESPACE};
use uuid::Uuid;

use super::rows::row_to_namespace;
use super::{map_pg_conflict, PostgresStore};
use crate::error::{StorageError, StorageResult};
use crate::traits::CreateNamespace;

pub(super) async fn ensure_default_namespace(store: &PostgresStore) -> StorageResult<Namespace> {
    let id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO namespaces (id, name, description) VALUES ($1, $2, 'Default namespace') ON CONFLICT (name) DO NOTHING",
    )
    .bind(id)
    .bind(DEFAULT_NAMESPACE)
    .execute(store.pool())
    .await?;

    let row = sqlx::query("SELECT * FROM namespaces WHERE name = $1")
        .bind(DEFAULT_NAMESPACE)
        .fetch_one(store.pool())
        .await?;
    row_to_namespace(&row)
}

pub(super) async fn list_namespaces(store: &PostgresStore) -> StorageResult<Vec<Namespace>> {
    let rows = sqlx::query("SELECT * FROM namespaces ORDER BY name ASC")
        .fetch_all(store.pool())
        .await?;
    rows.iter().map(row_to_namespace).collect()
}

pub(super) async fn create_namespace(
    store: &PostgresStore,
    req: CreateNamespace,
) -> StorageResult<Namespace> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "namespace name cannot be empty".to_string(),
        ));
    }
    let id = Uuid::now_v7();
    let row = sqlx::query(
        "INSERT INTO namespaces (id, name, description) VALUES ($1, $2, $3) RETURNING *",
    )
    .bind(id)
    .bind(&req.name)
    .bind(&req.description)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "namespace already exists"))?;
    row_to_namespace(&row)
}

pub(super) async fn get_namespace_by_name(
    store: &PostgresStore,
    name: &str,
) -> StorageResult<Option<Namespace>> {
    let row = sqlx::query("SELECT * FROM namespaces WHERE name = $1")
        .bind(name)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_namespace).transpose()
}
