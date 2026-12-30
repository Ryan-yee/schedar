//! PostgreSQL envelope-encrypted secrets, API keys, and audit logs.

use schedar_core::{ApiKey, AuditLog, SecretMetadata, SecretRecord};
use sqlx::postgres::PgRow;
use sqlx::Row;
use uuid::Uuid;

use super::{map_pg_conflict, PostgresStore};
use crate::common::parse_enum;
use crate::error::StorageResult;
use crate::traits::{
    AuditLogFilter, CreateApiKey, NewAuditLog, RotateSecretCiphertext, UpsertSecret,
};

fn row_to_secret_meta(row: &PgRow) -> StorageResult<SecretMetadata> {
    Ok(SecretMetadata {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        key_version: row.try_get("key_version")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn row_to_secret_record(row: &PgRow) -> StorageResult<SecretRecord> {
    Ok(SecretRecord {
        metadata: row_to_secret_meta(row)?,
        encrypted_dek: row.try_get("encrypted_dek")?,
        dek_nonce: row.try_get("dek_nonce")?,
        ciphertext: row.try_get("ciphertext")?,
        data_nonce: row.try_get("data_nonce")?,
    })
}

fn row_to_api_key(row: &PgRow) -> StorageResult<ApiKey> {
    Ok(ApiKey {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        key_prefix: row.try_get("key_prefix")?,
        role: parse_enum("api_keys.role", row.try_get("role")?)?,
        namespaces: row.try_get("namespaces")?,
        enabled: row.try_get("enabled")?,
        created_by: row.try_get("created_by")?,
        last_used_at: row.try_get("last_used_at")?,
        expires_at: row.try_get("expires_at")?,
        created_at: row.try_get("created_at")?,
    })
}

fn row_to_audit_log(row: &PgRow) -> StorageResult<AuditLog> {
    Ok(AuditLog {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        actor: row.try_get("actor")?,
        role: parse_enum("audit_logs.role", row.try_get("role")?)?,
        action: row.try_get("action")?,
        resource_type: row.try_get("resource_type")?,
        resource_id: row.try_get("resource_id")?,
        detail_json: row.try_get("detail_json")?,
        created_at: row.try_get("created_at")?,
    })
}

pub(super) async fn upsert_secret(
    store: &PostgresStore,
    req: UpsertSecret,
) -> StorageResult<SecretMetadata> {
    let id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO secrets (
            id, namespace_id, name, description, key_version,
            encrypted_dek, dek_nonce, ciphertext, data_nonce
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (namespace_id, name) DO UPDATE SET
            description = excluded.description,
            key_version = excluded.key_version,
            encrypted_dek = excluded.encrypted_dek,
            dek_nonce = excluded.dek_nonce,
            ciphertext = excluded.ciphertext,
            data_nonce = excluded.data_nonce,
            updated_at = NOW()
        RETURNING id, namespace_id, name, description, key_version, created_at, updated_at
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(&req.name)
    .bind(&req.description)
    .bind(req.key_version)
    .bind(&req.encrypted_dek)
    .bind(&req.dek_nonce)
    .bind(&req.ciphertext)
    .bind(&req.data_nonce)
    .fetch_one(store.pool())
    .await?;
    row_to_secret_meta(&row)
}

pub(super) async fn list_secrets(
    store: &PostgresStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<SecretMetadata>> {
    let rows = sqlx::query(
        r#"
        SELECT id, namespace_id, name, description, key_version, created_at, updated_at
        FROM secrets
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
        ORDER BY name ASC
        "#,
    )
    .bind(namespace_id)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_secret_meta).collect()
}

pub(super) async fn delete_secret(
    store: &PostgresStore,
    namespace_id: Uuid,
    name: &str,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM secrets WHERE namespace_id = $1 AND name = $2")
        .bind(namespace_id)
        .bind(name)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn get_secrets_by_names(
    store: &PostgresStore,
    namespace_id: Uuid,
    names: &[String],
) -> StorageResult<Vec<SecretRecord>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        SELECT * FROM secrets
        WHERE namespace_id = $1 AND name = ANY($2::text[])
        ORDER BY name ASC
        "#,
    )
    .bind(namespace_id)
    .bind(names)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_secret_record).collect()
}

pub(super) async fn list_secrets_for_rotation(
    store: &PostgresStore,
    target_version: i32,
    after_id: Option<Uuid>,
    limit: i64,
) -> StorageResult<Vec<SecretRecord>> {
    let limit = limit.clamp(1, 500);
    let rows = sqlx::query(
        r#"
        SELECT * FROM secrets
        WHERE key_version <> $1
          AND ($2::uuid IS NULL OR id > $2)
        ORDER BY id ASC
        LIMIT $3
        "#,
    )
    .bind(target_version)
    .bind(after_id)
    .bind(limit)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_secret_record).collect()
}

pub(super) async fn rotate_secret_ciphertext(
    store: &PostgresStore,
    req: RotateSecretCiphertext,
) -> StorageResult<bool> {
    let res = sqlx::query(
        r#"
        UPDATE secrets
        SET key_version = $1,
            encrypted_dek = $2,
            dek_nonce = $3,
            ciphertext = $4,
            data_nonce = $5,
            updated_at = NOW()
        WHERE id = $6 AND key_version = $7
        "#,
    )
    .bind(req.new_key_version)
    .bind(&req.encrypted_dek)
    .bind(&req.dek_nonce)
    .bind(&req.ciphertext)
    .bind(&req.data_nonce)
    .bind(req.secret_id)
    .bind(req.expected_key_version)
    .execute(store.pool())
    .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn create_api_key(
    store: &PostgresStore,
    req: CreateApiKey,
) -> StorageResult<ApiKey> {
    let id = Uuid::now_v7();
    let normalized_ns = schedar_core::normalize_namespace_scopes(&req.namespaces);
    let row = sqlx::query(
        r#"
        INSERT INTO api_keys (id, name, key_prefix, key_hash, role, namespaces, enabled, created_by, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6, TRUE, $7, $8)
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(&req.name)
    .bind(&req.key_prefix)
    .bind(&req.key_hash)
    .bind(req.role.as_str())
    .bind(&normalized_ns)
    .bind(&req.created_by)
    .bind(req.expires_at)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "api key already exists"))?;
    row_to_api_key(&row)
}

pub(super) async fn list_api_keys(store: &PostgresStore) -> StorageResult<Vec<ApiKey>> {
    let rows = sqlx::query("SELECT * FROM api_keys ORDER BY created_at DESC")
        .fetch_all(store.pool())
        .await?;
    rows.iter().map(row_to_api_key).collect()
}

pub(super) async fn revoke_api_key(store: &PostgresStore, id: Uuid) -> StorageResult<bool> {
    let res = sqlx::query("UPDATE api_keys SET enabled = FALSE WHERE id = $1 AND enabled = TRUE")
        .bind(id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn authenticate_api_key(
    store: &PostgresStore,
    key_hash: &str,
) -> StorageResult<Option<ApiKey>> {
    let row = sqlx::query(
        r#"
        UPDATE api_keys
        SET last_used_at = NOW()
        WHERE key_hash = $1
          AND enabled = TRUE
          AND (expires_at IS NULL OR expires_at > NOW())
        RETURNING *
        "#,
    )
    .bind(key_hash)
    .fetch_optional(store.pool())
    .await?;
    row.as_ref().map(row_to_api_key).transpose()
}

pub(super) async fn append_audit_log(
    store: &PostgresStore,
    req: NewAuditLog,
) -> StorageResult<AuditLog> {
    let id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO audit_logs (id, namespace_id, actor, role, action, resource_type, resource_id, detail_json)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(&req.actor)
    .bind(req.role.as_str())
    .bind(&req.action)
    .bind(&req.resource_type)
    .bind(&req.resource_id)
    .bind(&req.detail_json)
    .fetch_one(store.pool())
    .await?;
    row_to_audit_log(&row)
}

pub(super) async fn list_audit_logs(
    store: &PostgresStore,
    filter: AuditLogFilter,
) -> StorageResult<Vec<AuditLog>> {
    let limit = filter.limit.unwrap_or(100).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);

    let rows = sqlx::query(
        r#"
        SELECT * FROM audit_logs
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::text IS NULL OR action = $2)
          AND ($3::text IS NULL OR resource_type = $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(&filter.action)
    .bind(&filter.resource_type)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_audit_log).collect()
}
