//! SQLite envelope-encrypted secrets, API keys, and audit logs.

use chrono::Utc;
use schedar_core::{ApiKey, AuditLog, SecretMetadata, SecretRecord};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;
use uuid::Uuid;

use super::{map_sqlite_conflict, SqliteStore};
use crate::common::{
    ms_to_dt, opt_ms_to_dt, parse_enum, parse_json, parse_opt_uuid, parse_string_vec, parse_uuid,
};
use crate::error::StorageResult;
use crate::traits::{
    AuditLogFilter, CreateApiKey, NewAuditLog, RotateSecretCiphertext, UpsertSecret,
};

fn row_to_secret_meta(row: &SqliteRow) -> StorageResult<SecretMetadata> {
    Ok(SecretMetadata {
        id: parse_uuid("secrets.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("secrets.namespace_id", row.try_get("namespace_id")?)?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        key_version: row.try_get::<i64, _>("key_version")? as i32,
        created_at: ms_to_dt("secrets.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("secrets.updated_at", row.try_get("updated_at")?)?,
    })
}

fn row_to_secret_record(row: &SqliteRow) -> StorageResult<SecretRecord> {
    Ok(SecretRecord {
        metadata: row_to_secret_meta(row)?,
        encrypted_dek: row.try_get("encrypted_dek")?,
        dek_nonce: row.try_get("dek_nonce")?,
        ciphertext: row.try_get("ciphertext")?,
        data_nonce: row.try_get("data_nonce")?,
    })
}

fn row_to_api_key(row: &SqliteRow) -> StorageResult<ApiKey> {
    let raw_ns: String = row.try_get("namespaces")?;
    Ok(ApiKey {
        id: parse_uuid("api_keys.id", row.try_get("id")?)?,
        name: row.try_get("name")?,
        key_prefix: row.try_get("key_prefix")?,
        role: parse_enum("api_keys.role", row.try_get("role")?)?,
        namespaces: parse_string_vec("api_keys.namespaces", &raw_ns)?,
        enabled: row.try_get::<i64, _>("enabled")? != 0,
        created_by: row.try_get("created_by")?,
        last_used_at: opt_ms_to_dt("api_keys.last_used_at", row.try_get("last_used_at")?)?,
        expires_at: opt_ms_to_dt("api_keys.expires_at", row.try_get("expires_at")?)?,
        created_at: ms_to_dt("api_keys.created_at", row.try_get("created_at")?)?,
    })
}

fn row_to_audit_log(row: &SqliteRow) -> StorageResult<AuditLog> {
    Ok(AuditLog {
        id: parse_uuid("audit_logs.id", row.try_get("id")?)?,
        namespace_id: parse_opt_uuid("audit_logs.namespace_id", row.try_get("namespace_id")?)?,
        actor: row.try_get("actor")?,
        role: parse_enum("audit_logs.role", row.try_get("role")?)?,
        action: row.try_get("action")?,
        resource_type: row.try_get("resource_type")?,
        resource_id: row.try_get("resource_id")?,
        detail_json: parse_json("audit_logs.detail_json", row.try_get("detail_json")?)?,
        created_at: ms_to_dt("audit_logs.created_at", row.try_get("created_at")?)?,
    })
}

pub(super) async fn upsert_secret(
    store: &SqliteStore,
    req: UpsertSecret,
) -> StorageResult<SecretMetadata> {
    let now_ms = Utc::now().timestamp_millis();
    let id = Uuid::now_v7();
    let ns_str = req.namespace_id.to_string();

    sqlx::query(
        r#"
        INSERT INTO secrets (
            id, namespace_id, name, description, key_version,
            encrypted_dek, dek_nonce, ciphertext, data_nonce,
            created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (namespace_id, name) DO UPDATE SET
            description = excluded.description,
            key_version = excluded.key_version,
            encrypted_dek = excluded.encrypted_dek,
            dek_nonce = excluded.dek_nonce,
            ciphertext = excluded.ciphertext,
            data_nonce = excluded.data_nonce,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(id.to_string())
    .bind(&ns_str)
    .bind(&req.name)
    .bind(&req.description)
    .bind(req.key_version)
    .bind(&req.encrypted_dek)
    .bind(&req.dek_nonce)
    .bind(&req.ciphertext)
    .bind(&req.data_nonce)
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await?;

    let row = sqlx::query(
        "SELECT id, namespace_id, name, description, key_version, created_at, updated_at FROM secrets WHERE namespace_id = ? AND name = ?",
    )
    .bind(&ns_str)
    .bind(&req.name)
    .fetch_one(store.write_pool())
    .await?;
    row_to_secret_meta(&row)
}

pub(super) async fn list_secrets(
    store: &SqliteStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<SecretMetadata>> {
    let ns = namespace_id.map(|id| id.to_string());
    let rows = sqlx::query(
        r#"
        SELECT id, namespace_id, name, description, key_version, created_at, updated_at
        FROM secrets
        WHERE (? IS NULL OR namespace_id = ?)
        ORDER BY name ASC
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_secret_meta).collect()
}

pub(super) async fn delete_secret(
    store: &SqliteStore,
    namespace_id: Uuid,
    name: &str,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM secrets WHERE namespace_id = ? AND name = ?")
        .bind(namespace_id.to_string())
        .bind(name)
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn get_secrets_by_names(
    store: &SqliteStore,
    namespace_id: Uuid,
    names: &[String],
) -> StorageResult<Vec<SecretRecord>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders = std::iter::repeat_n("?", names.len())
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT * FROM secrets WHERE namespace_id = ? AND name IN ({placeholders}) ORDER BY name ASC"
    );
    let mut query = sqlx::query(&sql).bind(namespace_id.to_string());
    for name in names {
        query = query.bind(name);
    }
    let rows = query.fetch_all(store.read_pool()).await?;
    rows.iter().map(row_to_secret_record).collect()
}

pub(super) async fn list_secrets_for_rotation(
    store: &SqliteStore,
    target_version: i32,
    after_id: Option<Uuid>,
    limit: i64,
) -> StorageResult<Vec<SecretRecord>> {
    let limit = limit.clamp(1, 500);
    let after = after_id.map(|id| id.to_string());
    let rows = sqlx::query(
        r#"
        SELECT * FROM secrets
        WHERE key_version <> ?
          AND (? IS NULL OR id > ?)
        ORDER BY id ASC
        LIMIT ?
        "#,
    )
    .bind(target_version)
    .bind(&after)
    .bind(&after)
    .bind(limit)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_secret_record).collect()
}

pub(super) async fn rotate_secret_ciphertext(
    store: &SqliteStore,
    req: RotateSecretCiphertext,
) -> StorageResult<bool> {
    let now_ms = Utc::now().timestamp_millis();
    let res = sqlx::query(
        r#"
        UPDATE secrets
        SET key_version = ?,
            encrypted_dek = ?,
            dek_nonce = ?,
            ciphertext = ?,
            data_nonce = ?,
            updated_at = ?
        WHERE id = ? AND key_version = ?
        "#,
    )
    .bind(req.new_key_version)
    .bind(&req.encrypted_dek)
    .bind(&req.dek_nonce)
    .bind(&req.ciphertext)
    .bind(&req.data_nonce)
    .bind(now_ms)
    .bind(req.secret_id.to_string())
    .bind(req.expected_key_version)
    .execute(store.write_pool())
    .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn create_api_key(
    store: &SqliteStore,
    req: CreateApiKey,
) -> StorageResult<ApiKey> {
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    let normalized_ns = schedar_core::normalize_namespace_scopes(&req.namespaces);
    let ns_json = serde_json::to_string(&normalized_ns)?;
    sqlx::query(
        r#"
        INSERT INTO api_keys (id, name, key_prefix, key_hash, role, namespaces, enabled, created_by, expires_at, created_at)
        VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(&req.name)
    .bind(&req.key_prefix)
    .bind(&req.key_hash)
    .bind(req.role.as_str())
    .bind(&ns_json)
    .bind(&req.created_by)
    .bind(req.expires_at.map(|d| d.timestamp_millis()))
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "api key already exists"))?;

    let row = sqlx::query("SELECT * FROM api_keys WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_api_key(&row)
}

pub(super) async fn list_api_keys(store: &SqliteStore) -> StorageResult<Vec<ApiKey>> {
    let rows = sqlx::query("SELECT * FROM api_keys ORDER BY created_at DESC")
        .fetch_all(store.read_pool())
        .await?;
    rows.iter().map(row_to_api_key).collect()
}

pub(super) async fn revoke_api_key(store: &SqliteStore, id: Uuid) -> StorageResult<bool> {
    let res = sqlx::query("UPDATE api_keys SET enabled = 0 WHERE id = ? AND enabled = 1")
        .bind(id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn authenticate_api_key(
    store: &SqliteStore,
    key_hash: &str,
) -> StorageResult<Option<ApiKey>> {
    let now_ms = Utc::now().timestamp_millis();
    let Some(row) = sqlx::query(
        r#"
        SELECT * FROM api_keys
        WHERE key_hash = ?
          AND enabled = 1
          AND (expires_at IS NULL OR expires_at > ?)
        "#,
    )
    .bind(key_hash)
    .bind(now_ms)
    .fetch_optional(store.read_pool())
    .await?
    else {
        return Ok(None);
    };

    let mut key = row_to_api_key(&row)?;
    let _ = sqlx::query("UPDATE api_keys SET last_used_at = ? WHERE id = ?")
        .bind(now_ms)
        .bind(key.id.to_string())
        .execute(store.write_pool())
        .await;
    key.last_used_at = chrono::DateTime::from_timestamp_millis(now_ms);
    Ok(Some(key))
}

pub(super) async fn append_audit_log(
    store: &SqliteStore,
    req: NewAuditLog,
) -> StorageResult<AuditLog> {
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    let detail_str = serde_json::to_string(&req.detail_json)?;

    sqlx::query(
        r#"
        INSERT INTO audit_logs (id, namespace_id, actor, role, action, resource_type, resource_id, detail_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.map(|u| u.to_string()))
    .bind(&req.actor)
    .bind(req.role.as_str())
    .bind(&req.action)
    .bind(&req.resource_type)
    .bind(&req.resource_id)
    .bind(&detail_str)
    .bind(now_ms)
    .execute(store.write_pool())
    .await?;

    let row = sqlx::query("SELECT * FROM audit_logs WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_audit_log(&row)
}

pub(super) async fn list_audit_logs(
    store: &SqliteStore,
    filter: AuditLogFilter,
) -> StorageResult<Vec<AuditLog>> {
    let limit = filter.limit.unwrap_or(100).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|u| u.to_string());

    let rows = sqlx::query(
        r#"
        SELECT * FROM audit_logs
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR action = ?)
          AND (? IS NULL OR resource_type = ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(&filter.action)
    .bind(&filter.action)
    .bind(&filter.resource_type)
    .bind(&filter.resource_type)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_audit_log).collect()
}
