//! Encrypted secrets, API keys, and audit log storage sub-trait.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{ApiKey, AuditLog, Role, SecretMetadata, SecretRecord};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

#[derive(Debug, Clone)]
pub struct UpsertSecret {
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub key_version: i32,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RotateSecretCiphertext {
    pub secret_id: Uuid,
    pub expected_key_version: i32,
    pub new_key_version: i32,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateApiKey {
    pub name: String,
    pub key_prefix: String,
    pub key_hash: String,
    pub role: Role,
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub created_by: String,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewAuditLog {
    pub namespace_id: Option<Uuid>,
    pub actor: String,
    pub role: Role,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub detail_json: serde_json::Value,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuditLogFilter {
    pub namespace_id: Option<Uuid>,
    pub action: Option<String>,
    pub resource_type: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[async_trait]
pub trait SecretStore: Send + Sync + 'static {
    // --- Secrets ---

    async fn upsert_secret(&self, _req: UpsertSecret) -> StorageResult<SecretMetadata> {
        Err(StorageError::Internal(
            "secrets are not supported by this storage implementation".into(),
        ))
    }

    async fn list_secrets(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<SecretMetadata>> {
        Ok(Vec::new())
    }

    async fn delete_secret(&self, _namespace_id: Uuid, _name: &str) -> StorageResult<bool> {
        Ok(false)
    }

    async fn get_secrets_by_names(
        &self,
        _namespace_id: Uuid,
        _names: &[String],
    ) -> StorageResult<Vec<SecretRecord>> {
        Ok(Vec::new())
    }

    async fn list_secrets_for_rotation(
        &self,
        _target_version: i32,
        _after_id: Option<Uuid>,
        _limit: i64,
    ) -> StorageResult<Vec<SecretRecord>> {
        Ok(Vec::new())
    }

    async fn rotate_secret_ciphertext(&self, _req: RotateSecretCiphertext) -> StorageResult<bool> {
        Ok(false)
    }

    // --- API Keys ---

    async fn create_api_key(&self, _req: CreateApiKey) -> StorageResult<ApiKey> {
        Err(StorageError::Internal(
            "api keys are not supported by this storage implementation".into(),
        ))
    }

    async fn list_api_keys(&self) -> StorageResult<Vec<ApiKey>> {
        Ok(Vec::new())
    }

    async fn revoke_api_key(&self, _id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn authenticate_api_key(&self, _key_hash: &str) -> StorageResult<Option<ApiKey>> {
        Ok(None)
    }

    // --- Audit Logs ---

    async fn append_audit_log(&self, _req: NewAuditLog) -> StorageResult<AuditLog> {
        Err(StorageError::Internal(
            "audit logs are not supported by this storage implementation".into(),
        ))
    }

    async fn list_audit_logs(&self, _filter: AuditLogFilter) -> StorageResult<Vec<AuditLog>> {
        Ok(Vec::new())
    }
}
