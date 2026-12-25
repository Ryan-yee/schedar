//! Security, secrets, API key, and audit log handlers.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use schedar_core::{
    encrypt_secret, generate_api_key, secret_aad, ApiKey, AuditLog, SecretMetadata,
    DEFAULT_NAMESPACE,
};
use schedar_storage::{AuditLogFilter, CreateApiKey, UpsertSecret};
use uuid::Uuid;

use super::namespaces::resolve_namespace_for_write;
use crate::auth::{record_audit, RequireAdmin, RequireViewer};
use crate::dto::{
    ApiKeyListResponse, AuditLogListResponse, AuditLogQuery, AuthMeResponse, CreateApiKeyRequest,
    CreateApiKeyResponse, ListResponse, NamespaceQuery, SecretListResponse, UpsertSecretRequest,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

fn is_valid_secret_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
}

#[utoipa::path(
    get,
    path = "/api/v1/auth/me",
    tag = "security",
    responses((status = 200, description = "Current caller identity", body = AuthMeResponse))
)]
pub async fn auth_me(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
) -> Json<AuthMeResponse> {
    Json(AuthMeResponse {
        actor: principal.actor,
        role: principal.role,
        auth_enabled: principal.auth_enabled,
        secrets_enabled: state.secret_master_key.is_some(),
    })
}

#[utoipa::path(
    get,
    path = "/api/v1/secrets",
    tag = "security",
    params(NamespaceQuery),
    responses((status = 200, description = "List secret metadata", body = SecretListResponse))
)]
pub async fn list_secrets(
    State(state): State<AppState>,
    _principal: RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<SecretMetadata>>> {
    let namespace_id = match query.namespace.as_deref().map(str::trim) {
        Some("") | None => None,
        Some(name) => match state.storage.get_namespace_by_name(name).await? {
            Some(ns) => Some(ns.id),
            None if name == DEFAULT_NAMESPACE => {
                Some(state.storage.ensure_default_namespace().await?.id)
            }
            None => return Ok(Json(ListResponse::new(Vec::new()))),
        },
    };
    let items = state.storage.list_secrets(namespace_id).await?;
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/secrets",
    tag = "security",
    request_body = UpsertSecretRequest,
    responses((status = 201, description = "Secret created or updated", body = SecretMetadata))
)]
pub async fn upsert_secret(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<UpsertSecretRequest>,
) -> ApiResult<(StatusCode, Json<SecretMetadata>)> {
    let name = req.name.trim();
    if !is_valid_secret_name(name) {
        return Err(ApiError::bad_request(
            "secret name must match [A-Za-z0-9_.-]{1,128}",
        ));
    }
    let Some(master_key) = state.secret_master_key.as_deref() else {
        return Err(ApiError::bad_request(
            "SCHEDAR_SECRET_MASTER_KEY is not configured on the control plane",
        ));
    };

    let ns = resolve_namespace_for_write(&state, &req.namespace).await?;
    let aad = secret_aad(ns.id, name);
    let enc = encrypt_secret(master_key, 1, &aad, req.value.as_bytes())?;

    let meta = state
        .storage
        .upsert_secret(UpsertSecret {
            namespace_id: ns.id,
            name: name.to_string(),
            description: req.description.trim().to_string(),
            key_version: enc.key_version,
            encrypted_dek: enc.encrypted_dek,
            dek_nonce: enc.dek_nonce,
            ciphertext: enc.ciphertext,
            data_nonce: enc.data_nonce,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(ns.id),
        "secret.upsert",
        "secret",
        Some(meta.id.to_string()),
        serde_json::json!({ "name": meta.name, "key_version": meta.key_version }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(meta)))
}

#[utoipa::path(
    delete,
    path = "/api/v1/secrets/{name}",
    tag = "security",
    params(
        ("name" = String, Path, description = "Secret name"),
        NamespaceQuery
    ),
    responses((status = 204, description = "Secret deleted"))
)]
pub async fn delete_secret(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(name): Path<String>,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<StatusCode> {
    let ns_name = query
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_NAMESPACE);
    let ns = state
        .storage
        .get_namespace_by_name(ns_name)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("namespace `{ns_name}` not found")))?;

    let deleted = state.storage.delete_secret(ns.id, name.trim()).await?;
    if !deleted {
        return Err(ApiError::not_found(format!(
            "secret `{}` not found in namespace `{ns_name}`",
            name.trim()
        )));
    }

    record_audit(
        &state,
        &principal,
        Some(ns.id),
        "secret.delete",
        "secret",
        Some(name.trim().to_string()),
        serde_json::json!({ "name": name.trim() }),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/api/v1/api-keys",
    tag = "security",
    responses((status = 200, description = "List API keys", body = ApiKeyListResponse))
)]
pub async fn list_api_keys(
    State(state): State<AppState>,
    _principal: RequireAdmin,
) -> ApiResult<Json<ListResponse<ApiKey>>> {
    let items = state.storage.list_api_keys().await?;
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/api-keys",
    tag = "security",
    request_body = CreateApiKeyRequest,
    responses((status = 201, description = "API key created", body = CreateApiKeyResponse))
)]
pub async fn create_api_key(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateApiKeyRequest>,
) -> ApiResult<(StatusCode, Json<CreateApiKeyResponse>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("api key name is required"));
    }

    let (token, key_prefix, key_hash) = generate_api_key()?;
    let api_key = state
        .storage
        .create_api_key(CreateApiKey {
            name: name.to_string(),
            key_prefix,
            key_hash,
            role: req.role,
            created_by: principal.actor.clone(),
            expires_at: req.expires_at,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        None,
        "api_key.create",
        "api_key",
        Some(api_key.id.to_string()),
        serde_json::json!({ "name": api_key.name, "role": api_key.role, "prefix": api_key.key_prefix }),
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(CreateApiKeyResponse { api_key, token }),
    ))
}

#[utoipa::path(
    delete,
    path = "/api/v1/api-keys/{id}",
    tag = "security",
    params(("id" = Uuid, Path, description = "API Key ID")),
    responses((status = 204, description = "API key revoked"))
)]
pub async fn revoke_api_key(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let revoked = state.storage.revoke_api_key(id).await?;
    if !revoked {
        return Err(ApiError::not_found(format!(
            "active api key `{id}` not found"
        )));
    }

    record_audit(
        &state,
        &principal,
        None,
        "api_key.revoke",
        "api_key",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/api/v1/audit-logs",
    tag = "security",
    params(AuditLogQuery),
    responses((status = 200, description = "List audit logs", body = AuditLogListResponse))
)]
pub async fn list_audit_logs(
    State(state): State<AppState>,
    _principal: RequireAdmin,
    Query(query): Query<AuditLogQuery>,
) -> ApiResult<Json<ListResponse<AuditLog>>> {
    let namespace_id = match query.namespace.as_deref().map(str::trim) {
        Some("") | None => None,
        Some(name) => match state.storage.get_namespace_by_name(name).await? {
            Some(ns) => Some(ns.id),
            None => return Ok(Json(ListResponse::new(Vec::new()))),
        },
    };
    let items = state
        .storage
        .list_audit_logs(AuditLogFilter {
            namespace_id,
            action: query
                .action
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            resource_type: query
                .resource_type
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            limit: query.limit,
            offset: query.offset,
        })
        .await?;
    Ok(Json(ListResponse::new(items)))
}
