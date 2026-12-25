//! Control-plane authentication, RBAC role extractors, and governance audit logging.

use async_trait::async_trait;
use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use schedar_core::{constant_time_eq, hash_token, Role};
use schedar_storage::NewAuditLog;
use uuid::Uuid;

use crate::error::ApiError;
use crate::state::AppState;

/// Control-plane authentication configuration.
#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    pub enabled: bool,
    pub bootstrap_admin_token: Option<String>,
}

impl AuthConfig {
    /// Open access (zero-config local/dev mode).
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            bootstrap_admin_token: None,
        }
    }

    pub fn new(enabled: bool, bootstrap_admin_token: Option<String>) -> Self {
        let token = bootstrap_admin_token.and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        });
        Self {
            enabled: enabled || token.is_some(),
            bootstrap_admin_token: token,
        }
    }
}

/// Authenticated principal attached to authorized requests.
#[derive(Debug, Clone)]
pub struct AuthPrincipal {
    pub actor: String,
    pub role: Role,
    pub auth_enabled: bool,
}

fn extract_bearer_token(parts: &Parts) -> Option<String> {
    if let Some(raw) = parts
        .headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = raw.trim();
        if let Some(token) = trimmed
            .strip_prefix("Bearer ")
            .or_else(|| trimmed.strip_prefix("bearer "))
        {
            let tok = token.trim();
            if !tok.is_empty() {
                return Some(tok.to_string());
            }
        }
    }

    // Allow `?token=` query parameter on SSE log streams for browser `EventSource`.
    if parts.uri.path().ends_with("/logs/stream") {
        if let Some(query) = parts.uri.query() {
            for pair in query.split('&') {
                if let Some(val) = pair.strip_prefix("token=") {
                    let decoded = val.trim();
                    if !decoded.is_empty() {
                        return Some(decoded.to_string());
                    }
                }
            }
        }
    }

    None
}

async fn authenticate(parts: &Parts, state: &AppState) -> Result<AuthPrincipal, ApiError> {
    if !state.auth.enabled {
        return Ok(AuthPrincipal {
            actor: "anonymous".to_string(),
            role: Role::Admin,
            auth_enabled: false,
        });
    }

    let Some(token) = extract_bearer_token(parts) else {
        return Err(ApiError::unauthorized("missing bearer token"));
    };

    if let Some(ref bootstrap) = state.auth.bootstrap_admin_token {
        if constant_time_eq(&token, bootstrap) {
            return Ok(AuthPrincipal {
                actor: "bootstrap-admin".to_string(),
                role: Role::Admin,
                auth_enabled: true,
            });
        }
    }

    let hash = hash_token(&token);
    if let Some(key) = state.storage.authenticate_api_key(&hash).await? {
        return Ok(AuthPrincipal {
            actor: format!("key:{}", key.name),
            role: key.role,
            auth_enabled: true,
        });
    }

    Err(ApiError::unauthorized("invalid or expired bearer token"))
}

async fn authorize(
    parts: &Parts,
    state: &AppState,
    required: Role,
) -> Result<AuthPrincipal, ApiError> {
    let principal = authenticate(parts, state).await?;
    if !principal.role.allows(required) {
        return Err(ApiError::forbidden(format!(
            "role `{}` does not have `{}` permission",
            principal.role, required
        )));
    }
    Ok(principal)
}

/// Requires at least `viewer` permission.
#[derive(Debug, Clone)]
pub struct RequireViewer(pub AuthPrincipal);

/// Requires at least `operator` permission.
#[derive(Debug, Clone)]
pub struct RequireOperator(pub AuthPrincipal);

/// Requires `admin` permission.
#[derive(Debug, Clone)]
pub struct RequireAdmin(pub AuthPrincipal);

#[async_trait]
impl FromRequestParts<AppState> for RequireViewer {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        authorize(parts, state, Role::Viewer).await.map(Self)
    }
}

#[async_trait]
impl FromRequestParts<AppState> for RequireOperator {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        authorize(parts, state, Role::Operator).await.map(Self)
    }
}

#[async_trait]
impl FromRequestParts<AppState> for RequireAdmin {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        authorize(parts, state, Role::Admin).await.map(Self)
    }
}

/// Appends an audit log entry, logging a warning instead of failing the caller on error.
pub async fn record_audit(
    state: &AppState,
    principal: &AuthPrincipal,
    namespace_id: Option<Uuid>,
    action: &str,
    resource_type: &str,
    resource_id: Option<String>,
    detail_json: serde_json::Value,
) {
    let req = NewAuditLog {
        namespace_id,
        actor: principal.actor.clone(),
        role: principal.role,
        action: action.to_string(),
        resource_type: resource_type.to_string(),
        resource_id,
        detail_json,
    };
    if let Err(err) = state.storage.append_audit_log(req).await {
        tracing::warn!(action, resource_type, error = %err, "failed to record audit log");
    }
}
