//! Control-plane authentication, namespace-scoped RBAC extractors, and governance audit logging.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use schedar_core::{constant_time_eq, hash_token, normalize_namespace_scopes, Role};
use schedar_storage::{NamespaceStore, NewAuditLog};
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};
use crate::oidc::OidcClient;
use crate::state::AppState;

/// Control-plane authentication configuration.
#[derive(Clone, Default)]
pub struct AuthConfig {
    pub enabled: bool,
    pub bootstrap_admin_token: Option<String>,
    pub oidc: Option<Arc<OidcClient>>,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("enabled", &self.enabled)
            .field("has_bootstrap_token", &self.bootstrap_admin_token.is_some())
            .field("oidc_enabled", &self.oidc.is_some())
            .finish()
    }
}

impl AuthConfig {
    /// Open access (zero-config local/dev mode).
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            bootstrap_admin_token: None,
            oidc: None,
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
            oidc: None,
        }
    }

    /// Attaches an OIDC client and enables authentication on control-plane routes.
    pub fn with_oidc(mut self, oidc: Option<Arc<OidcClient>>) -> Self {
        if oidc.is_some() {
            self.enabled = true;
        }
        self.oidc = oidc;
        self
    }
}

/// Authenticated principal attached to authorized requests.
#[derive(Debug, Clone)]
pub struct AuthPrincipal {
    pub actor: String,
    pub role: Role,
    /// Empty means global access across all namespaces; non-empty restricts access to listed names.
    pub namespaces: Vec<String>,
    pub auth_enabled: bool,
}

impl AuthPrincipal {
    pub fn is_global(&self) -> bool {
        self.namespaces.is_empty()
    }

    pub fn is_global_admin(&self) -> bool {
        self.is_global() && self.role.allows(Role::Admin)
    }

    pub fn can_access_namespace(&self, namespace_name: &str) -> bool {
        self.is_global() || self.namespaces.iter().any(|n| n == namespace_name)
    }

    pub fn require_global(&self, action_desc: &str) -> Result<(), ApiError> {
        if self.is_global() {
            Ok(())
        } else {
            Err(ApiError::forbidden(format!(
                "namespace-scoped principal `{}` cannot {action_desc}",
                self.actor
            )))
        }
    }

    pub fn require_global_admin(&self) -> Result<(), ApiError> {
        if !self.role.allows(Role::Admin) {
            return Err(ApiError::forbidden(format!(
                "role `{}` does not have `admin` permission",
                self.role
            )));
        }
        self.require_global("perform global admin actions")
    }

    pub fn require_namespace_role(
        &self,
        namespace_name: &str,
        required: Role,
    ) -> Result<(), ApiError> {
        if !self.role.allows(required) {
            return Err(ApiError::forbidden(format!(
                "role `{}` does not have `{}` permission",
                self.role, required
            )));
        }
        if !self.can_access_namespace(namespace_name) {
            return Err(ApiError::forbidden(format!(
                "principal `{}` does not have access to namespace `{namespace_name}`",
                self.actor
            )));
        }
        Ok(())
    }

    pub async fn require_namespace_id_role(
        &self,
        storage: &dyn NamespaceStore,
        namespace_id: Uuid,
        required: Role,
    ) -> ApiResult<()> {
        if !self.role.allows(required) {
            return Err(ApiError::forbidden(format!(
                "role `{}` does not have `{}` permission",
                self.role, required
            )));
        }
        if self.is_global() {
            return Ok(());
        }
        let namespaces = storage.list_namespaces().await?;
        let Some(ns) = namespaces.into_iter().find(|n| n.id == namespace_id) else {
            return Err(ApiError::forbidden(format!(
                "principal `{}` does not have access to namespace `{namespace_id}`",
                self.actor
            )));
        };
        if !self.can_access_namespace(&ns.name) {
            return Err(ApiError::forbidden(format!(
                "principal `{}` does not have access to namespace `{}`",
                self.actor, ns.name
            )));
        }
        Ok(())
    }

    /// Returns `None` for global principals, or `Some(allowed_ids)` for scoped principals.
    pub async fn allowed_namespace_ids(
        &self,
        storage: &dyn NamespaceStore,
    ) -> ApiResult<Option<HashSet<Uuid>>> {
        if self.is_global() {
            return Ok(None);
        }
        let all = storage.list_namespaces().await?;
        let allowed = all
            .into_iter()
            .filter(|ns| self.can_access_namespace(&ns.name))
            .map(|ns| ns.id)
            .collect();
        Ok(Some(allowed))
    }

    /// Returns `true` if this principal may manage an API key scoped to `target_namespaces`.
    /// Global admins can manage any key; scoped admins can only manage keys strictly bound
    /// to a non-empty subset of their own namespaces.
    pub fn can_manage_scoped_namespaces(&self, target_namespaces: &[String]) -> bool {
        if self.is_global() {
            return true;
        }
        let normalized = normalize_namespace_scopes(target_namespaces);
        !normalized.is_empty() && normalized.iter().all(|n| self.can_access_namespace(n))
    }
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
            namespaces: Vec::new(),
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
                namespaces: Vec::new(),
                auth_enabled: true,
            });
        }
    }

    let hash = hash_token(&token);
    if let Some(key) = state.storage.authenticate_api_key(&hash).await? {
        return Ok(AuthPrincipal {
            actor: format!("key:{}", key.name),
            role: key.role,
            namespaces: normalize_namespace_scopes(&key.namespaces),
            auth_enabled: true,
        });
    }

    if let Some(ref oidc) = state.auth.oidc {
        if token.split('.').count() == 3 {
            if let Some(session) = oidc.verify_session_token(&token)? {
                return Ok(AuthPrincipal {
                    actor: session.sub,
                    role: session.role,
                    namespaces: normalize_namespace_scopes(&session.namespaces),
                    auth_enabled: true,
                });
            }
            let claims = oidc.verify_external_jwt(&token, None).await?;
            let mapped = oidc.map_claims_to_identity(&claims)?;
            return Ok(AuthPrincipal {
                actor: format!("oidc:{}", mapped.username),
                role: mapped.role,
                namespaces: mapped.namespaces,
                auth_enabled: true,
            });
        }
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
