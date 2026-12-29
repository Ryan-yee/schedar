//! Namespace listing, creation, and RBAC-aware resolution helpers.

use std::collections::HashSet;

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use schedar_core::{Namespace, Role, DEFAULT_NAMESPACE};
use schedar_storage::{CreateNamespace, StorageError};
use uuid::Uuid;

use crate::auth::{record_audit, AuthPrincipal, RequireAdmin, RequireViewer};
use crate::dto::{CreateNamespaceRequest, ListResponse, NamespaceListResponse};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

/// Resolved namespace scope for collection list endpoints.
pub(crate) enum NamespaceListScope {
    /// Global principal with no namespace filter.
    All,
    /// Single explicitly requested (and authorized) namespace ID.
    Single(Uuid),
    /// Scoped principal with no explicit filter -> allowed namespace IDs.
    Allowed(HashSet<Uuid>),
    /// Explicitly requested namespace does not exist (and caller is authorized).
    Empty,
}

#[utoipa::path(
    get,
    path = "/api/v1/namespaces",
    tag = "namespaces",
    responses((status = 200, description = "List namespaces", body = NamespaceListResponse))
)]
pub async fn list_namespaces(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
) -> ApiResult<Json<ListResponse<Namespace>>> {
    let items: Vec<Namespace> = state
        .storage
        .list_namespaces()
        .await?
        .into_iter()
        .filter(|ns| principal.can_access_namespace(&ns.name))
        .collect();
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/namespaces",
    tag = "namespaces",
    request_body = CreateNamespaceRequest,
    responses((status = 201, description = "Namespace created", body = Namespace))
)]
pub async fn create_namespace(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateNamespaceRequest>,
) -> ApiResult<(StatusCode, Json<Namespace>)> {
    principal.require_global_admin()?;
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("namespace name is required"));
    }
    let ns = state
        .storage
        .create_namespace(CreateNamespace {
            name: name.to_string(),
            description: req.description.trim().to_string(),
        })
        .await?;
    record_audit(
        &state,
        &principal,
        Some(ns.id),
        "namespace.create",
        "namespace",
        Some(ns.id.to_string()),
        serde_json::json!({ "name": ns.name }),
    )
    .await;
    Ok((StatusCode::CREATED, Json(ns)))
}

pub(crate) async fn resolve_namespace_for_list(
    state: &AppState,
    principal: &AuthPrincipal,
    raw_name: Option<&str>,
) -> ApiResult<NamespaceListScope> {
    match raw_name.map(str::trim) {
        Some("") | None => match principal.allowed_namespace_ids(&*state.storage).await? {
            None => Ok(NamespaceListScope::All),
            Some(ids) if ids.is_empty() => Ok(NamespaceListScope::Empty),
            Some(ids) => Ok(NamespaceListScope::Allowed(ids)),
        },
        Some(name) => {
            principal.require_namespace_role(name, Role::Viewer)?;
            match state.storage.get_namespace_by_name(name).await? {
                Some(ns) => Ok(NamespaceListScope::Single(ns.id)),
                None if name == DEFAULT_NAMESPACE => Ok(NamespaceListScope::Single(
                    state.storage.ensure_default_namespace().await?.id,
                )),
                None => Ok(NamespaceListScope::Empty),
            }
        }
    }
}

pub(crate) async fn resolve_namespace_for_write(
    state: &AppState,
    principal: &AuthPrincipal,
    raw_name: &str,
) -> ApiResult<Namespace> {
    let name = raw_name.trim();
    let target = if name.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        name
    };
    principal.require_namespace_role(target, Role::Admin)?;
    if let Some(ns) = state.storage.get_namespace_by_name(target).await? {
        return Ok(ns);
    }
    if target == DEFAULT_NAMESPACE {
        return Ok(state.storage.ensure_default_namespace().await?);
    }
    if !principal.is_global() {
        return Err(ApiError::not_found(format!(
            "namespace `{target}` not found"
        )));
    }
    match state
        .storage
        .create_namespace(CreateNamespace {
            name: target.to_string(),
            description: String::new(),
        })
        .await
    {
        Ok(ns) => Ok(ns),
        Err(StorageError::Conflict(_)) => state
            .storage
            .get_namespace_by_name(target)
            .await?
            .ok_or_else(|| ApiError::internal("failed to resolve created namespace")),
        Err(err) => Err(err.into()),
    }
}
