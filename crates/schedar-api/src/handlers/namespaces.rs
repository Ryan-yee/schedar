//! Namespace listing, creation, and resolution helpers.

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use schedar_core::{Namespace, DEFAULT_NAMESPACE};
use schedar_storage::{CreateNamespace, StorageError};

use crate::auth::{record_audit, RequireAdmin, RequireViewer};
use crate::dto::{CreateNamespaceRequest, ListResponse, NamespaceListResponse};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/namespaces",
    tag = "namespaces",
    responses((status = 200, description = "List namespaces", body = NamespaceListResponse))
)]
pub async fn list_namespaces(
    State(state): State<AppState>,
    _principal: RequireViewer,
) -> ApiResult<Json<ListResponse<Namespace>>> {
    let items = state.storage.list_namespaces().await?;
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

pub(crate) async fn resolve_namespace_for_write(
    state: &AppState,
    raw_name: &str,
) -> ApiResult<Namespace> {
    let name = raw_name.trim();
    let target = if name.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        name
    };
    if let Some(ns) = state.storage.get_namespace_by_name(target).await? {
        return Ok(ns);
    }
    if target == DEFAULT_NAMESPACE {
        return Ok(state.storage.ensure_default_namespace().await?);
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
