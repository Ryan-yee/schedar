//! Worker listing and online drain/resume handlers.

use axum::extract::{Path, State};
use axum::Json;
use schedar_core::{Worker, WorkerStatus};
use uuid::Uuid;

use crate::auth::{record_audit, RequireOperator, RequireViewer};
use crate::dto::{ListResponse, WorkerListResponse};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/workers",
    tag = "workers",
    responses((status = 200, description = "List registered workers", body = WorkerListResponse))
)]
pub async fn list_workers(
    State(state): State<AppState>,
    _principal: RequireViewer,
) -> ApiResult<Json<ListResponse<Worker>>> {
    let items = state.storage.list_workers().await?;
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/workers/{id}/drain",
    tag = "workers",
    params(("id" = Uuid, Path, description = "Worker ID")),
    responses(
        (status = 200, description = "Worker marked draining", body = Worker),
        (status = 404, description = "Worker not found")
    )
)]
pub async fn drain_worker(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Worker>> {
    principal.require_global("drain cluster workers")?;
    let worker = state
        .storage
        .set_worker_status(id, WorkerStatus::Draining)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("worker `{id}` not found")))?;
    state.bridge.set_worker_draining(id, true).await;
    record_audit(
        &state,
        &principal,
        None,
        "worker.drain",
        "worker",
        Some(id.to_string()),
        serde_json::json!({ "worker_key": worker.worker_key }),
    )
    .await;
    Ok(Json(worker))
}

#[utoipa::path(
    post,
    path = "/api/v1/workers/{id}/resume",
    tag = "workers",
    params(("id" = Uuid, Path, description = "Worker ID")),
    responses(
        (status = 200, description = "Worker marked online", body = Worker),
        (status = 404, description = "Worker not found"),
        (status = 409, description = "Cannot resume an offline worker")
    )
)]
pub async fn resume_worker(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Worker>> {
    principal.require_global("resume cluster workers")?;
    let existing = state
        .storage
        .list_workers()
        .await?
        .into_iter()
        .find(|w| w.id == id)
        .ok_or_else(|| ApiError::not_found(format!("worker `{id}` not found")))?;
    if existing.status == WorkerStatus::Offline {
        return Err(ApiError::conflict(format!(
            "cannot resume offline worker `{id}`"
        )));
    }
    let worker = state
        .storage
        .set_worker_status(id, WorkerStatus::Online)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("worker `{id}` not found")))?;
    state.bridge.set_worker_draining(id, false).await;
    record_audit(
        &state,
        &principal,
        None,
        "worker.resume",
        "worker",
        Some(id.to_string()),
        serde_json::json!({ "worker_key": worker.worker_key }),
    )
    .await;
    Ok(Json(worker))
}
