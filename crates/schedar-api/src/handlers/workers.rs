//! Worker listing handler.

use axum::extract::State;
use axum::Json;
use schedar_core::Worker;

use crate::auth::RequireViewer;
use crate::dto::{ListResponse, WorkerListResponse};
use crate::error::ApiResult;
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
