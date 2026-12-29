//! Execution listing, detail lookup, and cancellation handlers.

use axum::extract::{Path, Query, State};
use axum::Json;
use schedar_core::{generate_traceparent, Execution, DEFAULT_NAMESPACE};
use schedar_storage::{ExecutionFilter, RerunExecutionRequest};
use uuid::Uuid;

use crate::auth::{record_audit, RequireOperator, RequireViewer};
use crate::dto::{
    CancelExecutionResponse, ExecutionDetailResponse, ExecutionListResponse, ListExecutionsQuery,
    ListResponse, RerunExecutionApiRequest,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/executions",
    tag = "executions",
    params(ListExecutionsQuery),
    responses((status = 200, description = "List executions", body = ExecutionListResponse))
)]
pub async fn list_executions(
    State(state): State<AppState>,
    _principal: RequireViewer,
    Query(query): Query<ListExecutionsQuery>,
) -> ApiResult<Json<ListResponse<Execution>>> {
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

    let limit = query.limit.unwrap_or(50).clamp(1, 1000);
    let items = state
        .storage
        .list_executions(ExecutionFilter {
            namespace_id,
            target_kind: None,
            target_id: query.target_id,
            status: query.status,
            limit: Some(limit),
            offset: query.offset,
        })
        .await?;
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    get,
    path = "/api/v1/executions/{id}",
    tag = "executions",
    params(("id" = Uuid, Path, description = "Execution ID")),
    responses(
        (status = 200, description = "Execution detail with tasks and attempts", body = ExecutionDetailResponse),
        (status = 404, description = "Execution not found")
    )
)]
pub async fn get_execution(
    State(state): State<AppState>,
    _principal: RequireViewer,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<ExecutionDetailResponse>> {
    let detail = state
        .storage
        .get_execution_detail(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("execution `{id}` not found")))?;
    Ok(Json(ExecutionDetailResponse {
        execution: detail.execution,
        tasks: detail.tasks,
        attempts: detail.attempts,
    }))
}

#[utoipa::path(
    post,
    path = "/api/v1/executions/{id}/cancel",
    tag = "executions",
    params(("id" = Uuid, Path, description = "Execution ID")),
    responses(
        (status = 200, description = "Execution cancellation requested", body = CancelExecutionResponse),
        (status = 404, description = "Execution not found")
    )
)]
pub async fn cancel_execution(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<CancelExecutionResponse>> {
    let prev_status = state
        .storage
        .get_execution(id)
        .await?
        .map(|e| e.status);
    let affected = state.storage.request_cancel_execution(id).await?;
    if !affected.is_empty() {
        state.bridge.dispatch_cancel(&affected).await;
    }
    state.bridge.notify_task_ready();
    let execution = state
        .storage
        .get_execution(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("execution `{id}` not found")))?;
    if prev_status.is_some_and(|s| !s.is_terminal()) && execution.status.is_terminal() {
        metrics::counter!(
            "schedar_executions_total",
            "status" => execution.status.as_str()
        )
        .increment(1);
    }
    record_audit(
        &state,
        &principal,
        Some(execution.namespace_id),
        "execution.cancel",
        "execution",
        Some(execution.id.to_string()),
        serde_json::json!({ "status": execution.status }),
    )
    .await;
    Ok(Json(CancelExecutionResponse { execution }))
}

#[utoipa::path(
    post,
    path = "/api/v1/executions/{id}/rerun",
    tag = "executions",
    params(("id" = Uuid, Path, description = "Original execution ID")),
    request_body = RerunExecutionApiRequest,
    responses(
        (status = 201, description = "Rerun execution created", body = Execution),
        (status = 404, description = "Execution not found"),
        (status = 409, description = "Execution is not terminal")
    )
)]
pub async fn rerun_execution(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
    axum::Json(req): axum::Json<RerunExecutionApiRequest>,
) -> ApiResult<(axum::http::StatusCode, Json<Execution>)> {
    let traceparent = req
        .traceparent
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(generate_traceparent);
    let (execution, _tasks) = state
        .storage
        .rerun_execution(RerunExecutionRequest {
            execution_id: id,
            mode: req.mode,
            nodes: req.nodes,
            params_override: req.params_override,
            traceparent: Some(traceparent),
        })
        .await?;
    if execution.status.is_terminal() {
        metrics::counter!(
            "schedar_executions_total",
            "status" => execution.status.as_str()
        )
        .increment(1);
    }
    state.bridge.notify_task_ready();
    record_audit(
        &state,
        &principal,
        Some(execution.namespace_id),
        "execution.rerun",
        "execution",
        Some(execution.id.to_string()),
        serde_json::json!({ "parent_execution_id": id, "mode": req.mode }),
    )
    .await;
    Ok((axum::http::StatusCode::CREATED, Json(execution)))
}
