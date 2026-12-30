//! Batch backfill creation, inspection, listing, and cancellation handlers.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use schedar_core::{
    expand_cron_slots, Backfill, Role, ScheduleKind, TargetKind, MAX_BACKFILL_SLOTS,
};
use schedar_storage::{BackfillFilter, CreateBackfill};
use uuid::Uuid;

use super::namespaces::{resolve_namespace_for_list, NamespaceListScope};
use crate::auth::{record_audit, RequireOperator, RequireViewer};
use crate::dto::{BackfillListResponse, BackfillQuery, CreateBackfillRequest, ListResponse};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/backfills",
    tag = "backfills",
    params(BackfillQuery),
    responses((status = 200, description = "List backfills", body = BackfillListResponse))
)]
pub async fn list_backfills(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<BackfillQuery>,
) -> ApiResult<Json<ListResponse<Backfill>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state
                .storage
                .list_backfills(BackfillFilter {
                    namespace_id: Some(ns_id),
                    target_kind: query.target_kind,
                    target_id: query.target_id,
                    limit: query.limit,
                    offset: query.offset,
                })
                .await?
        }
        NamespaceListScope::All => {
            state
                .storage
                .list_backfills(BackfillFilter {
                    namespace_id: None,
                    target_kind: query.target_kind,
                    target_id: query.target_id,
                    limit: query.limit,
                    offset: query.offset,
                })
                .await?
        }
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_backfills(BackfillFilter {
                namespace_id: None,
                target_kind: query.target_kind,
                target_id: query.target_id,
                limit: query.limit,
                offset: query.offset,
            })
            .await?
            .into_iter()
            .filter(|b| ids.contains(&b.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/backfills",
    tag = "backfills",
    request_body = CreateBackfillRequest,
    responses((status = 201, description = "Backfill created", body = Backfill))
)]
pub async fn create_backfill(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Json(req): Json<CreateBackfillRequest>,
) -> ApiResult<(StatusCode, Json<Backfill>)> {
    if !(1..=32).contains(&req.max_active_runs) {
        return Err(ApiError::bad_request("max_active_runs must be in 1..=32"));
    }
    if req.start_time > req.end_time {
        return Err(ApiError::bad_request("start_time must be <= end_time"));
    }

    let (namespace_id, schedule_kind, cron_expr, timezone) = match req.target_kind {
        TargetKind::Job => {
            let job =
                state.storage.get_job(req.target_id).await?.ok_or_else(|| {
                    ApiError::not_found(format!("job `{}` not found", req.target_id))
                })?;
            (
                job.namespace_id,
                job.schedule_kind,
                job.cron_expr,
                job.timezone,
            )
        }
        TargetKind::Workflow => {
            let detail = state
                .storage
                .get_workflow(req.target_id)
                .await?
                .ok_or_else(|| {
                    ApiError::not_found(format!("workflow `{}` not found", req.target_id))
                })?;
            let wf = detail.workflow;
            (wf.namespace_id, wf.schedule_kind, wf.cron_expr, wf.timezone)
        }
    };

    principal
        .require_namespace_id_role(&*state.storage, namespace_id, Role::Operator)
        .await?;

    if schedule_kind != ScheduleKind::Cron {
        return Err(ApiError::bad_request(
            "backfills require a target with schedule_kind `cron`",
        ));
    }
    let expr = cron_expr
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("target is missing cron_expr"))?;

    let slots = expand_cron_slots(
        expr,
        &timezone,
        req.start_time,
        req.end_time,
        MAX_BACKFILL_SLOTS,
    )?;

    let backfill = state
        .storage
        .create_backfill(CreateBackfill {
            namespace_id,
            target_kind: req.target_kind,
            target_id: req.target_id,
            start_time: req.start_time,
            end_time: req.end_time,
            order_dir: req.order_dir,
            max_active_runs: req.max_active_runs,
            reprocess_existing: req.reprocess_existing,
            params_override: req.params_override,
            slots,
            created_by: principal.actor.clone(),
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(backfill.namespace_id),
        "backfill.create",
        "backfill",
        Some(backfill.id.to_string()),
        serde_json::json!({
            "target_kind": backfill.target_kind,
            "target_id": backfill.target_id,
            "total_slots": backfill.total_slots,
        }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(backfill)))
}

#[utoipa::path(
    get,
    path = "/api/v1/backfills/{id}",
    tag = "backfills",
    params(("id" = Uuid, Path, description = "Backfill ID")),
    responses(
        (status = 200, description = "Backfill details", body = Backfill),
        (status = 404, description = "Backfill not found")
    )
)]
pub async fn get_backfill(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Backfill>> {
    let bf = state
        .storage
        .get_backfill(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("backfill `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, bf.namespace_id, Role::Viewer)
        .await?;
    Ok(Json(bf))
}

#[utoipa::path(
    post,
    path = "/api/v1/backfills/{id}/cancel",
    tag = "backfills",
    params(("id" = Uuid, Path, description = "Backfill ID")),
    responses(
        (status = 200, description = "Backfill canceled", body = Backfill),
        (status = 404, description = "Backfill not found")
    )
)]
pub async fn cancel_backfill(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Backfill>> {
    let existing = state
        .storage
        .get_backfill(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("backfill `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Operator)
        .await?;
    let bf = state
        .storage
        .cancel_backfill(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("backfill `{id}` not found")))?;
    record_audit(
        &state,
        &principal,
        Some(bf.namespace_id),
        "backfill.cancel",
        "backfill",
        Some(bf.id.to_string()),
        serde_json::json!({ "status": bf.status }),
    )
    .await;
    Ok(Json(bf))
}
