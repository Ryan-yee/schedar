//! Workflow DAG CRUD, version history, enable/disable, and manual trigger handlers.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use chrono::Utc;
use schedar_core::{
    compute_initial_next_fire_at, generate_traceparent, validate_dag, Execution, ScheduleKind,
    Workflow, WorkflowVersion,
};
use schedar_storage::{CreateWorkflow, TriggerWorkflowRequest, UpdateWorkflow, WorkflowFilter};
use uuid::Uuid;

use super::namespaces::{
    resolve_namespace_for_list, resolve_namespace_for_write, NamespaceListScope,
};
use crate::auth::{record_audit, RequireAdmin, RequireOperator, RequireViewer};
use crate::dto::{
    CreateWorkflowRequest, ListResponse, NamespaceQuery, TriggerWorkflowApiRequest,
    UpdateWorkflowRequest, WorkflowDetailResponse, WorkflowListResponse,
    WorkflowVersionListResponse,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/workflows",
    tag = "workflows",
    params(NamespaceQuery),
    responses((status = 200, description = "List workflows", body = WorkflowListResponse))
)]
pub async fn list_workflows(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<Workflow>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state
                .storage
                .list_workflows(WorkflowFilter {
                    namespace_id: Some(ns_id),
                    ..Default::default()
                })
                .await?
        }
        NamespaceListScope::All => {
            state
                .storage
                .list_workflows(WorkflowFilter::default())
                .await?
        }
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_workflows(WorkflowFilter::default())
            .await?
            .into_iter()
            .filter(|w| ids.contains(&w.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/workflows",
    tag = "workflows",
    request_body = CreateWorkflowRequest,
    responses((status = 201, description = "Workflow created", body = WorkflowDetailResponse))
)]
pub async fn create_workflow(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateWorkflowRequest>,
) -> ApiResult<(StatusCode, Json<WorkflowDetailResponse>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("workflow name is required"));
    }
    if req.misfire_grace_ms < 0 {
        return Err(ApiError::bad_request("misfire_grace_ms must be >= 0"));
    }
    if req.max_misfire_catchup < 1 {
        return Err(ApiError::bad_request("max_misfire_catchup must be >= 1"));
    }
    validate_dag(&req.dag)?;

    let ns = resolve_namespace_for_write(&state, &principal, &req.namespace).await?;
    let cron_expr = normalize_optional_str(req.cron_expr.as_deref());
    let timezone = normalize_timezone(&req.timezone);

    let computed_next = compute_initial_next_fire_at(
        req.schedule_kind,
        cron_expr.as_deref(),
        &timezone,
        req.run_at,
        Utc::now(),
    )?;
    let next_fire_at = if req.enabled { computed_next } else { None };

    let detail = state
        .storage
        .create_workflow(CreateWorkflow {
            namespace_id: ns.id,
            name: name.to_string(),
            description: req.description,
            enabled: req.enabled,
            schedule_kind: req.schedule_kind,
            cron_expr,
            timezone,
            run_at: req.run_at,
            next_fire_at,
            misfire_policy: req.misfire_policy,
            misfire_grace_ms: req.misfire_grace_ms,
            max_misfire_catchup: req.max_misfire_catchup,
            concurrency_policy: req.concurrency_policy,
            dag: req.dag,
            created_by: principal.actor.clone(),
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(detail.workflow.namespace_id),
        "workflow.create",
        "workflow",
        Some(detail.workflow.id.to_string()),
        serde_json::json!({ "name": detail.workflow.name, "version": detail.active_version.version }),
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(WorkflowDetailResponse {
            workflow: detail.workflow,
            active_version: detail.active_version,
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/workflows/{id}",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    responses(
        (status = 200, description = "Workflow details", body = WorkflowDetailResponse),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn get_workflow(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<WorkflowDetailResponse>> {
    let detail = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            detail.workflow.namespace_id,
            schedar_core::Role::Viewer,
        )
        .await?;
    Ok(Json(WorkflowDetailResponse {
        workflow: detail.workflow,
        active_version: detail.active_version,
    }))
}

#[utoipa::path(
    put,
    path = "/api/v1/workflows/{id}",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    request_body = UpdateWorkflowRequest,
    responses(
        (status = 200, description = "Workflow updated", body = WorkflowDetailResponse),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn update_workflow(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateWorkflowRequest>,
) -> ApiResult<Json<WorkflowDetailResponse>> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;

    if let Some(grace) = req.misfire_grace_ms {
        if grace < 0 {
            return Err(ApiError::bad_request("misfire_grace_ms must be >= 0"));
        }
    }
    if let Some(catchup) = req.max_misfire_catchup {
        if catchup < 1 {
            return Err(ApiError::bad_request("max_misfire_catchup must be >= 1"));
        }
    }
    if let Some(ref dag) = req.dag {
        validate_dag(dag)?;
    }

    let next_fire_at_update = compute_updated_next_fire_at(&existing.workflow, &req)?;
    let cron_expr_update = req
        .cron_expr
        .map(|opt| normalize_optional_str(opt.as_deref()));

    let updated = state
        .storage
        .update_workflow(
            id,
            UpdateWorkflow {
                description: req.description,
                enabled: req.enabled,
                schedule_kind: req.schedule_kind,
                cron_expr: cron_expr_update,
                timezone: req.timezone.map(|s| normalize_timezone(&s)),
                run_at: req.run_at,
                next_fire_at: next_fire_at_update,
                misfire_policy: req.misfire_policy,
                misfire_grace_ms: req.misfire_grace_ms,
                max_misfire_catchup: req.max_misfire_catchup,
                concurrency_policy: req.concurrency_policy,
                dag: req.dag,
                updated_by: Some(principal.actor.clone()),
            },
        )
        .await?;

    record_audit(
        &state,
        &principal,
        Some(updated.workflow.namespace_id),
        "workflow.update",
        "workflow",
        Some(updated.workflow.id.to_string()),
        serde_json::json!({ "name": updated.workflow.name, "version": updated.active_version.version }),
    )
    .await;

    Ok(Json(WorkflowDetailResponse {
        workflow: updated.workflow,
        active_version: updated.active_version,
    }))
}

#[utoipa::path(
    delete,
    path = "/api/v1/workflows/{id}",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    responses(
        (status = 204, description = "Workflow deleted"),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn delete_workflow(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;
    let deleted = state.storage.delete_workflow(id).await?;
    if !deleted {
        return Err(ApiError::not_found(format!("workflow `{id}` not found")));
    }
    record_audit(
        &state,
        &principal,
        Some(existing.workflow.namespace_id),
        "workflow.delete",
        "workflow",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/api/v1/workflows/{id}/versions",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    responses(
        (status = 200, description = "List workflow versions", body = WorkflowVersionListResponse),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn list_workflow_versions(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<ListResponse<WorkflowVersion>>> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Viewer,
        )
        .await?;
    let items = state.storage.list_workflow_versions(id).await?;
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/workflows/{id}/enable",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    responses(
        (status = 200, description = "Workflow enabled", body = Workflow),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn enable_workflow(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Workflow>> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;

    let next_fire_at = match existing.workflow.schedule_kind {
        ScheduleKind::None => None,
        _ => compute_initial_next_fire_at(
            existing.workflow.schedule_kind,
            existing.workflow.cron_expr.as_deref(),
            &existing.workflow.timezone,
            existing.workflow.run_at,
            Utc::now(),
        )?,
    };

    let updated = state
        .storage
        .set_workflow_enabled(id, true, next_fire_at)
        .await?;
    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "workflow.enable",
        "workflow",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name }),
    )
    .await;
    Ok(Json(updated))
}

#[utoipa::path(
    post,
    path = "/api/v1/workflows/{id}/disable",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    responses(
        (status = 200, description = "Workflow disabled", body = Workflow),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn disable_workflow(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Workflow>> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;
    let updated = state.storage.set_workflow_enabled(id, false, None).await?;
    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "workflow.disable",
        "workflow",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name }),
    )
    .await;
    Ok(Json(updated))
}

#[utoipa::path(
    post,
    path = "/api/v1/workflows/{id}/trigger",
    tag = "workflows",
    params(("id" = Uuid, Path, description = "Workflow ID")),
    request_body = TriggerWorkflowApiRequest,
    responses(
        (status = 201, description = "Workflow execution triggered", body = Execution),
        (status = 404, description = "Workflow not found")
    )
)]
pub async fn trigger_workflow(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<Execution>)> {
    let existing = state
        .storage
        .get_workflow(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.workflow.namespace_id,
            schedar_core::Role::Operator,
        )
        .await?;

    let req: TriggerWorkflowApiRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        TriggerWorkflowApiRequest {
            params: serde_json::json!({}),
            traceparent: None,
        }
    } else {
        serde_json::from_slice(&body)
            .map_err(|err| ApiError::bad_request(format!("invalid trigger payload: {err}")))?
    };

    let traceparent = req
        .traceparent
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            headers
                .get("traceparent")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .unwrap_or_else(generate_traceparent);

    let (execution, _tasks) = state
        .storage
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: id,
            params_json: req.params,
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
        "workflow.trigger",
        "execution",
        Some(execution.id.to_string()),
        serde_json::json!({ "workflow_id": id }),
    )
    .await;
    Ok((StatusCode::CREATED, Json(execution)))
}

fn normalize_optional_str(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn normalize_timezone(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "UTC".to_string()
    } else {
        trimmed.to_string()
    }
}

fn compute_updated_next_fire_at(
    existing: &Workflow,
    req: &UpdateWorkflowRequest,
) -> ApiResult<Option<Option<chrono::DateTime<Utc>>>> {
    let schedule_changed = req.schedule_kind.is_some()
        || req.cron_expr.is_some()
        || req.timezone.is_some()
        || req.run_at.is_some()
        || req.enabled.is_some();

    if !schedule_changed {
        return Ok(None);
    }

    let next_schedule_kind = req.schedule_kind.unwrap_or(existing.schedule_kind);
    let next_cron_expr = match &req.cron_expr {
        Some(opt) => normalize_optional_str(opt.as_deref()),
        None => existing.cron_expr.clone(),
    };
    let next_timezone = req
        .timezone
        .as_deref()
        .map(normalize_timezone)
        .unwrap_or_else(|| existing.timezone.clone());
    let next_run_at = req.run_at.unwrap_or(existing.run_at);
    let next_enabled = req.enabled.unwrap_or(existing.enabled);

    let computed = compute_initial_next_fire_at(
        next_schedule_kind,
        next_cron_expr.as_deref(),
        &next_timezone,
        next_run_at,
        Utc::now(),
    )?;

    Ok(Some(if next_enabled { computed } else { None }))
}
