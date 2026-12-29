//! Inbound webhook triggers and cross-workflow terminal event trigger handlers.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use schedar_core::{
    generate_traceparent, generate_webhook_token, hash_token, verify_hmac_sha256_hex, Role,
    TargetKind, TriggerKind, WebhookTrigger, WorkflowTrigger,
};
use schedar_storage::{
    CreateWebhookTrigger, CreateWorkflowTrigger, UpdateWebhookTrigger, UpdateWorkflowTrigger,
};
use uuid::Uuid;

use super::namespaces::{
    resolve_namespace_for_list, resolve_namespace_for_write, NamespaceListScope,
};
use crate::auth::{record_audit, RequireAdmin, RequireViewer};
use crate::dto::{
    CreateWebhookTriggerRequest, CreateWebhookTriggerResponse, CreateWorkflowTriggerRequest,
    ListResponse, NamespaceQuery, UpdateWebhookTriggerRequest, UpdateWorkflowTriggerRequest,
    WebhookInvokeResponse, WebhookTriggerListResponse, WorkflowTriggerListResponse,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

const SIGNATURE_HEADER: &str = "x-schedar-signature-256";

#[utoipa::path(
    get,
    path = "/api/v1/triggers/webhooks",
    tag = "triggers",
    params(NamespaceQuery),
    responses((status = 200, description = "List webhook triggers", body = WebhookTriggerListResponse))
)]
pub async fn list_webhook_triggers(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<WebhookTrigger>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state.storage.list_webhook_triggers(Some(ns_id)).await?
        }
        NamespaceListScope::All => state.storage.list_webhook_triggers(None).await?,
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_webhook_triggers(None)
            .await?
            .into_iter()
            .filter(|t| ids.contains(&t.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/triggers/webhooks",
    tag = "triggers",
    request_body = CreateWebhookTriggerRequest,
    responses((status = 201, description = "Webhook trigger created", body = CreateWebhookTriggerResponse))
)]
pub async fn create_webhook_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateWebhookTriggerRequest>,
) -> ApiResult<(StatusCode, Json<CreateWebhookTriggerResponse>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("webhook trigger name is required"));
    }
    let ns = resolve_namespace_for_write(&state, &principal, &req.namespace).await?;

    // Verify target exists and belongs to an authorized namespace.
    match req.target_kind {
        TargetKind::Job => {
            let job =
                state.storage.get_job(req.target_id).await?.ok_or_else(|| {
                    ApiError::not_found(format!("job `{}` not found", req.target_id))
                })?;
            principal
                .require_namespace_id_role(&*state.storage, job.namespace_id, Role::Admin)
                .await?;
        }
        TargetKind::Workflow => {
            let wf = state
                .storage
                .get_workflow(req.target_id)
                .await?
                .ok_or_else(|| {
                    ApiError::not_found(format!("workflow `{}` not found", req.target_id))
                })?;
            principal
                .require_namespace_id_role(&*state.storage, wf.workflow.namespace_id, Role::Admin)
                .await?;
        }
    }

    let (token, token_prefix, token_hash) = generate_webhook_token()?;
    let trigger = state
        .storage
        .create_webhook_trigger(CreateWebhookTrigger {
            namespace_id: ns.id,
            name: name.to_string(),
            target_kind: req.target_kind,
            target_id: req.target_id,
            token_prefix,
            token_hash,
            signing_secret: req.signing_secret.filter(|s| !s.trim().is_empty()),
            enabled: req.enabled,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(trigger.namespace_id),
        "webhook_trigger.create",
        "webhook_trigger",
        Some(trigger.id.to_string()),
        serde_json::json!({ "name": trigger.name, "target_kind": trigger.target_kind, "target_id": trigger.target_id }),
    )
    .await;

    Ok((
        StatusCode::CREATED,
        Json(CreateWebhookTriggerResponse { trigger, token }),
    ))
}

#[utoipa::path(
    put,
    path = "/api/v1/triggers/webhooks/{id}",
    tag = "triggers",
    params(("id" = Uuid, Path, description = "Webhook trigger ID")),
    request_body = UpdateWebhookTriggerRequest,
    responses(
        (status = 200, description = "Webhook trigger updated", body = WebhookTrigger),
        (status = 404, description = "Webhook trigger not found")
    )
)]
pub async fn update_webhook_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateWebhookTriggerRequest>,
) -> ApiResult<Json<WebhookTrigger>> {
    let existing = state
        .storage
        .get_webhook_trigger(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("webhook trigger `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;

    if req.target_kind.is_some() || req.target_id.is_some() {
        let eff_kind = req.target_kind.unwrap_or(existing.target_kind);
        let eff_id = req.target_id.unwrap_or(existing.target_id);
        match eff_kind {
            TargetKind::Job => {
                let job = state
                    .storage
                    .get_job(eff_id)
                    .await?
                    .ok_or_else(|| ApiError::not_found(format!("job `{eff_id}` not found")))?;
                principal
                    .require_namespace_id_role(&*state.storage, job.namespace_id, Role::Admin)
                    .await?;
            }
            TargetKind::Workflow => {
                let wf =
                    state.storage.get_workflow(eff_id).await?.ok_or_else(|| {
                        ApiError::not_found(format!("workflow `{eff_id}` not found"))
                    })?;
                principal
                    .require_namespace_id_role(
                        &*state.storage,
                        wf.workflow.namespace_id,
                        Role::Admin,
                    )
                    .await?;
            }
        }
    }

    // Preserve stored signing secret when omitted or when client echoes redacted "***".
    let signing_secret = match req.signing_secret {
        None => None,
        Some(Some(ref s)) if s.trim() == "***" => None,
        Some(None) => Some(None),
        Some(Some(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Some(None)
            } else {
                Some(Some(s))
            }
        }
    };

    let updated = state
        .storage
        .update_webhook_trigger(
            id,
            UpdateWebhookTrigger {
                name: req.name,
                target_kind: req.target_kind,
                target_id: req.target_id,
                signing_secret,
                enabled: req.enabled,
            },
        )
        .await?;

    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "webhook_trigger.update",
        "webhook_trigger",
        Some(updated.id.to_string()),
        serde_json::json!({
            "name": updated.name,
            "target_kind": updated.target_kind,
            "target_id": updated.target_id,
            "enabled": updated.enabled,
        }),
    )
    .await;

    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/api/v1/triggers/webhooks/{id}",
    tag = "triggers",
    params(("id" = Uuid, Path, description = "Webhook trigger ID")),
    responses(
        (status = 204, description = "Webhook trigger deleted"),
        (status = 404, description = "Webhook trigger not found")
    )
)]
pub async fn delete_webhook_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let existing = state
        .storage
        .get_webhook_trigger(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("webhook trigger `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;
    if !state.storage.delete_webhook_trigger(id).await? {
        return Err(ApiError::not_found(format!(
            "webhook trigger `{id}` not found"
        )));
    }
    record_audit(
        &state,
        &principal,
        Some(existing.namespace_id),
        "webhook_trigger.delete",
        "webhook_trigger",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/api/v1/triggers/webhook/{token}",
    tag = "triggers",
    params(("token" = String, Path, description = "Webhook bearer token")),
    request_body = serde_json::Value,
    responses(
        (status = 202, description = "Webhook accepted and execution queued", body = WebhookInvokeResponse),
        (status = 401, description = "Invalid webhook token or HMAC signature")
    )
)]
pub async fn invoke_webhook_trigger(
    State(state): State<AppState>,
    Path(token): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<WebhookInvokeResponse>)> {
    let token_hash = hash_token(token.trim());
    let rec = state
        .storage
        .lookup_webhook_trigger_by_hash(&token_hash)
        .await?
        .ok_or_else(|| ApiError::unauthorized("invalid or disabled webhook token"))?;

    if let Some(secret) = rec.signing_secret.as_deref().filter(|s| !s.is_empty()) {
        let sig = headers
            .get(SIGNATURE_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !verify_hmac_sha256_hex(secret.as_bytes(), &body, sig) {
            return Err(ApiError::unauthorized("invalid webhook HMAC signature"));
        }
    }

    let params_json: serde_json::Value = if body.iter().all(|b| b.is_ascii_whitespace()) {
        serde_json::json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|err| ApiError::bad_request(format!("invalid JSON webhook body: {err}")))?
    };

    let traceparent = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(generate_traceparent);

    let (execution, _tasks) = match rec.trigger.target_kind {
        TargetKind::Job => {
            state
                .storage
                .trigger_job_with_kind(
                    rec.trigger.target_id,
                    TriggerKind::Api,
                    params_json,
                    Some(traceparent),
                )
                .await?
        }
        TargetKind::Workflow => {
            state
                .storage
                .trigger_workflow_with_kind(
                    rec.trigger.target_id,
                    TriggerKind::Api,
                    params_json,
                    Some(traceparent),
                )
                .await?
        }
    };
    if execution.status.is_terminal() {
        metrics::counter!(
            "schedar_executions_total",
            "status" => execution.status.as_str()
        )
        .increment(1);
    }
    state.bridge.notify_task_ready();

    Ok((
        StatusCode::ACCEPTED,
        Json(WebhookInvokeResponse {
            execution_id: execution.id,
            execution,
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/triggers/workflows",
    tag = "triggers",
    params(NamespaceQuery),
    responses((status = 200, description = "List cross-workflow triggers", body = WorkflowTriggerListResponse))
)]
pub async fn list_workflow_triggers(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<WorkflowTrigger>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state.storage.list_workflow_triggers(Some(ns_id)).await?
        }
        NamespaceListScope::All => state.storage.list_workflow_triggers(None).await?,
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_workflow_triggers(None)
            .await?
            .into_iter()
            .filter(|t| ids.contains(&t.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/triggers/workflows",
    tag = "triggers",
    request_body = CreateWorkflowTriggerRequest,
    responses((status = 201, description = "Workflow trigger created", body = WorkflowTrigger))
)]
pub async fn create_workflow_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateWorkflowTriggerRequest>,
) -> ApiResult<(StatusCode, Json<WorkflowTrigger>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("workflow trigger name is required"));
    }
    let ns = resolve_namespace_for_write(&state, &principal, &req.namespace).await?;

    match req.source_kind {
        TargetKind::Job => {
            if let Some(job) = state.storage.get_job(req.source_id).await? {
                principal
                    .require_namespace_id_role(&*state.storage, job.namespace_id, Role::Admin)
                    .await?;
            }
        }
        TargetKind::Workflow => {
            if let Some(wf) = state.storage.get_workflow(req.source_id).await? {
                principal
                    .require_namespace_id_role(
                        &*state.storage,
                        wf.workflow.namespace_id,
                        Role::Admin,
                    )
                    .await?;
            }
        }
    }

    let target_wf = state
        .storage
        .get_workflow(req.target_workflow_id)
        .await?
        .ok_or_else(|| {
            ApiError::not_found(format!(
                "target workflow `{}` not found",
                req.target_workflow_id
            ))
        })?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            target_wf.workflow.namespace_id,
            Role::Admin,
        )
        .await?;

    let trigger = state
        .storage
        .create_workflow_trigger(CreateWorkflowTrigger {
            namespace_id: ns.id,
            name: name.to_string(),
            source_kind: req.source_kind,
            source_id: req.source_id,
            on_status: req.on_status,
            target_workflow_id: req.target_workflow_id,
            enabled: req.enabled,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(trigger.namespace_id),
        "workflow_trigger.create",
        "workflow_trigger",
        Some(trigger.id.to_string()),
        serde_json::json!({
            "name": trigger.name,
            "source_kind": trigger.source_kind,
            "source_id": trigger.source_id,
            "target_workflow_id": trigger.target_workflow_id,
        }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(trigger)))
}

#[utoipa::path(
    put,
    path = "/api/v1/triggers/workflows/{id}",
    tag = "triggers",
    params(("id" = Uuid, Path, description = "Workflow trigger ID")),
    request_body = UpdateWorkflowTriggerRequest,
    responses(
        (status = 200, description = "Workflow trigger updated", body = WorkflowTrigger),
        (status = 404, description = "Workflow trigger not found")
    )
)]
pub async fn update_workflow_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateWorkflowTriggerRequest>,
) -> ApiResult<Json<WorkflowTrigger>> {
    let existing = state
        .storage
        .get_workflow_trigger(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow trigger `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;

    let eff_source_kind = req.source_kind.unwrap_or(existing.source_kind);
    let eff_source_id = req.source_id.unwrap_or(existing.source_id);
    if req.source_kind.is_some() || req.source_id.is_some() {
        match eff_source_kind {
            TargetKind::Job => {
                if let Some(job) = state.storage.get_job(eff_source_id).await? {
                    principal
                        .require_namespace_id_role(&*state.storage, job.namespace_id, Role::Admin)
                        .await?;
                }
            }
            TargetKind::Workflow => {
                if let Some(wf) = state.storage.get_workflow(eff_source_id).await? {
                    principal
                        .require_namespace_id_role(
                            &*state.storage,
                            wf.workflow.namespace_id,
                            Role::Admin,
                        )
                        .await?;
                }
            }
        }
    }

    if let Some(target_wf_id) = req.target_workflow_id {
        let target_wf = state
            .storage
            .get_workflow(target_wf_id)
            .await?
            .ok_or_else(|| {
                ApiError::not_found(format!("target workflow `{target_wf_id}` not found"))
            })?;
        principal
            .require_namespace_id_role(
                &*state.storage,
                target_wf.workflow.namespace_id,
                Role::Admin,
            )
            .await?;
    }

    let updated = state
        .storage
        .update_workflow_trigger(
            id,
            UpdateWorkflowTrigger {
                name: req.name,
                source_kind: req.source_kind,
                source_id: req.source_id,
                on_status: req.on_status,
                target_workflow_id: req.target_workflow_id,
                enabled: req.enabled,
            },
        )
        .await?;

    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "workflow_trigger.update",
        "workflow_trigger",
        Some(updated.id.to_string()),
        serde_json::json!({
            "name": updated.name,
            "source_kind": updated.source_kind,
            "source_id": updated.source_id,
            "on_status": updated.on_status,
            "target_workflow_id": updated.target_workflow_id,
            "enabled": updated.enabled,
        }),
    )
    .await;

    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/api/v1/triggers/workflows/{id}",
    tag = "triggers",
    params(("id" = Uuid, Path, description = "Workflow trigger ID")),
    responses(
        (status = 204, description = "Workflow trigger deleted"),
        (status = 404, description = "Workflow trigger not found")
    )
)]
pub async fn delete_workflow_trigger(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let existing = state
        .storage
        .get_workflow_trigger(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow trigger `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;
    if !state.storage.delete_workflow_trigger(id).await? {
        return Err(ApiError::not_found(format!(
            "workflow trigger `{id}` not found"
        )));
    }
    record_audit(
        &state,
        &principal,
        Some(existing.namespace_id),
        "workflow_trigger.delete",
        "workflow_trigger",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}
