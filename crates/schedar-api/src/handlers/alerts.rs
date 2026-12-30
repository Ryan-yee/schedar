//! Alert channel configuration, test delivery, and outbox delivery history handlers.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use chrono::Utc;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use schedar_core::{
    new_id, prepare_alert_request, redact_alert_channel_config, AlertChannel, AlertDelivery,
    AlertEventKind, AlertEventPayload, Role,
};
use schedar_storage::{AlertDeliveryFilter, CreateAlertChannel, UpdateAlertChannel};
use uuid::Uuid;

use super::namespaces::{
    resolve_namespace_for_list, resolve_namespace_for_write, NamespaceListScope,
};
use crate::auth::{record_audit, RequireAdmin, RequireOperator, RequireViewer};
use crate::dto::{
    AlertChannelListResponse, AlertDeliveryListResponse, AlertDeliveryQuery,
    CreateAlertChannelRequest, ListResponse, NamespaceQuery, TestAlertChannelResponse,
    UpdateAlertChannelRequest,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

fn redact_channel(mut ch: AlertChannel) -> AlertChannel {
    ch.config_json = redact_alert_channel_config(&ch.config_json);
    ch
}

fn validate_channel_config(config: &serde_json::Value) -> ApiResult<()> {
    let url = config
        .get("url")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::bad_request("alert channel config_json requires a non-empty 'url'")
        })?;
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(ApiError::bad_request(
            "alert channel url must start with http:// or https://",
        ));
    }
    Ok(())
}

#[utoipa::path(
    get,
    path = "/api/v1/alerts/channels",
    tag = "alerts",
    params(NamespaceQuery),
    responses((status = 200, description = "List alert channels", body = AlertChannelListResponse))
)]
pub async fn list_alert_channels(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<AlertChannel>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => state.storage.list_alert_channels(Some(ns_id)).await?,
        NamespaceListScope::All => state.storage.list_alert_channels(None).await?,
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_alert_channels(None)
            .await?
            .into_iter()
            .filter(|ch| ids.contains(&ch.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(
        items.into_iter().map(redact_channel).collect(),
    )))
}

#[utoipa::path(
    post,
    path = "/api/v1/alerts/channels",
    tag = "alerts",
    request_body = CreateAlertChannelRequest,
    responses((status = 201, description = "Alert channel created", body = AlertChannel))
)]
pub async fn create_alert_channel(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateAlertChannelRequest>,
) -> ApiResult<(StatusCode, Json<AlertChannel>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("alert channel name is required"));
    }
    if req.events.is_empty() {
        return Err(ApiError::bad_request(
            "alert channel requires at least one event",
        ));
    }
    if req.max_retries < 1 {
        return Err(ApiError::bad_request("max_retries must be >= 1"));
    }
    validate_channel_config(&req.config_json)?;

    let ns = resolve_namespace_for_write(&state, &principal, &req.namespace).await?;
    let channel = state
        .storage
        .create_alert_channel(CreateAlertChannel {
            namespace_id: ns.id,
            name: name.to_string(),
            kind: req.kind,
            enabled: req.enabled,
            events: req.events,
            config_json: req.config_json,
            max_retries: req.max_retries,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(channel.namespace_id),
        "alert_channel.create",
        "alert_channel",
        Some(channel.id.to_string()),
        serde_json::json!({ "name": channel.name, "kind": channel.kind }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(redact_channel(channel))))
}

#[utoipa::path(
    put,
    path = "/api/v1/alerts/channels/{id}",
    tag = "alerts",
    params(("id" = Uuid, Path, description = "Alert channel ID")),
    request_body = UpdateAlertChannelRequest,
    responses((status = 200, description = "Alert channel updated", body = AlertChannel))
)]
pub async fn update_alert_channel(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateAlertChannelRequest>,
) -> ApiResult<Json<AlertChannel>> {
    let existing = state
        .storage
        .get_alert_channel(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("alert channel `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;

    if let Some(ref events) = req.events {
        if events.is_empty() {
            return Err(ApiError::bad_request(
                "alert channel requires at least one event",
            ));
        }
    }
    if let Some(max_retries) = req.max_retries {
        if max_retries < 1 {
            return Err(ApiError::bad_request("max_retries must be >= 1"));
        }
    }

    let merged_config = if let Some(mut incoming) = req.config_json {
        // Preserve stored signing secret when clients echo the redacted placeholder or omit it.
        if let Some(incoming_obj) = incoming.as_object_mut() {
            let incoming_secret = incoming_obj.get("secret").and_then(|v| v.as_str());
            if matches!(incoming_secret, Some("***") | None) {
                if let Some(existing_secret) = existing
                    .config_json
                    .get("secret")
                    .filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
                {
                    incoming_obj.insert("secret".to_string(), existing_secret.clone());
                }
            }
        }
        validate_channel_config(&incoming)?;
        Some(incoming)
    } else {
        None
    };

    let updated = state
        .storage
        .update_alert_channel(
            id,
            UpdateAlertChannel {
                name: req.name,
                kind: req.kind,
                enabled: req.enabled,
                events: req.events,
                config_json: merged_config,
                max_retries: req.max_retries,
            },
        )
        .await?;

    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "alert_channel.update",
        "alert_channel",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name, "kind": updated.kind }),
    )
    .await;

    Ok(Json(redact_channel(updated)))
}

#[utoipa::path(
    delete,
    path = "/api/v1/alerts/channels/{id}",
    tag = "alerts",
    params(("id" = Uuid, Path, description = "Alert channel ID")),
    responses((status = 204, description = "Alert channel deleted"))
)]
pub async fn delete_alert_channel(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let existing = state
        .storage
        .get_alert_channel(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("alert channel `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, existing.namespace_id, Role::Admin)
        .await?;
    let deleted = state.storage.delete_alert_channel(id).await?;
    if !deleted {
        return Err(ApiError::not_found(format!(
            "alert channel `{id}` not found"
        )));
    }
    record_audit(
        &state,
        &principal,
        Some(existing.namespace_id),
        "alert_channel.delete",
        "alert_channel",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/api/v1/alerts/channels/{id}/test",
    tag = "alerts",
    params(("id" = Uuid, Path, description = "Alert channel ID")),
    responses((status = 200, description = "Test notification result", body = TestAlertChannelResponse))
)]
pub async fn test_alert_channel(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<TestAlertChannelResponse>> {
    let channel = state
        .storage
        .get_alert_channel(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("alert channel `{id}` not found")))?;
    principal
        .require_namespace_id_role(&*state.storage, channel.namespace_id, Role::Operator)
        .await?;

    let sample = AlertEventPayload {
        event: channel
            .events
            .first()
            .copied()
            .unwrap_or(AlertEventKind::ExecutionFailed),
        namespace: "default".to_string(),
        job_id: new_id(),
        job_name: "schedar-alert-test".to_string(),
        execution_id: new_id(),
        task_instance_id: None,
        status: "failed".to_string(),
        attempt_count: Some(1),
        max_attempts: Some(1),
        error_message: Some("This is a test notification from Schedar.".to_string()),
        occurred_at: Utc::now(),
    };

    let prepared = prepare_alert_request(&channel, &sample, Utc::now())
        .map_err(|err| ApiError::bad_request(err.to_string()))?;

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|err| ApiError::internal(format!("failed to create HTTP client: {err}")))?;

    let mut headers = HeaderMap::new();
    for (k, v) in &prepared.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(name, val);
        }
    }
    let body_bytes = serde_json::to_vec(&prepared.body)
        .map_err(|err| ApiError::internal(format!("failed to encode test body: {err}")))?;

    let (delivered, http_status, error) = match client
        .post(&prepared.url)
        .headers(headers)
        .body(body_bytes)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let code = i32::from(status.as_u16());
            if status.is_success() {
                (true, Some(code), None)
            } else {
                let text = resp.text().await.unwrap_or_default();
                let snippet: String = text.chars().take(512).collect();
                (false, Some(code), Some(format!("HTTP {code}: {snippet}")))
            }
        }
        Err(err) => (false, None, Some(err.to_string())),
    };

    record_audit(
        &state,
        &principal,
        Some(channel.namespace_id),
        "alert_channel.test",
        "alert_channel",
        Some(channel.id.to_string()),
        serde_json::json!({ "delivered": delivered, "http_status": http_status }),
    )
    .await;

    Ok(Json(TestAlertChannelResponse {
        delivered,
        http_status,
        error,
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/alerts/deliveries",
    tag = "alerts",
    params(AlertDeliveryQuery),
    responses((status = 200, description = "List alert delivery history", body = AlertDeliveryListResponse))
)]
pub async fn list_alert_deliveries(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<AlertDeliveryQuery>,
) -> ApiResult<Json<ListResponse<AlertDelivery>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state
                .storage
                .list_alert_deliveries(AlertDeliveryFilter {
                    namespace_id: Some(ns_id),
                    channel_id: query.channel_id,
                    status: query.status,
                    limit: query.limit,
                    offset: query.offset,
                })
                .await?
        }
        NamespaceListScope::All => {
            state
                .storage
                .list_alert_deliveries(AlertDeliveryFilter {
                    namespace_id: None,
                    channel_id: query.channel_id,
                    status: query.status,
                    limit: query.limit,
                    offset: query.offset,
                })
                .await?
        }
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_alert_deliveries(AlertDeliveryFilter {
                namespace_id: None,
                channel_id: query.channel_id,
                status: query.status,
                limit: query.limit,
                offset: query.offset,
            })
            .await?
            .into_iter()
            .filter(|d| ids.contains(&d.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}
