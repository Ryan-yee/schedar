//! Job CRUD, enable/disable, and manual trigger handlers.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use chrono::Utc;
use schedar_core::{
    compute_initial_next_fire_at, generate_traceparent, Execution, Job, ScheduleKind,
    DEFAULT_WORKER_GROUP,
};
use schedar_storage::{CreateJob, JobFilter, UpdateJob};
use uuid::Uuid;

use super::namespaces::{
    resolve_namespace_for_list, resolve_namespace_for_write, NamespaceListScope,
};
use crate::auth::{record_audit, RequireAdmin, RequireOperator, RequireViewer};
use crate::dto::{
    CreateJobRequest, JobListResponse, ListResponse, NamespaceQuery, TriggerJobRequest,
    UpdateJobRequest,
};
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/api/v1/jobs",
    tag = "jobs",
    params(NamespaceQuery),
    responses((status = 200, description = "List jobs", body = JobListResponse))
)]
pub async fn list_jobs(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Query(query): Query<NamespaceQuery>,
) -> ApiResult<Json<ListResponse<Job>>> {
    let scope = resolve_namespace_for_list(&state, &principal, query.namespace.as_deref()).await?;
    let items = match scope {
        NamespaceListScope::Empty => Vec::new(),
        NamespaceListScope::Single(ns_id) => {
            state
                .storage
                .list_jobs(JobFilter {
                    namespace_id: Some(ns_id),
                    ..Default::default()
                })
                .await?
        }
        NamespaceListScope::All => state.storage.list_jobs(JobFilter::default()).await?,
        NamespaceListScope::Allowed(ids) => state
            .storage
            .list_jobs(JobFilter::default())
            .await?
            .into_iter()
            .filter(|j| ids.contains(&j.namespace_id))
            .collect(),
    };
    Ok(Json(ListResponse::new(items)))
}

#[utoipa::path(
    post,
    path = "/api/v1/jobs",
    tag = "jobs",
    request_body = CreateJobRequest,
    responses((status = 201, description = "Job created", body = Job))
)]
pub async fn create_job(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Json(req): Json<CreateJobRequest>,
) -> ApiResult<(StatusCode, Json<Job>)> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("job name is required"));
    }
    validate_job_limits(
        Some(req.max_attempts),
        Some(req.timeout_ms),
        Some(req.retry_backoff_ms),
        Some(req.misfire_grace_ms),
        Some(req.max_misfire_catchup),
        Some(req.shard_total),
    )?;

    let ns = resolve_namespace_for_write(&state, &principal, &req.namespace).await?;
    let cron_expr = normalize_optional_str(req.cron_expr.as_deref());
    let timezone = normalize_timezone(&req.timezone);

    // Always validate schedule expression & timezone even if created disabled.
    let computed_next = compute_initial_next_fire_at(
        req.schedule_kind,
        cron_expr.as_deref(),
        &timezone,
        req.run_at,
        Utc::now(),
    )?;
    let next_fire_at = if req.enabled { computed_next } else { None };

    let job = state
        .storage
        .create_job(CreateJob {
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
            executor_type: req.executor_type,
            executor_config: req.executor_config,
            default_params: req.default_params,
            secret_refs: req.secret_refs,
            dispatch_mode: req.dispatch_mode,
            shard_total: req.shard_total.max(1),
            target_group: normalize_target_group(&req.target_group),
            target_tags: req.target_tags,
            priority: req.priority,
            timeout_ms: req.timeout_ms,
            max_attempts: req.max_attempts,
            retry_backoff_ms: req.retry_backoff_ms,
            retry_backoff_factor: req.retry_backoff_factor,
            retry_max_backoff_ms: req.retry_max_backoff_ms,
        })
        .await?;

    record_audit(
        &state,
        &principal,
        Some(job.namespace_id),
        "job.create",
        "job",
        Some(job.id.to_string()),
        serde_json::json!({ "name": job.name, "dispatch_mode": job.dispatch_mode, "executor_type": job.executor_type }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(job)))
}

#[utoipa::path(
    get,
    path = "/api/v1/jobs/{id}",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 200, description = "Job details", body = Job),
        (status = 404, description = "Job not found")
    )
)]
pub async fn get_job(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Job>> {
    let job = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            job.namespace_id,
            schedar_core::Role::Viewer,
        )
        .await?;
    Ok(Json(job))
}

#[utoipa::path(
    put,
    path = "/api/v1/jobs/{id}",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    request_body = UpdateJobRequest,
    responses(
        (status = 200, description = "Job updated", body = Job),
        (status = 404, description = "Job not found")
    )
)]
pub async fn update_job(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateJobRequest>,
) -> ApiResult<Json<Job>> {
    let existing = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;

    validate_job_limits(
        req.max_attempts,
        req.timeout_ms,
        req.retry_backoff_ms,
        req.misfire_grace_ms,
        req.max_misfire_catchup,
        req.shard_total,
    )?;

    let next_fire_at_update = compute_updated_next_fire_at(&existing, &req)?;
    let cron_expr_update = req
        .cron_expr
        .map(|opt| normalize_optional_str(opt.as_deref()));

    let updated = state
        .storage
        .update_job(
            id,
            UpdateJob {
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
                executor_type: req.executor_type,
                executor_config: req.executor_config,
                default_params: req.default_params,
                secret_refs: req.secret_refs,
                dispatch_mode: req.dispatch_mode,
                shard_total: req.shard_total.map(|s| s.max(1)),
                target_group: req.target_group.map(|g| normalize_target_group(&g)),
                target_tags: req.target_tags,
                priority: req.priority,
                timeout_ms: req.timeout_ms,
                max_attempts: req.max_attempts,
                retry_backoff_ms: req.retry_backoff_ms,
                retry_backoff_factor: req.retry_backoff_factor,
                retry_max_backoff_ms: req.retry_max_backoff_ms,
            },
        )
        .await?;

    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "job.update",
        "job",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name }),
    )
    .await;

    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/api/v1/jobs/{id}",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 204, description = "Job deleted"),
        (status = 404, description = "Job not found")
    )
)]
pub async fn delete_job(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let existing = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;
    let deleted = state.storage.delete_job(id).await?;
    if !deleted {
        return Err(ApiError::not_found(format!("job `{id}` not found")));
    }
    record_audit(
        &state,
        &principal,
        Some(existing.namespace_id),
        "job.delete",
        "job",
        Some(id.to_string()),
        serde_json::json!({}),
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/api/v1/jobs/{id}/enable",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 200, description = "Job enabled", body = Job),
        (status = 404, description = "Job not found")
    )
)]
pub async fn enable_job(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Job>> {
    let existing = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;

    let next_fire_at = match existing.schedule_kind {
        ScheduleKind::None => None,
        _ => compute_initial_next_fire_at(
            existing.schedule_kind,
            existing.cron_expr.as_deref(),
            &existing.timezone,
            existing.run_at,
            Utc::now(),
        )?,
    };

    let updated = state
        .storage
        .set_job_enabled(id, true, next_fire_at)
        .await?;
    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "job.enable",
        "job",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name }),
    )
    .await;
    Ok(Json(updated))
}

#[utoipa::path(
    post,
    path = "/api/v1/jobs/{id}/disable",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    responses(
        (status = 200, description = "Job disabled", body = Job),
        (status = 404, description = "Job not found")
    )
)]
pub async fn disable_job(
    State(state): State<AppState>,
    RequireAdmin(principal): RequireAdmin,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Job>> {
    let existing = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            existing.namespace_id,
            schedar_core::Role::Admin,
        )
        .await?;
    let updated = state.storage.set_job_enabled(id, false, None).await?;
    record_audit(
        &state,
        &principal,
        Some(updated.namespace_id),
        "job.disable",
        "job",
        Some(updated.id.to_string()),
        serde_json::json!({ "name": updated.name }),
    )
    .await;
    Ok(Json(updated))
}

#[utoipa::path(
    post,
    path = "/api/v1/jobs/{id}/trigger",
    tag = "jobs",
    params(("id" = Uuid, Path, description = "Job ID")),
    request_body = TriggerJobRequest,
    responses(
        (status = 201, description = "Execution triggered", body = Execution),
        (status = 404, description = "Job not found")
    )
)]
pub async fn trigger_job(
    State(state): State<AppState>,
    RequireOperator(principal): RequireOperator,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<Execution>)> {
    let job = state
        .storage
        .get_job(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("job `{id}` not found")))?;
    principal
        .require_namespace_id_role(
            &*state.storage,
            job.namespace_id,
            schedar_core::Role::Operator,
        )
        .await?;

    let req: TriggerJobRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        TriggerJobRequest {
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
        .trigger_job_manual(id, req.params, Some(traceparent))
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
        "job.trigger",
        "execution",
        Some(execution.id.to_string()),
        serde_json::json!({ "job_id": id }),
    )
    .await;
    Ok((StatusCode::CREATED, Json(execution)))
}

fn validate_job_limits(
    max_attempts: Option<i32>,
    timeout_ms: Option<i64>,
    retry_backoff_ms: Option<i64>,
    misfire_grace_ms: Option<i32>,
    max_misfire_catchup: Option<i32>,
    shard_total: Option<i32>,
) -> ApiResult<()> {
    if let Some(attempts) = max_attempts {
        if attempts < 1 {
            return Err(ApiError::bad_request("max_attempts must be >= 1"));
        }
    }
    if let Some(timeout) = timeout_ms {
        if timeout <= 0 {
            return Err(ApiError::bad_request("timeout_ms must be > 0"));
        }
    }
    if let Some(backoff) = retry_backoff_ms {
        if backoff < 0 {
            return Err(ApiError::bad_request("retry_backoff_ms must be >= 0"));
        }
    }
    if let Some(grace) = misfire_grace_ms {
        if grace < 0 {
            return Err(ApiError::bad_request("misfire_grace_ms must be >= 0"));
        }
    }
    if let Some(catchup) = max_misfire_catchup {
        if catchup < 1 {
            return Err(ApiError::bad_request("max_misfire_catchup must be >= 1"));
        }
    }
    if let Some(shards) = shard_total {
        if shards < 1 {
            return Err(ApiError::bad_request("shard_total must be >= 1"));
        }
    }
    Ok(())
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

fn normalize_target_group(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        DEFAULT_WORKER_GROUP.to_string()
    } else {
        trimmed.to_string()
    }
}

fn compute_updated_next_fire_at(
    existing: &Job,
    req: &UpdateJobRequest,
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
