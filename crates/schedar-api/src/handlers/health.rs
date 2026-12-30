//! Health, readiness, Prometheus metrics, OpenAPI spec, and cluster stats handlers.

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use schedar_core::ExecutionStatus;
use schedar_storage::ExecutionFilter;
use utoipa::OpenApi;

use crate::auth::RequireViewer;
use crate::dto::{ExecutionsLast24h, HealthResponse, StatsResponse};
use crate::error::ApiResult;
use crate::openapi::ApiDoc;
use crate::state::AppState;

#[utoipa::path(
    get,
    path = "/healthz",
    tag = "health",
    responses((status = 200, description = "Service is alive", body = HealthResponse))
)]
pub async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".to_string(),
    })
}

#[utoipa::path(
    get,
    path = "/readyz",
    tag = "health",
    responses(
        (status = 200, description = "Service is ready", body = HealthResponse),
        (status = 503, description = "Service is not ready", body = HealthResponse)
    )
)]
pub async fn readyz(State(state): State<AppState>) -> (StatusCode, Json<HealthResponse>) {
    if state.bridge.is_ready() {
        (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ready".to_string(),
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HealthResponse {
                status: "not_ready".to_string(),
            }),
        )
    }
}

pub async fn metrics(State(state): State<AppState>) -> Response {
    if let Ok(stats) = state.storage.get_cluster_stats().await {
        metrics::gauge!("schedar_connected_workers").set(stats.online_workers as f64);
        metrics::gauge!("schedar_jobs_total").set(stats.total_jobs as f64);
        metrics::gauge!("schedar_jobs_enabled").set(stats.enabled_jobs as f64);
        metrics::gauge!("schedar_executions_running").set(stats.running_executions as f64);
        metrics::gauge!("schedar_worker_slots_total").set(stats.total_worker_slots as f64);
        metrics::gauge!("schedar_worker_slots_used").set(stats.used_worker_slots as f64);
    }
    let body = state.metrics.render();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

pub async fn openapi_json() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

#[utoipa::path(
    get,
    path = "/api/v1/stats",
    tag = "health",
    responses((status = 200, description = "Cluster statistics", body = StatsResponse))
)]
pub async fn get_stats(
    State(state): State<AppState>,
    RequireViewer(principal): RequireViewer,
) -> ApiResult<Json<StatsResponse>> {
    let cluster = state.storage.get_cluster_stats().await?;
    let all_namespaces = state.storage.list_namespaces().await?;
    let allowed_ns_ids: Option<std::collections::HashSet<uuid::Uuid>> = if principal.is_global() {
        None
    } else {
        Some(
            all_namespaces
                .iter()
                .filter(|ns| principal.can_access_namespace(&ns.name))
                .map(|ns| ns.id)
                .collect(),
        )
    };
    let visible_ns_count = match allowed_ns_ids {
        Some(ref ids) => ids.len() as i64,
        None => all_namespaces.len() as i64,
    };

    let cutoff = Utc::now() - chrono::Duration::hours(24);
    let recent_execs = state
        .storage
        .list_executions(ExecutionFilter {
            limit: Some(1000),
            ..Default::default()
        })
        .await?;

    let mut succeeded = 0i64;
    let mut failed = 0i64;
    let mut canceled = 0i64;
    for exec in recent_execs {
        if let Some(ref ids) = allowed_ns_ids {
            if !ids.contains(&exec.namespace_id) {
                continue;
            }
        }
        let ref_ts = exec.finished_at.unwrap_or(exec.updated_at);
        if ref_ts < cutoff {
            continue;
        }
        match exec.status {
            ExecutionStatus::Succeeded => succeeded += 1,
            ExecutionStatus::Failed | ExecutionStatus::TimedOut => failed += 1,
            ExecutionStatus::Canceled => canceled += 1,
            _ => {}
        }
    }

    Ok(Json(StatsResponse {
        namespaces: visible_ns_count,
        jobs_total: cluster.total_jobs,
        jobs_enabled: cluster.enabled_jobs,
        workers_online: cluster.online_workers,
        executions_running: cluster.running_executions + cluster.pending_executions,
        executions_last_24h: ExecutionsLast24h {
            succeeded,
            failed,
            canceled,
        },
        retention: state.retention_policy.clone(),
    }))
}
