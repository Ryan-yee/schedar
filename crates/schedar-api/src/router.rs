//! Axum router assembly for REST API, SSE logs, OpenAPI, Prometheus, and embedded Web UI.

use axum::routing::{delete, get, post};
use axum::Router;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::handlers;
use crate::state::AppState;
use crate::ui;

/// Builds the complete Schedar HTTP router.
pub fn build_router(state: AppState) -> Router {
    let api = Router::new()
        .route("/openapi.json", get(handlers::openapi_json))
        .route("/auth/me", get(handlers::auth_me))
        .route("/auth/oidc/config", get(handlers::oidc_config))
        .route("/auth/oidc/login", get(handlers::oidc_login))
        .route("/auth/oidc/callback", get(handlers::oidc_callback))
        .route("/auth/oidc/exchange", post(handlers::oidc_exchange))
        .route("/stats", get(handlers::get_stats))
        .route(
            "/namespaces",
            get(handlers::list_namespaces).post(handlers::create_namespace),
        )
        .route("/jobs", get(handlers::list_jobs).post(handlers::create_job))
        .route(
            "/jobs/:id",
            get(handlers::get_job)
                .put(handlers::update_job)
                .delete(handlers::delete_job),
        )
        .route("/jobs/:id/enable", post(handlers::enable_job))
        .route("/jobs/:id/disable", post(handlers::disable_job))
        .route("/jobs/:id/trigger", post(handlers::trigger_job))
        .route(
            "/workflows",
            get(handlers::list_workflows).post(handlers::create_workflow),
        )
        .route(
            "/workflows/:id",
            get(handlers::get_workflow)
                .put(handlers::update_workflow)
                .delete(handlers::delete_workflow),
        )
        .route(
            "/workflows/:id/versions",
            get(handlers::list_workflow_versions),
        )
        .route("/workflows/:id/enable", post(handlers::enable_workflow))
        .route("/workflows/:id/disable", post(handlers::disable_workflow))
        .route("/workflows/:id/trigger", post(handlers::trigger_workflow))
        .route("/executions", get(handlers::list_executions))
        .route("/executions/:id", get(handlers::get_execution))
        .route("/executions/:id/cancel", post(handlers::cancel_execution))
        .route("/executions/:id/rerun", post(handlers::rerun_execution))
        .route(
            "/backfills",
            get(handlers::list_backfills).post(handlers::create_backfill),
        )
        .route("/backfills/:id", get(handlers::get_backfill))
        .route("/backfills/:id/cancel", post(handlers::cancel_backfill))
        .route(
            "/triggers/webhooks",
            get(handlers::list_webhook_triggers).post(handlers::create_webhook_trigger),
        )
        .route(
            "/triggers/webhooks/:id",
            axum::routing::put(handlers::update_webhook_trigger)
                .delete(handlers::delete_webhook_trigger),
        )
        .route(
            "/triggers/webhook/:token",
            post(handlers::invoke_webhook_trigger),
        )
        .route(
            "/triggers/workflows",
            get(handlers::list_workflow_triggers).post(handlers::create_workflow_trigger),
        )
        .route(
            "/triggers/workflows/:id",
            axum::routing::put(handlers::update_workflow_trigger)
                .delete(handlers::delete_workflow_trigger),
        )
        .route("/attempts/:id/logs", get(handlers::list_attempt_logs))
        .route(
            "/attempts/:id/logs/stream",
            get(handlers::stream_attempt_logs),
        )
        .route("/workers", get(handlers::list_workers))
        .route("/workers/:id/drain", post(handlers::drain_worker))
        .route("/workers/:id/resume", post(handlers::resume_worker))
        .route(
            "/secrets",
            get(handlers::list_secrets).post(handlers::upsert_secret),
        )
        .route("/secrets/:name", delete(handlers::delete_secret))
        .route(
            "/api-keys",
            get(handlers::list_api_keys).post(handlers::create_api_key),
        )
        .route("/api-keys/:id", delete(handlers::revoke_api_key))
        .route("/audit-logs", get(handlers::list_audit_logs))
        .route(
            "/alerts/channels",
            get(handlers::list_alert_channels).post(handlers::create_alert_channel),
        )
        .route(
            "/alerts/channels/:id",
            axum::routing::put(handlers::update_alert_channel)
                .delete(handlers::delete_alert_channel),
        )
        .route(
            "/alerts/channels/:id/test",
            post(handlers::test_alert_channel),
        )
        .route("/alerts/deliveries", get(handlers::list_alert_deliveries));

    Router::new()
        .route("/healthz", get(handlers::healthz))
        .route("/readyz", get(handlers::readyz))
        .route("/metrics", get(handlers::metrics))
        .nest("/api/v1", api)
        .fallback(ui::static_handler)
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}
