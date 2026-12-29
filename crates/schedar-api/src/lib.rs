//! Schedar HTTP REST API, OpenAPI spec, Prometheus metrics, SSE live logs, and embedded Web UI.

pub mod auth;
pub mod bridge;
pub mod dto;
pub mod error;
pub mod handlers;
pub mod oidc;
pub mod openapi;
pub mod router;
pub mod state;
pub mod ui;

pub use auth::{AuthConfig, AuthPrincipal, RequireAdmin, RequireOperator, RequireViewer};
pub use bridge::{NoopBridge, SchedulerBridge};
pub use dto::*;
pub use error::{ApiError, ApiResult, ErrorResponse};
pub use oidc::{
    parse_namespace_map, parse_role_map, Jwk, JwksDocument, OidcClient, OidcConfig,
};
pub use openapi::ApiDoc;
pub use router::build_router;
pub use state::{init_prometheus_handle, AppState};
