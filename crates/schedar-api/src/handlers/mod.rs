//! Axum REST and SSE handlers grouped by API resource.

mod alerts;
mod backfills;
mod executions;
mod health;
mod jobs;
mod logs;
mod namespaces;
mod oidc;
mod security;
mod triggers;
mod workers;
mod workflows;

pub use alerts::*;
pub use backfills::*;
pub use executions::*;
pub use health::*;
pub use jobs::*;
pub use logs::*;
pub use namespaces::*;
pub use oidc::*;
pub use security::*;
pub use triggers::*;
pub use workers::*;
pub use workflows::*;
