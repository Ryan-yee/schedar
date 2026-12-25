//! `WorkerService` gRPC bidirectional stream server module.

mod auth;
mod handlers;
mod stream;

use std::sync::Arc;

use schedar_storage::Storage;

use crate::hub::ControlHub;

pub use auth::validate_bearer_token;

/// Configuration subset used by the Worker gRPC service.
#[derive(Debug, Clone)]
pub struct GrpcConfig {
    pub scheduler_id: String,
    pub worker_token: Option<String>,
    pub heartbeat_interval_secs: i64,
    pub lease_ttl_secs: i64,
}

/// Tonic `WorkerService` implementation handling bidirectional worker streams.
#[derive(Clone)]
pub struct WorkerGrpcService {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) hub: ControlHub,
    pub(crate) config: GrpcConfig,
}

impl WorkerGrpcService {
    pub fn new(storage: Arc<dyn Storage>, hub: ControlHub, config: GrpcConfig) -> Self {
        Self {
            storage,
            hub,
            config,
        }
    }
}
