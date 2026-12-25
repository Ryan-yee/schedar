//! Shared Axum application state and Prometheus metrics handle.

use std::sync::{Arc, OnceLock};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use schedar_core::MasterKey;
use schedar_storage::{LogArchiveStore, Storage};

use crate::auth::AuthConfig;
use crate::bridge::SchedulerBridge;

static GLOBAL_PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

/// Installs (once per process) or reuses the global Prometheus metrics recorder.
pub fn init_prometheus_handle() -> PrometheusHandle {
    GLOBAL_PROMETHEUS_HANDLE
        .get_or_init(|| match PrometheusBuilder::new().install_recorder() {
            Ok(handle) => handle,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to install global Prometheus recorder; using standalone handle"
                );
                PrometheusBuilder::new().build_recorder().handle()
            }
        })
        .clone()
}

/// Shared state injected into all Axum route handlers.
#[derive(Clone)]
pub struct AppState {
    pub storage: Arc<dyn Storage>,
    pub bridge: Arc<dyn SchedulerBridge>,
    pub metrics: PrometheusHandle,
    pub auth: AuthConfig,
    pub secret_master_key: Option<Arc<MasterKey>>,
    pub log_archive: Option<Arc<dyn LogArchiveStore>>,
}

impl AppState {
    pub fn new(storage: Arc<dyn Storage>, bridge: Arc<dyn SchedulerBridge>) -> Self {
        Self {
            storage,
            bridge,
            metrics: init_prometheus_handle(),
            auth: AuthConfig::disabled(),
            secret_master_key: None,
            log_archive: None,
        }
    }

    pub fn with_metrics(
        storage: Arc<dyn Storage>,
        bridge: Arc<dyn SchedulerBridge>,
        metrics: PrometheusHandle,
    ) -> Self {
        Self {
            storage,
            bridge,
            metrics,
            auth: AuthConfig::disabled(),
            secret_master_key: None,
            log_archive: None,
        }
    }

    pub fn with_auth(mut self, auth: AuthConfig) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_secret_master_key(mut self, key: Option<Arc<MasterKey>>) -> Self {
        self.secret_master_key = key;
        self
    }

    pub fn with_log_archive(mut self, archive: Option<Arc<dyn LogArchiveStore>>) -> Self {
        self.log_archive = archive;
        self
    }
}
