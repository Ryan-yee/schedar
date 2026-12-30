//! Shared Axum application state and Prometheus metrics handle.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use schedar_core::MasterKeyRing;
use schedar_storage::{LogArchiveStore, Storage};

use crate::auth::AuthConfig;
use crate::bridge::SchedulerBridge;
use crate::dto::RetentionPolicyInfo;

pub const DEFAULT_SSE_TAIL_POLL_INTERVAL: Duration = Duration::from_secs(1);

static GLOBAL_PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

fn register_metric_descriptions() {
    metrics::describe_histogram!(
        "schedar_dispatch_latency_seconds",
        "Latency in seconds from task ready_at to successful gRPC DispatchTask push"
    );
    metrics::describe_histogram!(
        "schedar_schedule_lag_seconds",
        "Lag in seconds between scheduled trigger time and actual fire execution"
    );
    metrics::describe_counter!(
        "schedar_executions_total",
        "Total number of executions reaching a terminal status"
    );
    metrics::describe_counter!(
        "schedar_task_attempts_total",
        "Total number of task attempts reaching a terminal status"
    );
    metrics::describe_gauge!(
        "schedar_connected_workers",
        "Number of currently connected online workers"
    );
    metrics::describe_gauge!("schedar_jobs_total", "Total number of registered jobs");
    metrics::describe_gauge!("schedar_jobs_enabled", "Number of enabled jobs");
    metrics::describe_gauge!(
        "schedar_executions_running",
        "Number of currently running or canceling executions"
    );
    metrics::describe_gauge!(
        "schedar_worker_slots_total",
        "Total task execution slots across online and draining workers"
    );
    metrics::describe_gauge!(
        "schedar_worker_slots_used",
        "Used task execution slots across online and draining workers"
    );
    metrics::describe_counter!(
        "schedar_lease_failovers_total",
        "Total number of expired task leases reaped"
    );
    metrics::describe_counter!(
        "schedar_stale_workers_offlined_total",
        "Total number of stale workers transitioned to offline"
    );
    metrics::describe_counter!(
        "schedar_log_dropped_chunks_total",
        "Total number of log chunks dropped by workers under backpressure"
    );
    metrics::describe_counter!(
        "schedar_storage_events_total",
        "Total number of storage push events processed by the scheduler"
    );
    metrics::describe_counter!(
        "schedar_gc_purged_total",
        "Total number of expired history rows deleted by retention GC"
    );
}

/// Installs (once per process) or reuses the global Prometheus metrics recorder.
pub fn init_prometheus_handle() -> PrometheusHandle {
    GLOBAL_PROMETHEUS_HANDLE
        .get_or_init(|| {
            let handle = match PrometheusBuilder::new().install_recorder() {
                Ok(handle) => handle,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed to install global Prometheus recorder; using standalone handle"
                    );
                    PrometheusBuilder::new().build_recorder().handle()
                }
            };
            register_metric_descriptions();
            handle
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
    pub secret_master_key: Option<Arc<MasterKeyRing>>,
    pub log_archive: Option<Arc<dyn LogArchiveStore>>,
    pub retention_policy: RetentionPolicyInfo,
    pub sse_tail_poll_interval: Duration,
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
            retention_policy: RetentionPolicyInfo::default(),
            sse_tail_poll_interval: DEFAULT_SSE_TAIL_POLL_INTERVAL,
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
            retention_policy: RetentionPolicyInfo::default(),
            sse_tail_poll_interval: DEFAULT_SSE_TAIL_POLL_INTERVAL,
        }
    }

    pub fn with_auth(mut self, auth: AuthConfig) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_secret_master_key(mut self, key: Option<Arc<MasterKeyRing>>) -> Self {
        self.secret_master_key = key;
        self
    }

    pub fn with_log_archive(mut self, archive: Option<Arc<dyn LogArchiveStore>>) -> Self {
        self.log_archive = archive;
        self
    }

    pub fn with_retention_policy(mut self, policy: RetentionPolicyInfo) -> Self {
        self.retention_policy = policy;
        self
    }

    pub fn with_sse_tail_poll_interval(mut self, interval: Duration) -> Self {
        self.sse_tail_poll_interval = interval;
        self
    }
}
