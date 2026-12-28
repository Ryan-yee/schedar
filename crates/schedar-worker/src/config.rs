use schedar_core::{
    ExecutorType, CANCEL_GRACE_PERIOD_MS, DEFAULT_LOG_MAX_BYTES, DEFAULT_WORKER_GROUP,
};
use serde::{Deserialize, Serialize};

use crate::error::WorkerError;

/// Default graceful shutdown wait period for in-flight tasks (30 seconds).
pub const DEFAULT_SHUTDOWN_GRACE_PERIOD_MS: u64 = 30_000;

/// Default bounded capacity for the outbound log batch queue.
pub const DEFAULT_LOG_QUEUE_CAPACITY: usize = 512;

/// Default bounded capacity for the outbound control message queue.
pub const DEFAULT_CONTROL_QUEUE_CAPACITY: usize = 1024;

/// Default worker slot count when not explicitly configured.
pub const DEFAULT_MAX_SLOTS: u32 = 8;

/// Optional TLS / mTLS client configuration for the worker gRPC connection.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerTlsConfig {
    /// Path to PEM CA certificate used to verify the scheduler server certificate.
    pub ca_cert_path: Option<String>,
    /// Optional path to PEM client certificate for mTLS.
    pub client_cert_path: Option<String>,
    /// Optional path to PEM client private key for mTLS.
    pub client_key_path: Option<String>,
    /// Optional TLS server name (SNI) override.
    pub domain_name: Option<String>,
}

/// Configuration for a Schedar worker/agent instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    /// Scheduler gRPC endpoint URL (e.g. `http://127.0.0.1:50051`).
    pub server_addr: String,
    /// Stable logical identifier for this worker.
    pub worker_key: String,
    /// Routing group name (defaults to `"default"`).
    pub worker_group: String,
    /// Optional routing tags for matching jobs/tasks.
    pub tags: Vec<String>,
    /// Maximum number of concurrent tasks this worker will execute.
    pub max_slots: u32,
    /// Optional Bearer token sent in `authorization` gRPC metadata.
    pub auth_token: Option<String>,
    /// Optional TLS / mTLS configuration for connecting to the scheduler gRPC server.
    pub tls: Option<WorkerTlsConfig>,
    /// Supported executor backends advertised during registration.
    pub executors: Vec<ExecutorType>,
    /// Additional capability strings advertised during registration (e.g. `handler:billing.sync`).
    #[serde(default)]
    pub extra_capabilities: Vec<String>,
    /// Maximum time to wait for in-flight tasks during graceful shutdown.
    pub shutdown_grace_period_ms: u64,
    /// Maximum log bytes emitted per task attempt before truncation.
    pub max_log_bytes_per_attempt: usize,
    /// Default two-stage cancel grace period (`SIGTERM` -> `SIGKILL`).
    pub cancel_grace_period_ms: u32,
    /// Bounded queue depth for outbound `LogBatch` frames.
    pub log_queue_capacity: usize,
    /// Bounded queue depth for outbound control frames.
    pub control_queue_capacity: usize,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            server_addr: "http://127.0.0.1:50051".to_string(),
            worker_key: default_worker_key(),
            worker_group: DEFAULT_WORKER_GROUP.to_string(),
            tags: Vec::new(),
            max_slots: DEFAULT_MAX_SLOTS,
            auth_token: None,
            tls: None,
            executors: vec![ExecutorType::Shell, ExecutorType::Http, ExecutorType::Grpc],
            extra_capabilities: Vec::new(),
            shutdown_grace_period_ms: DEFAULT_SHUTDOWN_GRACE_PERIOD_MS,
            max_log_bytes_per_attempt: DEFAULT_LOG_MAX_BYTES as usize,
            cancel_grace_period_ms: CANCEL_GRACE_PERIOD_MS,
            log_queue_capacity: DEFAULT_LOG_QUEUE_CAPACITY,
            control_queue_capacity: DEFAULT_CONTROL_QUEUE_CAPACITY,
        }
    }
}

impl WorkerConfig {
    /// Creates a new `WorkerConfig` targeting `server_addr` with the given `worker_key`.
    pub fn new(server_addr: impl Into<String>, worker_key: impl Into<String>) -> Self {
        Self {
            server_addr: server_addr.into(),
            worker_key: worker_key.into(),
            ..Self::default()
        }
    }

    /// Validates configuration invariants before starting the worker runtime.
    pub fn validate(&self) -> Result<(), WorkerError> {
        if self.server_addr.trim().is_empty() {
            return Err(WorkerError::InvalidConfig(
                "server_addr must not be empty".to_string(),
            ));
        }
        if self.worker_key.trim().is_empty() {
            return Err(WorkerError::InvalidConfig(
                "worker_key must not be empty".to_string(),
            ));
        }
        if self.worker_group.trim().is_empty() {
            return Err(WorkerError::InvalidConfig(
                "worker_group must not be empty".to_string(),
            ));
        }
        if self.max_slots == 0 {
            return Err(WorkerError::InvalidConfig(
                "max_slots must be at least 1".to_string(),
            ));
        }
        if self.executors.is_empty() {
            return Err(WorkerError::InvalidConfig(
                "executors must contain at least one executor type".to_string(),
            ));
        }
        if self.log_queue_capacity == 0 {
            return Err(WorkerError::InvalidConfig(
                "log_queue_capacity must be at least 1".to_string(),
            ));
        }
        if self.control_queue_capacity == 0 {
            return Err(WorkerError::InvalidConfig(
                "control_queue_capacity must be at least 1".to_string(),
            ));
        }
        if let Some(ref tls) = self.tls {
            match (&tls.client_cert_path, &tls.client_key_path) {
                (Some(_), None) | (None, Some(_)) => {
                    return Err(WorkerError::InvalidConfig(
                        "client_cert_path and client_key_path must both be set for mTLS"
                            .to_string(),
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Advertised capability strings derived from `executors` and `extra_capabilities`.
    pub fn capabilities(&self) -> Vec<String> {
        let mut caps: Vec<String> = self
            .executors
            .iter()
            .map(|e| format!("exec:{}", e.as_str()))
            .collect();
        for extra in &self.extra_capabilities {
            if !extra.trim().is_empty() && !caps.contains(extra) {
                caps.push(extra.clone());
            }
        }
        caps
    }
}

fn default_worker_key() -> String {
    let host = detect_hostname();
    format!("worker-{host}")
}

pub(crate) fn detect_hostname() -> String {
    if let Ok(h) = std::env::var("HOSTNAME") {
        if !h.trim().is_empty() {
            return h;
        }
    }
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `gethostname` writes a NUL-terminated string up to `buf.len()` bytes.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if let Ok(s) = std::str::from_utf8(&buf[..end]) {
                if !s.trim().is_empty() {
                    return s.to_string();
                }
            }
        }
    }
    "localhost".to_string()
}
