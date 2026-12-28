//! Per-attempt execution context passed to SDK task handlers.

use std::collections::HashMap;

use schedar_proto::v1;
use schedar_worker::log_buffer::AttemptLogHandle;
use schedar_worker::{ExecutorContext, ProgressReporter, SpawnSubtasksClient};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::error::HandlerError;

/// Specification for a dynamically spawned subtask (MapReduce).
#[derive(Debug, Clone)]
pub struct SubtaskSpec {
    pub node_key: String,
    pub params: Value,
    pub executor_config: Option<Value>,
    pub priority: i32,
}

impl SubtaskSpec {
    pub fn new(node_key: impl Into<String>, params: Value) -> Self {
        Self {
            node_key: node_key.into(),
            params,
            executor_config: None,
            priority: 0,
        }
    }

    pub fn with_executor_config(mut self, config: Value) -> Self {
        self.executor_config = Some(config);
        self
    }

    pub fn with_priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }
}

/// Runtime context injected into every SDK handler invocation.
#[derive(Clone)]
pub struct TaskContext {
    task_instance_id: String,
    execution_id: String,
    attempt_id: String,
    attempt_no: u32,
    namespace: String,
    node_key: String,
    task_role: String,
    shard_index: u32,
    shard_total: u32,
    idempotency_key: String,
    params_json: String,
    executor_config_json: String,
    resolved_secrets: HashMap<String, String>,
    timeout_ms: i64,
    traceparent: String,
    cancel_token: CancellationToken,
    spawn_client: Option<SpawnSubtasksClient>,
    progress_reporter: Option<ProgressReporter>,
    log_handle: AttemptLogHandle,
}

impl TaskContext {
    pub(crate) fn from_executor_context(ctx: &ExecutorContext) -> Self {
        Self {
            task_instance_id: ctx.task_instance_id.clone(),
            execution_id: ctx.execution_id.clone(),
            attempt_id: ctx.attempt_id.clone(),
            attempt_no: ctx.attempt_no,
            namespace: ctx.namespace.clone(),
            node_key: ctx.node_key.clone(),
            task_role: ctx.task_role.clone(),
            shard_index: ctx.shard_index,
            shard_total: ctx.shard_total,
            idempotency_key: ctx.idempotency_key.clone(),
            params_json: ctx.params_json.clone(),
            executor_config_json: ctx.executor_config_json.clone(),
            resolved_secrets: ctx.resolved_secrets.clone(),
            timeout_ms: ctx.timeout_ms,
            traceparent: ctx.traceparent.clone(),
            cancel_token: ctx.cancel_token.clone(),
            spawn_client: ctx.spawn_client.clone(),
            progress_reporter: ctx.progress_reporter.clone(),
            log_handle: ctx.log_handle.clone(),
        }
    }

    pub fn task_instance_id(&self) -> &str {
        &self.task_instance_id
    }

    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    pub fn attempt_no(&self) -> u32 {
        self.attempt_no
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn node_key(&self) -> &str {
        &self.node_key
    }

    pub fn task_role(&self) -> &str {
        &self.task_role
    }

    pub fn shard_index(&self) -> u32 {
        self.shard_index
    }

    pub fn shard_total(&self) -> u32 {
        self.shard_total
    }

    pub fn idempotency_key(&self) -> &str {
        &self.idempotency_key
    }

    pub fn traceparent(&self) -> &str {
        &self.traceparent
    }

    pub fn timeout_ms(&self) -> i64 {
        self.timeout_ms
    }

    pub fn params_raw(&self) -> &str {
        &self.params_json
    }

    /// Parses `params_json` as an untyped JSON value (empty string becomes `{}`).
    pub fn params_json(&self) -> Result<Value, HandlerError> {
        let trimmed = self.params_json.trim();
        if trimmed.is_empty() {
            return Ok(serde_json::json!({}));
        }
        serde_json::from_str(trimmed).map_err(HandlerError::from)
    }

    /// Deserializes `params_json` into a strongly typed value `T`.
    pub fn params<T: DeserializeOwned>(&self) -> Result<T, HandlerError> {
        let trimmed = self.params_json.trim();
        let src = if trimmed.is_empty() { "{}" } else { trimmed };
        serde_json::from_str(src).map_err(HandlerError::from)
    }

    /// Returns the optional `executor_config.config` JSON object (or `{}` when absent).
    pub fn config_json(&self) -> Result<Value, HandlerError> {
        let trimmed = self.executor_config_json.trim();
        if trimmed.is_empty() {
            return Ok(serde_json::json!({}));
        }
        let full: Value = serde_json::from_str(trimmed)?;
        Ok(full
            .get("config")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({})))
    }

    /// Deserializes `executor_config.config` into a strongly typed value `T`.
    pub fn config<T: DeserializeOwned>(&self) -> Result<T, HandlerError> {
        let val = self.config_json()?;
        serde_json::from_value(val).map_err(HandlerError::from)
    }

    /// Returns a resolved secret value from memory (never log raw secrets).
    pub fn secret(&self, name: &str) -> Option<&str> {
        self.resolved_secrets.get(name).map(String::as_str)
    }

    /// Returns all resolved secrets for this attempt.
    pub fn secrets(&self) -> &HashMap<String, String> {
        &self.resolved_secrets
    }

    /// Writes a stdout log line (secrets are automatically redacted).
    pub fn log_stdout(&self, line: &str) {
        self.write_stream(v1::LogStream::Stdout, line);
    }

    /// Writes a stderr log line (secrets are automatically redacted).
    pub fn log_stderr(&self, line: &str) {
        self.write_stream(v1::LogStream::Stderr, line);
    }

    /// Writes a system log line (secrets are automatically redacted).
    pub fn log_system(&self, line: &str) {
        self.write_stream(v1::LogStream::System, line);
    }

    fn write_stream(&self, stream: v1::LogStream, line: &str) {
        if line.ends_with('\n') {
            self.log_handle.write(stream, line.as_bytes());
        } else {
            let mut buf = String::with_capacity(line.len() + 1);
            buf.push_str(line);
            buf.push('\n');
            self.log_handle.write(stream, buf.as_bytes());
        }
    }

    /// Reports task execution progress (`0..=100`) back to the Scheduler.
    pub async fn report_progress(
        &self,
        percent: u32,
        message: impl Into<String>,
    ) -> Result<(), HandlerError> {
        let Some(ref reporter) = self.progress_reporter else {
            return Ok(());
        };
        reporter
            .report(percent.min(100), message)
            .await
            .map_err(|e| HandlerError::new("PROGRESS_FAILED", e))
    }

    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel_token.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.cancel_token.cancelled().await;
    }

    /// Dynamically spawns child subtasks with idempotent `batch_id` semantics.
    pub async fn spawn_subtasks(
        &self,
        batch_id: impl Into<String>,
        subtasks: Vec<SubtaskSpec>,
    ) -> Result<Vec<String>, HandlerError> {
        let Some(ref client) = self.spawn_client else {
            return Err(HandlerError::new(
                "SPAWN_UNAVAILABLE",
                "spawn_subtasks is not available in this context",
            ));
        };
        let mut proto_specs = Vec::with_capacity(subtasks.len());
        for spec in subtasks {
            let params_json = serde_json::to_string(&spec.params)?;
            let executor_config_json = match spec.executor_config {
                Some(cfg) => serde_json::to_string(&cfg)?,
                None => String::new(),
            };
            proto_specs.push(v1::SubtaskSpec {
                node_key: spec.node_key,
                params_json,
                executor_config_json,
                priority: spec.priority,
            });
        }
        let ack = client
            .spawn(batch_id.into(), proto_specs)
            .await
            .map_err(|e| HandlerError::new("SPAWN_FAILED", e))?;
        if !ack.accepted {
            return Err(HandlerError::new("SPAWN_REJECTED", ack.error_message));
        }
        Ok(ack.created_task_instance_ids)
    }
}
