pub mod http;
pub mod shell;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use schedar_core::ExecutorType;
use schedar_proto::v1;
use tokio_util::sync::CancellationToken;

use crate::log_buffer::AttemptLogHandle;

/// Shared execution context passed to every executor implementation.
pub struct ExecutorContext {
    pub task_instance_id: String,
    pub execution_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub namespace: String,
    pub node_key: String,
    pub shard_index: u32,
    pub shard_total: u32,
    pub idempotency_key: String,
    pub params_json: String,
    pub executor_config_json: String,
    pub resolved_secrets: HashMap<String, String>,
    pub timeout_ms: i64,
    pub traceparent: String,
    pub cancel_token: CancellationToken,
    pub cancel_grace_period_ms: Arc<AtomicU32>,
    pub log_handle: AttemptLogHandle,
}

impl ExecutorContext {
    pub fn cancel_grace_period_ms(&self) -> u32 {
        self.cancel_grace_period_ms.load(Ordering::Relaxed)
    }
}

/// Terminal outcome returned by an executor.
#[derive(Debug, Clone)]
pub struct ExecutionResult {
    pub status: v1::TaskTerminalStatus,
    pub exit_code: Option<i32>,
    pub error_code: String,
    pub error_message: String,
    pub output_json: String,
}

impl ExecutionResult {
    pub fn succeeded(exit_code: Option<i32>, output_json: String) -> Self {
        Self {
            status: v1::TaskTerminalStatus::Succeeded,
            exit_code,
            error_code: String::new(),
            error_message: String::new(),
            output_json,
        }
    }

    pub fn failed(
        exit_code: Option<i32>,
        error_code: impl Into<String>,
        error_message: impl Into<String>,
        output_json: String,
    ) -> Self {
        Self {
            status: v1::TaskTerminalStatus::Failed,
            exit_code,
            error_code: error_code.into(),
            error_message: error_message.into(),
            output_json,
        }
    }

    pub fn canceled(message: impl Into<String>) -> Self {
        Self {
            status: v1::TaskTerminalStatus::Canceled,
            exit_code: None,
            error_code: "CANCELED".to_string(),
            error_message: message.into(),
            output_json: String::new(),
        }
    }

    pub fn timed_out(message: impl Into<String>) -> Self {
        Self {
            status: v1::TaskTerminalStatus::TimedOut,
            exit_code: None,
            error_code: "TIMED_OUT".to_string(),
            error_message: message.into(),
            output_json: String::new(),
        }
    }
}

/// Dispatches execution to the concrete executor matching `executor_type`.
pub async fn execute_task(executor_type: ExecutorType, ctx: ExecutorContext) -> ExecutionResult {
    let flusher = ctx.log_handle.start_flusher();
    let result = match executor_type {
        ExecutorType::Shell => shell::execute(ctx.clone_meta(), &ctx).await,
        ExecutorType::Http => http::execute(&ctx).await,
        other => ExecutionResult::failed(
            None,
            "UNSUPPORTED_EXECUTOR",
            format!(
                "executor '{}' is not implemented in this worker build",
                other.as_str()
            ),
            String::new(),
        ),
    };
    flusher.stop().await;
    ctx.log_handle.flush();
    result
}

impl ExecutorContext {
    fn clone_meta(&self) -> shell::ShellEnv<'_> {
        shell::ShellEnv {
            task_instance_id: &self.task_instance_id,
            execution_id: &self.execution_id,
            attempt_id: &self.attempt_id,
            attempt_no: self.attempt_no,
            idempotency_key: &self.idempotency_key,
            params_json: &self.params_json,
            shard_index: self.shard_index,
            shard_total: self.shard_total,
            traceparent: &self.traceparent,
            resolved_secrets: &self.resolved_secrets,
        }
    }
}
