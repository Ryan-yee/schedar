pub mod docker;
pub mod grpc;
pub mod http;
pub mod k8s_job;
pub(crate) mod markers;
pub mod shell;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use schedar_core::ExecutorType;
use schedar_proto::v1;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::log_buffer::AttemptLogHandle;

pub(crate) type PendingSpawnsMap =
    Arc<Mutex<HashMap<String, oneshot::Sender<v1::SpawnSubtasksAck>>>>;

/// Handle allowing an executing task to send `SpawnSubtasks` frames and await `SpawnSubtasksAck`.
#[derive(Clone)]
pub struct SpawnSubtasksClient {
    parent_task_instance_id: String,
    parent_attempt_id: String,
    control_tx: mpsc::Sender<v1::WorkerMessage>,
    pending_spawns: PendingSpawnsMap,
    spawned: Arc<AtomicBool>,
}

impl SpawnSubtasksClient {
    pub(crate) fn new(
        parent_task_instance_id: String,
        parent_attempt_id: String,
        control_tx: mpsc::Sender<v1::WorkerMessage>,
        pending_spawns: PendingSpawnsMap,
    ) -> Self {
        Self {
            parent_task_instance_id,
            parent_attempt_id,
            control_tx,
            pending_spawns,
            spawned: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn attempt_id(&self) -> &str {
        &self.parent_attempt_id
    }

    pub fn has_spawned(&self) -> bool {
        self.spawned.load(Ordering::SeqCst)
    }

    pub async fn spawn(
        &self,
        batch_id: String,
        subtasks: Vec<v1::SubtaskSpec>,
    ) -> Result<v1::SpawnSubtasksAck, String> {
        let (ack_tx, ack_rx) = oneshot::channel();
        {
            let mut map = self
                .pending_spawns
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.insert(batch_id.clone(), ack_tx);
        }

        let msg = crate::runtime::wrap_worker_message(v1::worker_message::Payload::SpawnSubtasks(
            v1::SpawnSubtasks {
                parent_task_instance_id: self.parent_task_instance_id.clone(),
                parent_attempt_id: self.parent_attempt_id.clone(),
                batch_id: batch_id.clone(),
                subtasks,
            },
        ));

        if self.control_tx.send(msg).await.is_err() {
            let mut map = self
                .pending_spawns
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.remove(&batch_id);
            return Err("worker control channel closed".to_string());
        }

        match tokio::time::timeout(Duration::from_secs(15), ack_rx).await {
            Ok(Ok(ack)) => {
                if ack.accepted {
                    self.spawned.store(true, Ordering::SeqCst);
                }
                Ok(ack)
            }
            Ok(Err(_)) => Err("SpawnSubtasksAck channel closed".to_string()),
            Err(_) => {
                let mut map = self
                    .pending_spawns
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                map.remove(&batch_id);
                Err("timed out waiting for SpawnSubtasksAck".to_string())
            }
        }
    }
}

/// Shared execution context passed to every executor implementation.
pub struct ExecutorContext {
    pub task_instance_id: String,
    pub execution_id: String,
    pub attempt_id: String,
    pub attempt_no: u32,
    pub namespace: String,
    pub node_key: String,
    pub task_role: String,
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
    pub spawn_client: Option<SpawnSubtasksClient>,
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
        ExecutorType::Grpc => grpc::execute(&ctx).await,
        ExecutorType::Docker => docker::execute(&ctx).await,
        ExecutorType::K8sJob => k8s_job::execute(&ctx).await,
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
            task_role: &self.task_role,
            shard_index: self.shard_index,
            shard_total: self.shard_total,
            traceparent: &self.traceparent,
            resolved_secrets: &self.resolved_secrets,
        }
    }
}
