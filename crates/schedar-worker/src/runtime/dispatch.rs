use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use schedar_core::{ExecutorType, TaskRole, PROTOCOL_VERSION};
use schedar_proto::v1;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::executors::{
    execute_task_with_sdk, ExecutionResult, ExecutorContext, ProgressReporter, SpawnSubtasksClient,
};
use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
use crate::markers::extract_subtasks_from_output;

use super::{lock_unpoisoned, wrap_worker_message, ActiveTask, WorkerAgent};

impl WorkerAgent {
    pub(super) fn handle_dispatch_task(
        &self,
        task: v1::DispatchTask,
        control_tx: &mpsc::Sender<v1::WorkerMessage>,
        log_tx: &mpsc::Sender<v1::LogBatch>,
    ) {
        let attempt_id = task.attempt_id.clone();
        let task_instance_id = task.task_instance_id.clone();

        if self.draining.load(Ordering::SeqCst) {
            send_dispatch_ack(
                control_tx,
                attempt_id,
                task_instance_id,
                false,
                v1::DispatchRejectReason::Draining,
                "worker is draining",
            );
            return;
        }

        let executor_type = match v1::ExecutorType::try_from(task.executor_type)
            .ok()
            .and_then(|e| ExecutorType::try_from(e).ok())
        {
            Some(exec) if self.config.executors.contains(&exec) => exec,
            _ => {
                send_dispatch_ack(
                    control_tx,
                    attempt_id,
                    task_instance_id,
                    false,
                    v1::DispatchRejectReason::UnsupportedExecutor,
                    "executor type not supported by this worker",
                );
                return;
            }
        };

        let cancel_token = CancellationToken::new();
        let cancel_grace_period_ms = Arc::new(AtomicU32::new(self.config.cancel_grace_period_ms));

        {
            let mut active = lock_unpoisoned(&self.active_tasks);
            if active.contains_key(&attempt_id) {
                send_dispatch_ack(
                    control_tx,
                    attempt_id,
                    task_instance_id,
                    false,
                    v1::DispatchRejectReason::DuplicateAttempt,
                    "attempt already running on this worker",
                );
                return;
            }
            if active.len() >= self.config.max_slots as usize {
                send_dispatch_ack(
                    control_tx,
                    attempt_id,
                    task_instance_id,
                    false,
                    v1::DispatchRejectReason::NoAvailableSlots,
                    "worker has no available slots",
                );
                return;
            }
            active.insert(
                attempt_id.clone(),
                ActiveTask {
                    cancel_token: cancel_token.clone(),
                    cancel_grace_period_ms: cancel_grace_period_ms.clone(),
                },
            );
        }

        send_dispatch_ack(
            control_tx,
            attempt_id.clone(),
            task_instance_id.clone(),
            true,
            v1::DispatchRejectReason::Unspecified,
            "",
        );

        let control_tx_task = control_tx.clone();
        let log_tx_task = log_tx.clone();
        let active_tasks = self.active_tasks.clone();
        let pending_spawns = self.pending_spawns.clone();
        let tasks_changed = self.tasks_changed.clone();
        let max_log_bytes = self.config.max_log_bytes_per_attempt;
        let sdk_dispatcher = self.sdk_dispatcher.clone();

        let task_role_enum = v1::TaskRole::try_from(task.task_role)
            .ok()
            .and_then(|r| TaskRole::try_from(r).ok())
            .unwrap_or(TaskRole::Normal);
        let task_role_str = task_role_enum.as_str().to_string();

        tokio::spawn(async move {
            let started_at_ms = Utc::now().timestamp_millis();
            let started_instant = Instant::now();

            let _ = control_tx_task
                .send(wrap_worker_message(
                    v1::worker_message::Payload::TaskStarted(v1::TaskStarted {
                        attempt_id: attempt_id.clone(),
                        task_instance_id: task_instance_id.clone(),
                        started_at_ms,
                    }),
                ))
                .await;

            let redactor = SecretRedactor::from_secrets(&task.resolved_secrets);
            let log_handle = AttemptLogHandle::new(
                attempt_id.clone(),
                redactor,
                LogBufferConfig::new(max_log_bytes),
                log_tx_task,
            );

            let spawn_client = SpawnSubtasksClient::new(
                task_instance_id.clone(),
                attempt_id.clone(),
                control_tx_task.clone(),
                pending_spawns,
            );

            let progress_reporter = ProgressReporter::new(
                task_instance_id.clone(),
                attempt_id.clone(),
                control_tx_task.clone(),
            );

            let ctx = ExecutorContext {
                task_instance_id: task.task_instance_id,
                execution_id: task.execution_id,
                attempt_id: attempt_id.clone(),
                attempt_no: task.attempt_no,
                namespace: task.namespace,
                node_key: task.node_key,
                task_role: task_role_str,
                shard_index: task.shard_index,
                shard_total: task.shard_total,
                idempotency_key: task.idempotency_key,
                params_json: task.params_json,
                executor_config_json: task.executor_config_json,
                resolved_secrets: task.resolved_secrets,
                timeout_ms: task.timeout_ms,
                traceparent: task.traceparent,
                cancel_token,
                cancel_grace_period_ms,
                spawn_client: Some(spawn_client.clone()),
                progress_reporter: Some(progress_reporter),
                log_handle: log_handle.clone(),
            };

            let mut result = execute_task_with_sdk(executor_type, ctx, sdk_dispatcher).await;

            // Allow HTTP/gRPC/Shell map_root tasks to spawn subtasks declaratively via output JSON.
            if task_role_enum == TaskRole::MapRoot
                && result.status == v1::TaskTerminalStatus::Succeeded
                && !spawn_client.has_spawned()
            {
                if let Some((opt_batch, specs)) = extract_subtasks_from_output(&result.output_json)
                {
                    let batch_id = opt_batch
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| format!("output-{attempt_id}"));
                    match spawn_client.spawn(batch_id, specs).await {
                        Ok(ack) if ack.accepted => {}
                        Ok(ack) => {
                            result = ExecutionResult::failed(
                                result.exit_code,
                                "SPAWN_SUBTASKS_FAILED",
                                format!("SpawnSubtasks rejected: {}", ack.error_message),
                                result.output_json,
                            );
                        }
                        Err(err) => {
                            result = ExecutionResult::failed(
                                result.exit_code,
                                "SPAWN_SUBTASKS_FAILED",
                                format!("SpawnSubtasks failed: {err}"),
                                result.output_json,
                            );
                        }
                    }
                }
            }
            let duration_ms = started_instant.elapsed().as_millis() as i64;
            let log_metrics = log_handle.metrics();
            let finished_at_ms = Utc::now().timestamp_millis();

            let completed = v1::TaskCompleted {
                attempt_id: attempt_id.clone(),
                task_instance_id: task_instance_id.clone(),
                status: result.status as i32,
                exit_code: result.exit_code,
                error_code: result.error_code,
                error_message: log_handle.redact_str(&result.error_message),
                output_json: result.output_json,
                finished_at_ms,
                metrics: Some(v1::TaskExecutionMetrics {
                    duration_ms,
                    stdout_bytes: log_metrics.stdout_bytes,
                    stderr_bytes: log_metrics.stderr_bytes,
                    dropped_log_chunks: log_metrics.dropped_log_chunks,
                }),
            };

            let _ = control_tx_task
                .send(wrap_worker_message(
                    v1::worker_message::Payload::TaskCompleted(completed),
                ))
                .await;

            {
                let mut active = lock_unpoisoned(&active_tasks);
                active.remove(&attempt_id);
            }
            tasks_changed.notify_waiters();
        });
    }

    pub(super) fn cancel_attempt(&self, attempt_id: &str, grace_period_ms: Option<u32>) {
        let active = lock_unpoisoned(&self.active_tasks);
        if let Some(task) = active.get(attempt_id) {
            if let Some(grace) = grace_period_ms {
                task.cancel_grace_period_ms.store(grace, Ordering::Relaxed);
            }
            task.cancel_token.cancel();
        }
    }

    /// Snapshots `used_slots` and `active_attempt_ids` under a single lock acquisition.
    pub(super) fn active_snapshot(&self) -> (u32, Vec<String>) {
        let active = lock_unpoisoned(&self.active_tasks);
        let ids: Vec<String> = active.keys().cloned().collect();
        (ids.len() as u32, ids)
    }

    pub(super) fn active_attempt_ids(&self) -> Vec<String> {
        let active = lock_unpoisoned(&self.active_tasks);
        active.keys().cloned().collect()
    }

    pub(super) fn active_task_count(&self) -> usize {
        lock_unpoisoned(&self.active_tasks).len()
    }

    pub(super) fn build_register_request(&self) -> v1::RegisterRequest {
        let (used_slots, active_attempt_ids) = self.active_snapshot();
        let executors = self
            .config
            .executors
            .iter()
            .map(|e| v1::ExecutorType::from(*e) as i32)
            .collect();
        v1::RegisterRequest {
            protocol_version: PROTOCOL_VERSION.to_string(),
            worker_key: self.config.worker_key.clone(),
            worker_group: self.config.worker_group.clone(),
            hostname: self.hostname.clone(),
            ip_addr: String::new(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            tags: self.config.tags.clone(),
            executors,
            capabilities: self.config.capabilities(),
            max_slots: self.config.max_slots,
            used_slots,
            active_attempt_ids,
        }
    }
}

fn send_dispatch_ack(
    control_tx: &mpsc::Sender<v1::WorkerMessage>,
    attempt_id: String,
    task_instance_id: String,
    accepted: bool,
    reason: v1::DispatchRejectReason,
    detail: &str,
) {
    let ack = v1::DispatchAck {
        attempt_id,
        task_instance_id,
        accepted,
        reason: reason as i32,
        detail: detail.to_string(),
    };
    let _ = control_tx.try_send(wrap_worker_message(
        v1::worker_message::Payload::DispatchAck(ack),
    ));
}
