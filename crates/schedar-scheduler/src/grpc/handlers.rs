//! Per-message handlers for inbound worker gRPC frames.

use chrono::{DateTime, TimeZone, Utc};
use schedar_core::{
    new_id, ExecutorType, LogStream, TaskAttemptStatus, TaskInstanceStatus, TaskLogChunk,
    WorkerStatus, CANCEL_GRACE_PERIOD_MS,
};
use schedar_proto::v1;
use schedar_storage::{
    CompleteTaskRequest, NewLogChunk, RegisterWorkerRequest, SpawnSubtasksRequest, Storage,
    SubtaskSpecInput,
};
use uuid::Uuid;

use crate::grpc::GrpcConfig;
use crate::hub::ControlHub;
use crate::worker_registry::WorkerOutbound;

pub(crate) fn wrap_msg(payload: v1::scheduler_message::Payload) -> v1::SchedulerMessage {
    v1::SchedulerMessage {
        message_id: new_id().to_string(),
        timestamp_ms: Utc::now().timestamp_millis(),
        payload: Some(payload),
    }
}

fn parse_uuid(raw: &str) -> Option<Uuid> {
    Uuid::parse_str(raw).ok()
}

fn parse_task_attempt_ids(task_instance_id: &str, attempt_id: &str) -> Option<(Uuid, Uuid)> {
    Some((parse_uuid(task_instance_id)?, parse_uuid(attempt_id)?))
}

fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

fn parse_timestamp_ms(ms: i64) -> DateTime<Utc> {
    if ms <= 0 {
        Utc::now()
    } else {
        Utc.timestamp_millis_opt(ms)
            .single()
            .unwrap_or_else(Utc::now)
    }
}

pub(crate) async fn send_reply(
    tx: &WorkerOutbound,
    payload: v1::scheduler_message::Payload,
) -> bool {
    tx.send(Ok(wrap_msg(payload))).await.is_ok()
}

async fn send_cancel(
    tx: &WorkerOutbound,
    attempt_id: &str,
    task_instance_id: &str,
    reason: v1::CancelReason,
) {
    let _ = send_reply(
        tx,
        v1::scheduler_message::Payload::CancelTask(v1::CancelTask {
            attempt_id: attempt_id.to_string(),
            task_instance_id: task_instance_id.to_string(),
            reason: reason as i32,
            grace_period_ms: CANCEL_GRACE_PERIOD_MS,
        }),
    )
    .await;
}

pub(crate) async fn handle_register(
    storage: &dyn Storage,
    hub: &ControlHub,
    config: &GrpcConfig,
    tx: &WorkerOutbound,
    conn_id: Uuid,
    req: v1::RegisterRequest,
) -> Option<Uuid> {
    let executors: Vec<ExecutorType> = req
        .executors
        .iter()
        .filter_map(|&raw| v1::ExecutorType::try_from(raw).ok())
        .filter_map(|proto| ExecutorType::try_from(proto).ok())
        .collect();

    let active_attempt_ids: Vec<Uuid> = req
        .active_attempt_ids
        .iter()
        .filter_map(|s| parse_uuid(s))
        .collect();

    let register_req = RegisterWorkerRequest {
        worker_key: req.worker_key,
        worker_group: if req.worker_group.is_empty() {
            schedar_core::DEFAULT_WORKER_GROUP.to_string()
        } else {
            req.worker_group
        },
        hostname: req.hostname,
        ip_addr: req.ip_addr,
        tags: req.tags,
        executors,
        capabilities: req.capabilities,
        version: req.version,
        max_slots: req.max_slots.max(1) as i32,
        used_slots: req.used_slots as i32,
        connected_scheduler: config.scheduler_id.clone(),
        active_attempt_ids,
        lease_ttl_secs: config.lease_ttl_secs,
    };

    match storage.upsert_worker_register(register_req).await {
        Ok((worker, revoke_attempt_ids)) => {
            hub.workers().register(conn_id, &worker, tx.clone()).await;

            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::RegisterAck(v1::RegisterAck {
                    accepted: true,
                    reject_reason: String::new(),
                    worker_id: worker.id.to_string(),
                    scheduler_id: config.scheduler_id.clone(),
                    heartbeat_interval_ms: (config.heartbeat_interval_secs.max(1) * 1000) as u32,
                    lease_ttl_ms: (config.lease_ttl_secs.max(1) * 1000) as u32,
                    revoke_attempt_ids: revoke_attempt_ids
                        .into_iter()
                        .map(|id| id.to_string())
                        .collect(),
                }),
            )
            .await;

            tracing::info!(
                worker_id = %worker.id,
                worker_key = %worker.worker_key,
                worker_group = %worker.worker_group,
                max_slots = worker.max_slots,
                "worker registered"
            );

            // Immediately wake dispatcher in case ready tasks are waiting for this worker.
            hub.notify_task_ready();
            Some(worker.id)
        }
        Err(err) => {
            tracing::error!(error = %err, "worker registration failed");
            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::RegisterAck(v1::RegisterAck {
                    accepted: false,
                    reject_reason: err.to_string(),
                    worker_id: String::new(),
                    scheduler_id: config.scheduler_id.clone(),
                    heartbeat_interval_ms: 0,
                    lease_ttl_ms: 0,
                    revoke_attempt_ids: Vec::new(),
                }),
            )
            .await;
            None
        }
    }
}

pub(crate) async fn handle_heartbeat(
    storage: &dyn Storage,
    hub: &ControlHub,
    config: &GrpcConfig,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    hb: v1::Heartbeat,
) {
    let active_attempt_ids: Vec<Uuid> = hb
        .active_attempt_ids
        .iter()
        .filter_map(|s| parse_uuid(s))
        .collect();

    let metrics_json = match hb.metrics {
        Some(m) => serde_json::json!({
            "cpu_usage_ratio": m.cpu_usage_ratio,
            "memory_used_bytes": m.memory_used_bytes,
            "memory_total_bytes": m.memory_total_bytes,
            "load_avg_1m": m.load_avg_1m,
        }),
        None => serde_json::json!({}),
    };

    let revoke_attempt_ids = match storage
        .heartbeat_worker(
            worker_id,
            &config.scheduler_id,
            hb.used_slots as i32,
            hb.max_slots.max(1) as i32,
            metrics_json,
            &active_attempt_ids,
            config.lease_ttl_secs,
        )
        .await
    {
        Ok(revokes) => revokes
            .into_iter()
            .map(|r| r.attempt_id.to_string())
            .collect(),
        Err(err) => {
            tracing::warn!(worker_id = %worker_id, error = %err, "worker heartbeat update failed");
            Vec::new()
        }
    };

    hub.workers()
        .update_heartbeat(
            worker_id,
            hb.used_slots,
            hb.max_slots.max(1),
            &active_attempt_ids,
        )
        .await;

    let _ = send_reply(
        tx,
        v1::scheduler_message::Payload::HeartbeatAck(v1::HeartbeatAck {
            server_time_ms: Utc::now().timestamp_millis(),
            revoke_attempt_ids,
        }),
    )
    .await;
}

pub(crate) async fn handle_dispatch_ack(
    storage: &dyn Storage,
    hub: &ControlHub,
    worker_id: Uuid,
    ack: v1::DispatchAck,
) {
    if ack.accepted {
        return;
    }

    let Some((task_instance_id, attempt_id)) =
        parse_task_attempt_ids(&ack.task_instance_id, &ack.attempt_id)
    else {
        tracing::warn!(worker_id = %worker_id, attempt_id = %ack.attempt_id, task_instance_id = %ack.task_instance_id, "invalid UUID in DispatchAck");
        return;
    };

    tracing::info!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, reason = ack.reason, detail = %ack.detail, "worker rejected dispatched task; rolling back to ready");

    hub.workers().release_attempt(worker_id, attempt_id).await;
    match storage
        .reject_dispatched_task(task_instance_id, attempt_id)
        .await
    {
        Ok(true) => {
            metrics::counter!(
                "schedar_task_attempts_total",
                "status" => TaskAttemptStatus::Canceled.as_str()
            )
            .increment(1);
            hub.notify_task_ready();
        }
        Ok(false) => {
            hub.notify_task_ready();
        }
        Err(err) => {
            tracing::warn!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, error = %err, "failed to reject dispatched task in storage");
        }
    }
}

pub(crate) async fn handle_task_started(
    storage: &dyn Storage,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    started: v1::TaskStarted,
) {
    let Some((task_instance_id, attempt_id)) =
        parse_task_attempt_ids(&started.task_instance_id, &started.attempt_id)
    else {
        tracing::warn!(worker_id = %worker_id, "invalid UUID in TaskStarted");
        return;
    };

    let started_at = parse_timestamp_ms(started.started_at_ms);
    match storage
        .mark_task_started(task_instance_id, attempt_id, started_at)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            tracing::warn!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, "TaskStarted fenced out; sending CancelTask(LEASE_LOST)");
            send_cancel(
                tx,
                &started.attempt_id,
                &started.task_instance_id,
                v1::CancelReason::LeaseLost,
            )
            .await;
        }
        Err(err) => {
            tracing::warn!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, error = %err, "failed to persist TaskStarted");
        }
    }
}

pub(crate) async fn handle_log_batch(
    storage: &dyn Storage,
    hub: &ControlHub,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    batch: v1::LogBatch,
) {
    let Some(attempt_id) = parse_uuid(&batch.attempt_id) else {
        tracing::warn!(
            worker_id = %worker_id,
            attempt_id = %batch.attempt_id,
            "invalid attempt_id in LogBatch"
        );
        return;
    };

    let mut new_chunks = Vec::with_capacity(batch.chunks.len());
    let mut live_chunks = Vec::with_capacity(batch.chunks.len());

    for chunk in batch.chunks {
        let stream = v1::LogStream::try_from(chunk.stream)
            .ok()
            .and_then(|s| LogStream::try_from(s).ok())
            .unwrap_or(LogStream::Stdout);
        let ts = parse_timestamp_ms(chunk.timestamp_ms);

        new_chunks.push(NewLogChunk {
            seq: chunk.seq,
            stream,
            data: chunk.data.clone(),
            ts,
        });
        live_chunks.push(TaskLogChunk {
            attempt_id,
            seq: chunk.seq,
            stream,
            data: chunk.data,
            ts,
        });
    }

    match storage.append_log_chunks(attempt_id, &new_chunks).await {
        Ok(acked_seq) => {
            hub.publish_log_chunks(attempt_id, &live_chunks).await;
            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::LogAck(v1::LogAck {
                    attempt_id: batch.attempt_id,
                    acked_seq,
                }),
            )
            .await;
        }
        Err(err) => {
            tracing::warn!(
                worker_id = %worker_id,
                attempt_id = %attempt_id,
                error = %err,
                "failed to append log batch"
            );
        }
    }
}

pub(crate) async fn handle_task_completed(
    storage: &dyn Storage,
    hub: &ControlHub,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    done: v1::TaskCompleted,
) {
    let Some((task_instance_id, attempt_id)) =
        parse_task_attempt_ids(&done.task_instance_id, &done.attempt_id)
    else {
        tracing::warn!(worker_id = %worker_id, "invalid UUID in TaskCompleted");
        return;
    };

    // Always free the worker slot once the worker reports completion.
    hub.workers().release_attempt(worker_id, attempt_id).await;

    let status = v1::TaskTerminalStatus::try_from(done.status)
        .ok()
        .and_then(|s| TaskAttemptStatus::try_from(s).ok())
        .unwrap_or(TaskAttemptStatus::Failed);

    let output_json = if done.output_json.trim().is_empty() {
        None
    } else {
        match serde_json::from_str(&done.output_json) {
            Ok(val) => Some(val),
            Err(_) => Some(serde_json::Value::String(done.output_json)),
        }
    };

    let metrics_json = done.metrics.map(|m| {
        if m.dropped_log_chunks > 0 {
            metrics::counter!("schedar_log_dropped_chunks_total").increment(m.dropped_log_chunks);
        }
        serde_json::json!({
            "duration_ms": m.duration_ms,
            "stdout_bytes": m.stdout_bytes,
            "stderr_bytes": m.stderr_bytes,
            "dropped_log_chunks": m.dropped_log_chunks,
        })
    });

    let req = CompleteTaskRequest {
        task_instance_id,
        attempt_id,
        status,
        exit_code: done.exit_code,
        error_code: non_empty(done.error_code),
        error_message: non_empty(done.error_message),
        output_json,
        metrics_json,
        finished_at: parse_timestamp_ms(done.finished_at_ms),
        retry_ready_at: None,
    };

    match storage.complete_task_attempt(req).await {
        Ok(Some(res)) => {
            metrics::counter!(
                "schedar_task_attempts_total",
                "status" => status.as_str()
            )
            .increment(1);
            if res.execution_status.is_terminal() {
                metrics::counter!(
                    "schedar_executions_total",
                    "status" => res.execution_status.as_str()
                )
                .increment(1);
            }
            hub.publish_task_done(attempt_id, status).await;
            if res.task_status == TaskInstanceStatus::RetryWait
                || res.task_status == TaskInstanceStatus::Ready
                || res.spawned_reduce
                || res.activated_tasks > 0
                || res.execution_status.is_terminal()
            {
                hub.notify_task_ready();
            }
            tracing::debug!(
                worker_id = %worker_id,
                task_instance_id = %task_instance_id,
                attempt_id = %attempt_id,
                attempt_status = %status,
                task_status = %res.task_status,
                execution_status = %res.execution_status,
                "task attempt completed"
            );
        }
        Ok(None) => {
            tracing::warn!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, "TaskCompleted fenced out; sending CancelTask(LEASE_LOST)");
            send_cancel(
                tx,
                &done.attempt_id,
                &done.task_instance_id,
                v1::CancelReason::LeaseLost,
            )
            .await;
        }
        Err(err) => {
            tracing::warn!(worker_id = %worker_id, task_instance_id = %task_instance_id, attempt_id = %attempt_id, error = %err, "failed to persist TaskCompleted");
        }
    }
}

pub(crate) async fn handle_task_progress(
    storage: &dyn Storage,
    worker_id: Uuid,
    progress: v1::TaskProgress,
) {
    let Some((task_instance_id, attempt_id)) =
        parse_task_attempt_ids(&progress.task_instance_id, &progress.attempt_id)
    else {
        tracing::warn!(worker_id = %worker_id, "invalid UUID in TaskProgress");
        return;
    };
    if let Err(err) = storage
        .update_task_progress(
            task_instance_id,
            attempt_id,
            progress.percent as i32,
            &progress.message,
        )
        .await
    {
        tracing::warn!(
            worker_id = %worker_id,
            task_instance_id = %task_instance_id,
            attempt_id = %attempt_id,
            error = %err,
            "failed to persist TaskProgress"
        );
    }
}

pub(crate) async fn handle_drain(
    storage: &dyn Storage,
    hub: &ControlHub,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    drain: v1::DrainRequest,
) {
    tracing::info!(worker_id = %worker_id, reason = %drain.reason, "worker requested drain");
    hub.workers().set_draining(worker_id, true).await;
    if let Err(err) = storage
        .set_worker_status(worker_id, WorkerStatus::Draining)
        .await
    {
        tracing::warn!(worker_id = %worker_id, error = %err, "failed to mark worker draining in storage");
    }

    let _ = send_reply(
        tx,
        v1::scheduler_message::Payload::DrainAck(v1::DrainAck { accepted: true }),
    )
    .await;
}

pub(crate) async fn handle_spawn_subtasks(
    storage: &dyn Storage,
    hub: &ControlHub,
    tx: &WorkerOutbound,
    worker_id: Uuid,
    spawn: v1::SpawnSubtasks,
) {
    let batch_id = spawn.batch_id.clone();
    let Some((parent_task_instance_id, parent_attempt_id)) =
        parse_task_attempt_ids(&spawn.parent_task_instance_id, &spawn.parent_attempt_id)
    else {
        let _ = send_reply(
            tx,
            v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                batch_id,
                accepted: false,
                error_message: "invalid parent task or attempt UUID".to_string(),
                created_task_instance_ids: Vec::new(),
            }),
        )
        .await;
        return;
    };

    let mut subtasks = Vec::with_capacity(spawn.subtasks.len());
    for spec in spawn.subtasks {
        let params_json = if spec.params_json.trim().is_empty() {
            serde_json::json!({})
        } else {
            match serde_json::from_str(&spec.params_json) {
                Ok(v) => v,
                Err(err) => {
                    let _ = send_reply(
                        tx,
                        v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                            batch_id,
                            accepted: false,
                            error_message: format!(
                                "invalid params_json for subtask `{}`: {err}",
                                spec.node_key
                            ),
                            created_task_instance_ids: Vec::new(),
                        }),
                    )
                    .await;
                    return;
                }
            }
        };
        let executor_config = if spec.executor_config_json.trim().is_empty() {
            None
        } else {
            match serde_json::from_str(&spec.executor_config_json) {
                Ok(v) => Some(v),
                Err(err) => {
                    let _ = send_reply(
                        tx,
                        v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                            batch_id,
                            accepted: false,
                            error_message: format!(
                                "invalid executor_config_json for subtask `{}`: {err}",
                                spec.node_key
                            ),
                            created_task_instance_ids: Vec::new(),
                        }),
                    )
                    .await;
                    return;
                }
            }
        };
        subtasks.push(SubtaskSpecInput {
            node_key: spec.node_key,
            params_json,
            executor_config,
            priority: (spec.priority != 0).then_some(spec.priority),
        });
    }

    match storage
        .spawn_subtasks(SpawnSubtasksRequest {
            parent_task_instance_id,
            parent_attempt_id,
            batch_id: batch_id.clone(),
            subtasks,
        })
        .await
    {
        Ok(res) => {
            tracing::info!(
                worker_id = %worker_id,
                parent_task_instance_id = %parent_task_instance_id,
                batch_id = %batch_id,
                count = res.created_task_instance_ids.len(),
                deduplicated = res.deduplicated,
                "spawned dynamic MapReduce subtasks"
            );
            hub.notify_task_ready();
            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                    batch_id,
                    accepted: true,
                    error_message: String::new(),
                    created_task_instance_ids: res
                        .created_task_instance_ids
                        .into_iter()
                        .map(|id| id.to_string())
                        .collect(),
                }),
            )
            .await;
        }
        Err(err) => {
            tracing::warn!(
                worker_id = %worker_id,
                parent_task_instance_id = %parent_task_instance_id,
                batch_id = %batch_id,
                error = %err,
                "failed to spawn MapReduce subtasks"
            );
            let _ = send_reply(
                tx,
                v1::scheduler_message::Payload::SpawnSubtasksAck(v1::SpawnSubtasksAck {
                    batch_id,
                    accepted: false,
                    error_message: err.to_string(),
                    created_task_instance_ids: Vec::new(),
                }),
            )
            .await;
        }
    }
}
