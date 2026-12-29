//! Push-first zero-hop dispatcher for locally connected gRPC workers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use schedar_core::{
    new_id, secret_aad, EnvelopeCiphertext, MasterKeyRing, TaskAttemptStatus,
};
use schedar_proto::v1;
use schedar_storage::{CompleteTaskRequest, DispatchedTaskRecord, Storage};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::hub::ControlHub;

/// Configuration subset used by the Dispatcher.
#[derive(Debug, Clone)]
pub struct DispatcherConfig {
    pub scheduler_id: String,
    pub poll_interval: Duration,
    pub dispatch_ack_timeout_secs: i64,
    pub secret_master_key: Option<Arc<MasterKeyRing>>,
}

/// Runs the push-first dispatcher loop until `shutdown` is cancelled.
pub async fn run_dispatcher_loop(
    storage: Arc<dyn Storage>,
    hub: ControlHub,
    config: DispatcherConfig,
    shutdown: CancellationToken,
) {
    let notify = hub.notify_ready();
    let mut ticker = tokio::time::interval(config.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        scheduler_id = %config.scheduler_id,
        poll_interval_ms = config.poll_interval.as_millis() as u64,
        "dispatcher started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("dispatcher shutting down");
                break;
            }
            _ = notify.notified() => {
                dispatch_round(&*storage, &hub, &config).await;
            }
            _ = ticker.tick() => {
                dispatch_round(&*storage, &hub, &config).await;
            }
        }
    }
}

async fn dispatch_round(storage: &dyn Storage, hub: &ControlHub, config: &DispatcherConfig) {
    let workers = hub.workers();
    let candidates = workers.list_dispatch_candidates().await;
    if candidates.is_empty() {
        return;
    }

    for candidate in candidates {
        let reserved = workers
            .reserve_slots(candidate.worker_id, candidate.available_slots)
            .await;
        if reserved == 0 {
            continue;
        }

        let claimed = match storage
            .claim_ready_tasks_for_worker(
                candidate.worker_id,
                &config.scheduler_id,
                &candidate.worker_group,
                &candidate.executors,
                &candidate.tags,
                reserved as i64,
                config.dispatch_ack_timeout_secs,
            )
            .await
        {
            Ok(records) => records,
            Err(err) => {
                workers.release_slots(candidate.worker_id, reserved).await;
                tracing::warn!(
                    worker_id = %candidate.worker_id,
                    error = %err,
                    "failed to claim ready tasks for worker"
                );
                continue;
            }
        };

        let unused = reserved.saturating_sub(claimed.len() as u32);
        if unused > 0 {
            workers.release_slots(candidate.worker_id, unused).await;
        }

        for record in claimed {
            let ti_id = record.task_instance.id;
            let attempt_id = record.attempt.id;

            workers
                .commit_reserved_attempt(candidate.worker_id, attempt_id)
                .await;

            let resolved_secrets = match resolve_task_secrets(
                storage,
                config.secret_master_key.as_deref(),
                record.task_instance.namespace_id,
                &record.task_instance.secret_refs,
            )
            .await
            {
                Ok(map) => map,
                Err(err_msg) => {
                    tracing::error!(
                        worker_id = %candidate.worker_id,
                        task_instance_id = %ti_id,
                        attempt_id = %attempt_id,
                        error = %err_msg,
                        "failed to resolve task secrets; failing attempt"
                    );
                    workers
                        .release_attempt(candidate.worker_id, attempt_id)
                        .await;
                    let req = CompleteTaskRequest {
                        task_instance_id: ti_id,
                        attempt_id,
                        status: TaskAttemptStatus::Failed,
                        exit_code: None,
                        error_code: Some("SECRET_RESOLUTION_FAILED".to_string()),
                        error_message: Some(err_msg),
                        output_json: None,
                        metrics_json: None,
                        finished_at: Utc::now(),
                        retry_ready_at: None,
                    };
                    match storage.complete_task_attempt(req).await {
                        Ok(Some(res)) => {
                            metrics::counter!(
                                "schedar_task_attempts_total",
                                "status" => TaskAttemptStatus::Failed.as_str()
                            )
                            .increment(1);
                            if res.execution_status.is_terminal() {
                                metrics::counter!(
                                    "schedar_executions_total",
                                    "status" => res.execution_status.as_str()
                                )
                                .increment(1);
                            }
                        }
                        Ok(None) => {}
                        Err(db_err) => {
                            tracing::error!(
                                task_instance_id = %ti_id,
                                attempt_id = %attempt_id,
                                error = %db_err,
                                "failed to persist SECRET_RESOLUTION_FAILED"
                            );
                        }
                    }
                    hub.publish_task_done(attempt_id, TaskAttemptStatus::Failed)
                        .await;
                    continue;
                }
            };

            let ready_at = record.task_instance.ready_at;
            let msg = build_dispatch_message(record, resolved_secrets);
            match workers.push_to_worker(candidate.worker_id, msg).await {
                Ok(()) => {
                    let latency_secs =
                        (Utc::now() - ready_at).num_milliseconds().max(0) as f64 / 1000.0;
                    metrics::histogram!("schedar_dispatch_latency_seconds").record(latency_secs);
                }
                Err(err) => {
                    tracing::warn!(
                        worker_id = %candidate.worker_id,
                        task_instance_id = %ti_id,
                        attempt_id = %attempt_id,
                        error = %err,
                        "failed to push DispatchTask to local worker; rolling back task to ready"
                    );
                    workers
                        .release_attempt(candidate.worker_id, attempt_id)
                        .await;
                    match storage.reject_dispatched_task(ti_id, attempt_id).await {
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
                        Err(db_err) => {
                            tracing::error!(
                                task_instance_id = %ti_id,
                                attempt_id = %attempt_id,
                                error = %db_err,
                                "failed to roll back undelivered task"
                            );
                        }
                    }
                }
            }
        }
    }
}

async fn resolve_task_secrets(
    storage: &dyn Storage,
    master_key: Option<&MasterKeyRing>,
    namespace_id: Uuid,
    secret_refs: &[String],
) -> Result<HashMap<String, String>, String> {
    if secret_refs.is_empty() {
        return Ok(HashMap::new());
    }
    let Some(key) = master_key else {
        return Err(
            "job requires secrets but SCHEDAR_SECRET_MASTER_KEY is not configured".to_string(),
        );
    };

    let records = storage
        .get_secrets_by_names(namespace_id, secret_refs)
        .await
        .map_err(|err| format!("failed to load secrets from storage: {err}"))?;

    let mut by_name = HashMap::with_capacity(records.len());
    for record in records {
        let name = record.metadata.name.clone();
        let aad = secret_aad(namespace_id, &name);
        let enc = EnvelopeCiphertext {
            key_version: record.metadata.key_version,
            encrypted_dek: record.encrypted_dek,
            dek_nonce: record.dek_nonce,
            ciphertext: record.ciphertext,
            data_nonce: record.data_nonce,
        };
        let plaintext = key
            .decrypt(&aad, &enc)
            .map_err(|err| format!("failed to decrypt secret `{name}`: {err}"))?;
        let value = String::from_utf8(plaintext)
            .map_err(|_| format!("secret `{name}` is not valid UTF-8"))?;
        by_name.insert(name, value);
    }

    for required in secret_refs {
        if !by_name.contains_key(required) {
            return Err(format!("secret `{required}` not found in namespace"));
        }
    }

    Ok(by_name)
}

/// Converts a claimed storage record into a `schedar.worker.v1.DispatchTask` envelope.
pub fn build_dispatch_message(
    record: DispatchedTaskRecord,
    resolved_secrets: HashMap<String, String>,
) -> v1::SchedulerMessage {
    let ti = record.task_instance;
    let attempt = record.attempt;

    let dispatch = v1::DispatchTask {
        task_instance_id: ti.id.to_string(),
        execution_id: ti.execution_id.to_string(),
        attempt_id: attempt.id.to_string(),
        attempt_no: attempt.attempt_no.max(1) as u32,
        namespace: record.namespace_name,
        node_key: ti.node_key,
        task_role: v1::TaskRole::from(ti.task_role) as i32,
        shard_index: ti.shard_index.max(0) as u32,
        shard_total: ti.shard_total.max(1) as u32,
        executor_type: v1::ExecutorType::from(ti.executor_type) as i32,
        executor_config_json: serde_json::to_string(&ti.executor_config)
            .unwrap_or_else(|_| "{}".to_string()),
        params_json: serde_json::to_string(&ti.params_json).unwrap_or_else(|_| "{}".to_string()),
        resolved_secrets,
        timeout_ms: ti.timeout_ms,
        traceparent: record.traceparent.unwrap_or_default(),
        idempotency_key: record.idempotency_key,
    };

    v1::SchedulerMessage {
        message_id: new_id().to_string(),
        timestamp_ms: Utc::now().timestamp_millis(),
        payload: Some(v1::scheduler_message::Payload::DispatchTask(dispatch)),
    }
}
