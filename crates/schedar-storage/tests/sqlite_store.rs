use chrono::{Duration, Utc};
use schedar_core::{
    decrypt_secret, encrypt_secret, generate_api_key, secret_aad, AlertChannelKind,
    AlertDeliveryStatus, AlertEventKind, BackfillOrder, BackfillStatus, ConcurrencyPolicy,
    DagDefinition, DagEdge, DagEdgeCondition, DagNode, DagNodeMode, DagNodePosition, DagUiLayout,
    DispatchMode, DynamicMapConfig, DynamicMapEmptyPolicy, EnvelopeCiphertext, ExecutionStatus,
    ExecutorType, LogStream, MasterKey, MisfirePolicy, RerunMode, Role, ScheduleKind, TargetKind,
    TaskAttemptStatus, TaskInstanceStatus, TaskRole, TriggerKind, WorkerStatus,
    WorkflowTriggerStatus,
};
use schedar_storage::{
    AlertDeliveryFilter, AlertStore, AuditLogFilter, BackfillFilter, BackfillStore,
    CompleteAlertDeliveryRequest, CompleteTaskRequest, CreateAlertChannel, CreateApiKey,
    CreateBackfill, CreateJob, CreateNamespace, CreateWorkflow, CreateWorkflowTrigger,
    ExecutionStore, FireScheduleRequest, FireScheduleResult, FireWorkflowScheduleRequest,
    JobFilter, JobStore, NamespaceStore, NewAuditLog, NewLogChunk, RegisterWorkerRequest,
    RerunExecutionRequest, RevokeReason, SecretStore, SpawnSubtasksRequest, SqliteStore,
    StorageBackend, StorageError, SubtaskSpecInput, TriggerWorkflowRequest, UpdateJob,
    UpdateWorkflow, UpsertSchedulerNodeRequest, UpsertSecret, WorkerStore, WorkflowStore,
};
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

async fn setup_memory_store() -> SqliteStore {
    let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn sample_job(namespace_id: Uuid, name: &str) -> CreateJob {
    CreateJob {
        namespace_id,
        name: name.to_string(),
        description: "sample job".to_string(),
        enabled: true,
        schedule_kind: ScheduleKind::Cron,
        cron_expr: Some("0 * * * *".to_string()),
        timezone: "UTC".to_string(),
        run_at: None,
        next_fire_at: Some(Utc::now() - Duration::seconds(1)),
        misfire_policy: MisfirePolicy::FireOnce,
        misfire_grace_ms: 60_000,
        max_misfire_catchup: 10,
        concurrency_policy: ConcurrencyPolicy::Allow,
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "command": "echo hi" }),
        default_params: json!({ "env": "test" }),
        secret_refs: vec![],
        dispatch_mode: DispatchMode::Normal,
        shard_total: 1,
        target_group: "default".to_string(),
        target_tags: vec!["linux".to_string()],
        priority: 10,
        timeout_ms: 30_000,
        max_attempts: 2,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 60_000,
    }
}

fn sample_worker(worker_key: &str, group: &str, tags: Vec<String>) -> RegisterWorkerRequest {
    RegisterWorkerRequest {
        worker_key: worker_key.to_string(),
        worker_group: group.to_string(),
        hostname: "host-a".to_string(),
        ip_addr: "127.0.0.1".to_string(),
        tags,
        executors: vec![ExecutorType::Shell, ExecutorType::Http],
        capabilities: vec!["log_stream".to_string()],
        version: "0.1.0".to_string(),
        max_slots: 4,
        used_slots: 0,
        connected_scheduler: "sched-1".to_string(),
        active_attempt_ids: vec![],
        lease_ttl_secs: 30,
    }
}

#[tokio::test]
async fn migrations_namespaces_and_job_crud() {
    let store = setup_memory_store().await;
    // Running migrate twice is idempotent.
    store.migrate().await.unwrap();

    let default_ns = store.ensure_default_namespace().await.unwrap();
    let default_ns_again = store.ensure_default_namespace().await.unwrap();
    assert_eq!(default_ns.id, default_ns_again.id);
    assert_eq!(default_ns.name, "default");

    let ops = store
        .create_namespace(CreateNamespace {
            name: "ops".to_string(),
            description: "Operations".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .get_namespace_by_name("ops")
            .await
            .unwrap()
            .unwrap()
            .id,
        ops.id
    );
    assert_eq!(store.list_namespaces().await.unwrap().len(), 2);

    let job = store
        .create_job(sample_job(default_ns.id, "nightly-backup"))
        .await
        .unwrap();
    assert!(matches!(
        store
            .create_job(sample_job(default_ns.id, "nightly-backup"))
            .await,
        Err(StorageError::Conflict(_))
    ));

    let fetched = store.get_job(job.id).await.unwrap().unwrap();
    assert_eq!(fetched.name, "nightly-backup");
    assert_eq!(fetched.target_tags, vec!["linux"]);

    let listed = store
        .list_jobs(JobFilter {
            namespace_id: Some(default_ns.id),
            enabled: Some(true),
            name_contains: Some("backup".to_string()),
            limit: Some(10),
            offset: Some(0),
        })
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);

    let updated = store
        .update_job(
            job.id,
            UpdateJob {
                description: Some("updated".to_string()),
                priority: Some(99),
                max_attempts: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.description, "updated");
    assert_eq!(updated.priority, 99);
    assert_eq!(updated.max_attempts, 3);

    let disabled = store.set_job_enabled(job.id, false, None).await.unwrap();
    assert!(!disabled.enabled);
    assert!(disabled.next_fire_at.is_none());

    assert!(store.delete_job(job.id).await.unwrap());
    assert!(!store.delete_job(job.id).await.unwrap());
    assert!(store.get_job(job.id).await.unwrap().is_none());
}

#[tokio::test]
async fn atomic_schedule_fire_idempotency_and_forbid_concurrency() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let slot_time = Utc::now() - Duration::seconds(5);
    let next_time = Utc::now() + Duration::seconds(60);

    let mut req = sample_job(ns.id, "forbid-job");
    req.concurrency_policy = ConcurrencyPolicy::Forbid;
    req.next_fire_at = Some(slot_time);
    let job = store.create_job(req).await.unwrap();

    let claimed = store.claim_due_jobs("sched-1", 5, 15, 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, job.id);

    // Second claim while lease is valid returns nothing.
    let claimed_again = store.claim_due_jobs("sched-2", 5, 15, 10).await.unwrap();
    assert!(claimed_again.is_empty());

    // Wrong expected_next_fire_at is rejected as stale.
    let stale = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: slot_time + Duration::seconds(1),
            scheduled_times: vec![slot_time],
            new_next_fire_at: Some(next_time),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(stale, FireScheduleResult::StaleNextFireAt));

    // First fire succeeds.
    let fired = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: slot_time,
            scheduled_times: vec![slot_time],
            new_next_fire_at: Some(next_time),
            disable_job: false,
            traceparent: Some("00-abc".to_string()),
        })
        .await
        .unwrap();
    let (exec1, _tasks1) = match fired {
        FireScheduleResult::Fired {
            executions,
            tasks,
            canceled_attempts,
        } => {
            assert!(canceled_attempts.is_empty());
            assert_eq!(executions.len(), 1);
            assert_eq!(tasks.len(), 1);
            (executions[0].clone(), tasks)
        }
        other => panic!("expected Fired, got {other:?}"),
    };
    assert_eq!(exec1.status, ExecutionStatus::Pending);
    assert_eq!(exec1.traceparent.as_deref(), Some("00-abc"));

    // Forbid concurrency skips the next tick while exec1 is still active.
    let skipped = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: next_time,
            scheduled_times: vec![next_time],
            new_next_fire_at: Some(next_time + Duration::seconds(60)),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        skipped,
        FireScheduleResult::SkippedConcurrency { .. }
    ));

    // Duplicate slot idempotency on an `allow` job.
    let mut allow_req = sample_job(ns.id, "allow-job");
    allow_req.concurrency_policy = ConcurrencyPolicy::Allow;
    allow_req.next_fire_at = Some(slot_time);
    let allow_job = store.create_job(allow_req).await.unwrap();

    let first = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: allow_job.id,
            expected_next_fire_at: slot_time,
            scheduled_times: vec![slot_time],
            new_next_fire_at: Some(slot_time),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(first, FireScheduleResult::Fired { .. }));

    let dup = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: allow_job.id,
            expected_next_fire_at: slot_time,
            scheduled_times: vec![slot_time],
            new_next_fire_at: Some(next_time),
            disable_job: true,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(dup, FireScheduleResult::AlreadyFired { .. }));
    // disable_job = true disabled the once-style job and cleared next_fire_at.
    let reloaded = store.get_job(allow_job.id).await.unwrap().unwrap();
    assert!(!reloaded.enabled);
    assert!(reloaded.next_fire_at.is_none());
}

#[tokio::test]
async fn dispatch_claim_reject_rollback_and_fencing() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut job_req = sample_job(ns.id, "fenced-job");
    job_req.target_tags = vec!["gpu".to_string()];
    job_req.max_attempts = 1;
    let job = store.create_job(job_req).await.unwrap();
    let (exec, tasks) = store
        .trigger_job_manual(job.id, json!({ "k": "v" }), Some("00-trace".to_string()))
        .await
        .unwrap();
    let task = tasks[0].clone();

    let (w_no_gpu, _) = store
        .upsert_worker_register(sample_worker("w-cpu", "default", vec!["cpu".to_string()]))
        .await
        .unwrap();
    let (w_gpu1, _) = store
        .upsert_worker_register(sample_worker(
            "w-gpu-1",
            "default",
            vec!["gpu".to_string(), "zone-a".to_string()],
        ))
        .await
        .unwrap();
    let (w_gpu2, _) = store
        .upsert_worker_register(sample_worker("w-gpu-2", "default", vec!["gpu".to_string()]))
        .await
        .unwrap();

    // Worker without required tag cannot claim.
    let none_claimed = store
        .claim_ready_tasks_for_worker(
            w_no_gpu.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["cpu".to_string()],
            2,
            15,
        )
        .await
        .unwrap();
    assert!(none_claimed.is_empty());

    // GPU worker 1 claims the task.
    let claimed1 = store
        .claim_ready_tasks_for_worker(
            w_gpu1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["gpu".to_string(), "zone-a".to_string()],
            2,
            15,
        )
        .await
        .unwrap();
    assert_eq!(claimed1.len(), 1);
    let att1 = &claimed1[0].attempt;
    assert_eq!(claimed1[0].task_instance.attempt_count, 1);
    assert_eq!(claimed1[0].namespace_name, "default");
    assert_eq!(att1.attempt_no, 1);

    // Reject dispatch rolls back to ready WITHOUT burning attempt_count.
    assert!(store
        .reject_dispatched_task(task.id, att1.id)
        .await
        .unwrap());
    // Rejecting again returns false.
    assert!(!store
        .reject_dispatched_task(task.id, att1.id)
        .await
        .unwrap());

    // GPU worker 2 re-claims: attempt_count is still 1 (not 2!), while attempt_no is 2 (unique constraint safe!).
    let claimed2 = store
        .claim_ready_tasks_for_worker(
            w_gpu2.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["gpu".to_string()],
            2,
            15,
        )
        .await
        .unwrap();
    assert_eq!(claimed2.len(), 1);
    let att2 = &claimed2[0].attempt;
    assert_eq!(claimed2[0].task_instance.attempt_count, 1);
    assert_eq!(att2.attempt_no, 2);

    // Stale attempt 1 is fenced out on both start and complete.
    assert!(!store
        .mark_task_started(task.id, att1.id, Utc::now())
        .await
        .unwrap());
    assert!(store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: task.id,
            attempt_id: att1.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: Some(json!({ "stale": true })),
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .is_none());

    // Active attempt 2 starts and succeeds cleanly.
    assert!(store
        .mark_task_started(task.id, att2.id, Utc::now())
        .await
        .unwrap());
    let running_exec = store.get_execution(exec.id).await.unwrap().unwrap();
    assert_eq!(running_exec.status, ExecutionStatus::Running);

    let done = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: task.id,
            attempt_id: att2.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: Some(json!({ "ok": true })),
            metrics_json: Some(json!({ "cpu_ms": 12 })),
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.task_status, TaskInstanceStatus::Succeeded);
    assert_eq!(done.execution_status, ExecutionStatus::Succeeded);

    let detail = store.get_execution_detail(exec.id).await.unwrap().unwrap();
    assert_eq!(detail.tasks.len(), 1);
    assert_eq!(detail.attempts.len(), 2);
    assert_eq!(detail.attempts[0].status, TaskAttemptStatus::Canceled);
    assert_eq!(detail.attempts[1].status, TaskAttemptStatus::Succeeded);
}

#[tokio::test]
async fn heartbeat_adoption_lease_reap_retry_and_cancel() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(sample_job(ns.id, "retry-job"))
        .await
        .unwrap();
    let (exec, tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    let task = tasks[0].clone();

    let (w1, _) = store
        .upsert_worker_register(sample_worker("w-1", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    let claimed = store
        .claim_ready_tasks_for_worker(
            w1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            1,
        )
        .await
        .unwrap();
    let att1 = claimed[0].attempt.id;
    let bogus_att = Uuid::now_v7();

    // Worker reconnect adopts att1 and revokes bogus_att.
    let mut reconnect = sample_worker("w-1", "default", vec!["linux".to_string()]);
    reconnect.active_attempt_ids = vec![att1, bogus_att];
    let (w1_reconnected, revoke_ids) = store.upsert_worker_register(reconnect).await.unwrap();
    assert_eq!(w1_reconnected.id, w1.id);
    assert_eq!(revoke_ids, vec![bogus_att]);

    // Heartbeat renews valid att1 and reports bogus_att as Stale.
    let revoked = store
        .heartbeat_worker(
            w1.id,
            "sched-1",
            1,
            4,
            json!({ "cpu": 0.25 }),
            &[att1, bogus_att],
            30,
        )
        .await
        .unwrap();
    assert_eq!(revoked.len(), 1);
    assert_eq!(revoked[0].attempt_id, bogus_att);
    assert_eq!(revoked[0].reason, RevokeReason::Stale);

    // Expire lease in DB directly to test Lease Reaper deterministically.
    sqlx::query("UPDATE task_instances SET lease_expires_at = ? WHERE id = ?")
        .bind((Utc::now() - Duration::seconds(5)).timestamp_millis())
        .bind(task.id.to_string())
        .execute(store.write_pool())
        .await
        .unwrap();

    let reaped = store.reap_expired_leases(10).await.unwrap();
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].task_status, TaskInstanceStatus::RetryWait);
    assert_eq!(reaped[0].execution_status, ExecutionStatus::Pending);

    // Not due yet because of backoff.
    assert!(store.promote_due_retries(10).await.unwrap().is_empty());

    // Advance ready_at to past and promote.
    sqlx::query("UPDATE task_instances SET ready_at = ? WHERE id = ?")
        .bind((Utc::now() - Duration::seconds(1)).timestamp_millis())
        .bind(task.id.to_string())
        .execute(store.write_pool())
        .await
        .unwrap();
    let promoted = store.promote_due_retries(10).await.unwrap();
    assert_eq!(promoted.len(), 1);
    assert_eq!(promoted[0].task_instance_id, task.id);

    // Re-claim (attempt_count = 2 == max_attempts), then request cancel.
    let claimed2 = store
        .claim_ready_tasks_for_worker(
            w1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    let att2 = claimed2[0].attempt.id;

    let affected = store.request_cancel_execution(exec.id).await.unwrap();
    assert_eq!(affected.len(), 1);
    assert_eq!(affected[0].attempt_id, att2);
    assert_eq!(affected[0].worker_id, Some(w1.id));

    // Heartbeat detects cancel intent.
    let hb_revoked = store
        .heartbeat_worker(w1.id, "sched-1", 1, 4, json!({}), &[att2], 30)
        .await
        .unwrap();
    assert_eq!(hb_revoked.len(), 1);
    assert_eq!(hb_revoked[0].reason, RevokeReason::Canceled);

    // Worker reports Failed after cancel intent; DB converges to Canceled (not RetryWait or Failed).
    let res = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: task.id,
            attempt_id: att2,
            status: TaskAttemptStatus::Failed,
            exit_code: Some(143),
            error_code: None,
            error_message: Some("terminated".to_string()),
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res.task_status, TaskInstanceStatus::Canceled);
    assert_eq!(res.execution_status, ExecutionStatus::Canceled);
}

#[tokio::test]
async fn log_chunks_stats_and_file_backend_factory() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("schedar-test.db");
    let url = format!("sqlite://{}", db_path.display());

    let backend = StorageBackend::connect(&url).await.unwrap();
    backend.migrate().await.unwrap();
    let ns = backend.ensure_default_namespace().await.unwrap();
    let job = backend
        .create_job(sample_job(ns.id, "logs-job"))
        .await
        .unwrap();
    let (exec, _) = backend
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();

    let (worker, _) = backend
        .upsert_worker_register(sample_worker("w-log", "default", vec!["linux".to_string()]))
        .await
        .unwrap();
    let claimed = backend
        .claim_ready_tasks_for_worker(
            worker.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    let attempt_id = claimed[0].attempt.id;

    let now = Utc::now();
    let chunks = vec![
        NewLogChunk {
            seq: 1,
            stream: LogStream::Stdout,
            data: b"hello\n".to_vec(),
            ts: now,
        },
        NewLogChunk {
            seq: 2,
            stream: LogStream::Stderr,
            data: b"warn\n".to_vec(),
            ts: now,
        },
    ];
    let ack1 = backend
        .append_log_chunks(attempt_id, &chunks)
        .await
        .unwrap();
    assert_eq!(ack1, 2);

    // Re-appending seq 2 is idempotent and does not double-count log_bytes.
    let ack2 = backend
        .append_log_chunks(attempt_id, &chunks[1..])
        .await
        .unwrap();
    assert_eq!(ack2, 2);

    let after_1 = backend
        .list_log_chunks(attempt_id, Some(1), 10)
        .await
        .unwrap();
    assert_eq!(after_1.len(), 1);
    assert_eq!(after_1[0].seq, 2);
    assert_eq!(after_1[0].stream, LogStream::Stderr);

    let detail = backend
        .get_execution_detail(exec.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(detail.attempts[0].log_bytes, 11);

    backend
        .upsert_scheduler_node(UpsertSchedulerNodeRequest {
            id: "sched-1".to_string(),
            advertise_addr: "127.0.0.1:50051".to_string(),
            status: WorkerStatus::Online,
            version: "0.1.0".to_string(),
        })
        .await
        .unwrap();

    let stats = backend.get_cluster_stats().await.unwrap();
    assert_eq!(stats.total_jobs, 1);
    assert_eq!(stats.enabled_jobs, 1);
    assert_eq!(stats.pending_executions, 1);
    assert_eq!(stats.running_tasks, 1);
    assert_eq!(stats.online_workers, 1);
    assert_eq!(stats.total_worker_slots, 4);
    assert_eq!(stats.online_schedulers, 1);
}

#[tokio::test]
async fn static_shard_dispatch_expands_and_aggregates_independently() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut job_req = sample_job(ns.id, "shard-job");
    job_req.dispatch_mode = DispatchMode::Shard;
    job_req.shard_total = 3;
    let job = store.create_job(job_req).await.unwrap();

    let (exec, tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 3);
    for (idx, task) in tasks.iter().enumerate() {
        assert_eq!(task.task_role, TaskRole::Shard);
        assert_eq!(task.shard_index, idx as i32);
        assert_eq!(task.shard_total, 3);
        assert!(task.pinned_worker_id.is_none());
        assert_eq!(task.status, TaskInstanceStatus::Ready);
    }

    let (w1, _) = store
        .upsert_worker_register(sample_worker("w-s1", "default", vec!["linux".to_string()]))
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            3,
            30,
        )
        .await
        .unwrap();
    assert_eq!(claimed.len(), 3);

    // Completing shards 0 and 1 keeps execution pending (non-terminal).
    for rec in &claimed[..2] {
        let res = store
            .complete_task_attempt(CompleteTaskRequest {
                task_instance_id: rec.task_instance.id,
                attempt_id: rec.attempt.id,
                status: TaskAttemptStatus::Succeeded,
                exit_code: Some(0),
                error_code: None,
                error_message: None,
                output_json: None,
                metrics_json: None,
                finished_at: Utc::now(),
                retry_ready_at: None,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res.task_status, TaskInstanceStatus::Succeeded);
        assert!(!res.execution_status.is_terminal());
    }

    // Completing shard 2 finishes the execution as succeeded.
    let final_res = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: claimed[2].task_instance.id,
            attempt_id: claimed[2].attempt.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_res.execution_status, ExecutionStatus::Succeeded);
    assert_eq!(
        store.get_execution(exec.id).await.unwrap().unwrap().status,
        ExecutionStatus::Succeeded
    );
}

#[tokio::test]
async fn broadcast_dispatch_pins_matching_workers_and_fails_when_none_match() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut job_req = sample_job(ns.id, "broadcast-job");
    job_req.dispatch_mode = DispatchMode::Broadcast;
    job_req.target_tags = vec!["linux".to_string()];
    let job = store.create_job(job_req).await.unwrap();

    // No online workers -> immediate failed execution with NO_ELIGIBLE_WORKERS.
    let (empty_exec, empty_tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(empty_exec.status, ExecutionStatus::Failed);
    assert_eq!(empty_tasks.len(), 1);
    assert_eq!(empty_tasks[0].task_role, TaskRole::Broadcast);
    assert_eq!(empty_tasks[0].status, TaskInstanceStatus::Failed);
    assert_eq!(
        empty_tasks[0].error_code.as_deref(),
        Some("NO_ELIGIBLE_WORKERS")
    );

    // Register eligible, draining, wrong-tag, and stale workers.
    let (w_ok1, _) = store
        .upsert_worker_register(sample_worker("w-b1", "default", vec!["linux".to_string()]))
        .await
        .unwrap();
    let (w_ok2, _) = store
        .upsert_worker_register(sample_worker(
            "w-b2",
            "default",
            vec!["linux".to_string(), "zone-a".to_string()],
        ))
        .await
        .unwrap();
    let (w_drain, _) = store
        .upsert_worker_register(sample_worker(
            "w-drain",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    store
        .set_worker_status(w_drain.id, WorkerStatus::Draining)
        .await
        .unwrap();
    let (_w_tag, _) = store
        .upsert_worker_register(sample_worker("w-tag", "default", vec!["mac".to_string()]))
        .await
        .unwrap();
    let (w_stale, _) = store
        .upsert_worker_register(sample_worker(
            "w-stale",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    sqlx::query("UPDATE workers SET last_heartbeat_at = ? WHERE id = ?")
        .bind((Utc::now() - Duration::seconds(120)).timestamp_millis())
        .bind(w_stale.id.to_string())
        .execute(store.write_pool())
        .await
        .unwrap();

    let (exec, tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(exec.status, ExecutionStatus::Pending);
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].pinned_worker_id, Some(w_ok1.id));
    assert_eq!(tasks[1].pinned_worker_id, Some(w_ok2.id));
    for task in &tasks {
        assert_eq!(task.task_role, TaskRole::Broadcast);
        assert_eq!(task.shard_total, 2);
    }

    // w_ok1 can only claim its own pinned task, not w_ok2's.
    let c1 = store
        .claim_ready_tasks_for_worker(
            w_ok1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            5,
            30,
        )
        .await
        .unwrap();
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0].task_instance.pinned_worker_id, Some(w_ok1.id));
}

#[tokio::test]
async fn misfire_ignore_and_fire_all_policies() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    let t2 = t0 + Duration::seconds(120);

    let mut ignore_req = sample_job(ns.id, "ignore-job");
    ignore_req.misfire_policy = MisfirePolicy::Ignore;
    ignore_req.next_fire_at = Some(t0);
    let ignore_job = store.create_job(ignore_req).await.unwrap();

    let skipped = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: ignore_job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![],
            new_next_fire_at: Some(t2),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        skipped,
        FireScheduleResult::SkippedMisfire { next_fire_at } if next_fire_at.map(|d| d.timestamp_millis()) == Some(t2.timestamp_millis())
    ));
    assert_eq!(
        store
            .get_job(ignore_job.id)
            .await
            .unwrap()
            .unwrap()
            .next_fire_at
            .map(|d| d.timestamp_millis()),
        Some(t2.timestamp_millis())
    );

    let mut catchup_req = sample_job(ns.id, "catchup-job");
    catchup_req.misfire_policy = MisfirePolicy::FireAll;
    catchup_req.concurrency_policy = ConcurrencyPolicy::Allow;
    catchup_req.next_fire_at = Some(t0);
    let catchup_job = store.create_job(catchup_req).await.unwrap();

    let fired = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: catchup_job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0, t1],
            new_next_fire_at: Some(t2),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    match fired {
        FireScheduleResult::Fired {
            executions, tasks, ..
        } => {
            assert_eq!(executions.len(), 2);
            assert_eq!(tasks.len(), 2);
        }
        other => panic!("expected Fired, got {other:?}"),
    }

    // Re-firing overlapping slots skips duplicates idempotently.
    let fired2 = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: catchup_job.id,
            expected_next_fire_at: t2,
            scheduled_times: vec![t1, t2],
            new_next_fire_at: Some(t2 + Duration::seconds(60)),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    match fired2 {
        FireScheduleResult::Fired { executions, .. } => {
            assert_eq!(executions.len(), 1);
            assert_eq!(
                executions[0].scheduled_time.map(|d| d.timestamp_millis()),
                Some(t2.timestamp_millis())
            );
        }
        other => panic!("expected Fired, got {other:?}"),
    }
}

#[tokio::test]
async fn concurrency_replace_cancels_active_and_fires_latest() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    let t2 = t0 + Duration::seconds(120);

    let mut req = sample_job(ns.id, "replace-job");
    req.concurrency_policy = ConcurrencyPolicy::Replace;
    req.next_fire_at = Some(t0);
    let job = store.create_job(req).await.unwrap();

    let (w1, _) = store
        .upsert_worker_register(sample_worker("w-rep", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    let first = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0],
            new_next_fire_at: Some(t1),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    let exec1_id = match first {
        FireScheduleResult::Fired { executions, .. } => executions[0].id,
        other => panic!("expected Fired, got {other:?}"),
    };

    let claimed = store
        .claim_ready_tasks_for_worker(
            w1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    let att1 = claimed[0].attempt.id;

    let replaced = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: t1,
            scheduled_times: vec![t1, t2],
            new_next_fire_at: Some(t2 + Duration::seconds(60)),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    match replaced {
        FireScheduleResult::Fired {
            executions,
            canceled_attempts,
            ..
        } => {
            assert_eq!(executions.len(), 1);
            assert_eq!(
                executions[0].scheduled_time.map(|d| d.timestamp_millis()),
                Some(t2.timestamp_millis())
            );
            assert_eq!(canceled_attempts.len(), 1);
            assert_eq!(canceled_attempts[0].attempt_id, att1);
            assert_eq!(canceled_attempts[0].worker_id, Some(w1.id));
        }
        other => panic!("expected Fired, got {other:?}"),
    }

    assert_eq!(
        store.get_execution(exec1_id).await.unwrap().unwrap().status,
        ExecutionStatus::Canceling
    );
}

#[tokio::test]
async fn concurrency_queue_promotes_fifo_on_complete_and_cancel() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    let t2 = t0 + Duration::seconds(120);
    let t3 = t0 + Duration::seconds(180);

    let mut req = sample_job(ns.id, "queue-job");
    req.concurrency_policy = ConcurrencyPolicy::Queue;
    req.next_fire_at = Some(t0);
    let job = store.create_job(req).await.unwrap();

    let (w1, _) = store
        .upsert_worker_register(sample_worker("w-q", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    // Fire 3 slots at once: 1st is Ready, 2nd & 3rd are Blocked.
    let fired = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0, t1, t2],
            new_next_fire_at: Some(t3),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    let (execs, tasks) = match fired {
        FireScheduleResult::Fired {
            executions, tasks, ..
        } => (executions, tasks),
        other => panic!("expected Fired, got {other:?}"),
    };
    assert_eq!(execs.len(), 3);
    assert_eq!(tasks[0].status, TaskInstanceStatus::Ready);
    assert_eq!(tasks[1].status, TaskInstanceStatus::Blocked);
    assert_eq!(tasks[2].status, TaskInstanceStatus::Blocked);

    // Only exec[0]'s task is claimable.
    let c1 = store
        .claim_ready_tasks_for_worker(
            w1.id,
            "sched-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            5,
            30,
        )
        .await
        .unwrap();
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0].task_instance.execution_id, execs[0].id);

    // Completing exec[0] promotes exec[1] to Ready while exec[2] remains Blocked.
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: c1[0].task_instance.id,
            attempt_id: c1[0].attempt.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap();

    let d2 = store
        .get_execution_detail(execs[1].id)
        .await
        .unwrap()
        .unwrap();
    let d3 = store
        .get_execution_detail(execs[2].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.tasks[0].status, TaskInstanceStatus::Ready);
    assert_eq!(d3.tasks[0].status, TaskInstanceStatus::Blocked);

    // Canceling exec[1] promotes exec[2] to Ready.
    store.request_cancel_execution(execs[1].id).await.unwrap();
    let d2_after = store
        .get_execution_detail(execs[1].id)
        .await
        .unwrap()
        .unwrap();
    let d3_after = store
        .get_execution_detail(execs[2].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2_after.execution.status, ExecutionStatus::Canceled);
    assert_eq!(d3_after.tasks[0].status, TaskInstanceStatus::Ready);
}

#[tokio::test]
async fn mark_stale_workers_offline_only_affects_expired_heartbeats() {
    let store = setup_memory_store().await;

    let (w_fresh, _) = store
        .upsert_worker_register(sample_worker(
            "w-fresh",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    let (w_stale_online, _) = store
        .upsert_worker_register(sample_worker(
            "w-stale-online",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    let (w_stale_draining, _) = store
        .upsert_worker_register(sample_worker(
            "w-stale-draining",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    let (w_already_offline, _) = store
        .upsert_worker_register(sample_worker(
            "w-already-offline",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    store
        .set_worker_status(w_stale_draining.id, WorkerStatus::Draining)
        .await
        .unwrap();
    store
        .set_worker_status(w_already_offline.id, WorkerStatus::Offline)
        .await
        .unwrap();

    let stale_ts = (Utc::now() - Duration::seconds(120)).timestamp_millis();
    for wid in [w_stale_online.id, w_stale_draining.id, w_already_offline.id] {
        sqlx::query("UPDATE workers SET last_heartbeat_at = ?, used_slots = 3 WHERE id = ?")
            .bind(stale_ts)
            .bind(wid.to_string())
            .execute(store.write_pool())
            .await
            .unwrap();
    }

    let offlined = store.mark_stale_workers_offline(60).await.unwrap();
    assert_eq!(offlined.len(), 2);
    assert!(offlined.contains(&w_stale_online.id));
    assert!(offlined.contains(&w_stale_draining.id));
    assert!(!offlined.contains(&w_fresh.id));
    assert!(!offlined.contains(&w_already_offline.id));

    let workers = store.list_workers().await.unwrap();
    for w in workers {
        if w.id == w_fresh.id {
            assert_eq!(w.status, WorkerStatus::Online);
        } else if w.id == w_stale_online.id || w.id == w_stale_draining.id {
            assert_eq!(w.status, WorkerStatus::Offline);
            assert_eq!(w.used_slots, 0);
        }
    }

    // Running again is a no-op because stale workers are already offline.
    let offlined_again = store.mark_stale_workers_offline(60).await.unwrap();
    assert!(offlined_again.is_empty());
}

#[tokio::test]
async fn secrets_api_keys_and_audit_logs_lifecycle() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let master_key = MasterKey::generate().unwrap();

    // Upsert encrypted secret and decrypt back via get_secrets_by_names.
    let aad = secret_aad(ns.id, "API_SECRET");
    let enc = encrypt_secret(&master_key, 1, &aad, b"top-secret-value").unwrap();
    let meta = store
        .upsert_secret(UpsertSecret {
            namespace_id: ns.id,
            name: "API_SECRET".to_string(),
            description: "external API secret".to_string(),
            key_version: enc.key_version,
            encrypted_dek: enc.encrypted_dek,
            dek_nonce: enc.dek_nonce,
            ciphertext: enc.ciphertext,
            data_nonce: enc.data_nonce,
        })
        .await
        .unwrap();
    assert_eq!(meta.name, "API_SECRET");

    let list = store.list_secrets(Some(ns.id)).await.unwrap();
    assert_eq!(list.len(), 1);
    let recs = store
        .get_secrets_by_names(ns.id, &["API_SECRET".to_string()])
        .await
        .unwrap();
    assert_eq!(recs.len(), 1);
    let plain = decrypt_secret(
        &master_key,
        &aad,
        &EnvelopeCiphertext {
            key_version: recs[0].metadata.key_version,
            encrypted_dek: recs[0].encrypted_dek.clone(),
            dek_nonce: recs[0].dek_nonce.clone(),
            ciphertext: recs[0].ciphertext.clone(),
            data_nonce: recs[0].data_nonce.clone(),
        },
    )
    .unwrap();
    assert_eq!(plain, b"top-secret-value");

    assert!(store.delete_secret(ns.id, "API_SECRET").await.unwrap());
    assert!(!store.delete_secret(ns.id, "API_SECRET").await.unwrap());

    // API keys: create, authenticate, reject expired, revoke.
    let (_tok, prefix, hash) = generate_api_key().unwrap();
    let key = store
        .create_api_key(CreateApiKey {
            name: "ci-bot".to_string(),
            key_prefix: prefix,
            key_hash: hash.clone(),
            role: Role::Operator,
            namespaces: vec![],
            created_by: "bootstrap-admin".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();
    assert!(key.enabled);
    let authed = store.authenticate_api_key(&hash).await.unwrap().unwrap();
    assert_eq!(authed.id, key.id);
    assert!(authed.last_used_at.is_some());

    let (_tok2, prefix2, hash2) = generate_api_key().unwrap();
    store
        .create_api_key(CreateApiKey {
            name: "expired-bot".to_string(),
            key_prefix: prefix2,
            key_hash: hash2.clone(),
            role: Role::Viewer,
            namespaces: vec![],
            created_by: "bootstrap-admin".to_string(),
            expires_at: Some(Utc::now() - Duration::seconds(10)),
        })
        .await
        .unwrap();
    assert!(store.authenticate_api_key(&hash2).await.unwrap().is_none());

    assert!(store.revoke_api_key(key.id).await.unwrap());
    assert!(store.authenticate_api_key(&hash).await.unwrap().is_none());

    // Audit logs.
    store
        .append_audit_log(NewAuditLog {
            namespace_id: Some(ns.id),
            actor: "bootstrap-admin".to_string(),
            role: Role::Admin,
            action: "secret.upsert".to_string(),
            resource_type: "secret".to_string(),
            resource_id: Some(meta.id.to_string()),
            detail_json: json!({ "name": "API_SECRET" }),
        })
        .await
        .unwrap();
    let logs = store
        .list_audit_logs(AuditLogFilter {
            namespace_id: Some(ns.id),
            action: Some("secret.upsert".to_string()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].actor, "bootstrap-admin");
}

#[tokio::test]
async fn alert_channels_outbox_enqueue_and_retry_backoff() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let ch = store
        .create_alert_channel(CreateAlertChannel {
            namespace_id: ns.id,
            name: "ops-webhook".to_string(),
            kind: AlertChannelKind::Webhook,
            enabled: true,
            events: vec![
                AlertEventKind::ExecutionFailed,
                AlertEventKind::RetryExhausted,
            ],
            config_json: json!({ "url": "http://127.0.0.1:9999/hook", "secret": "s3cr3t" }),
            max_retries: 2,
        })
        .await
        .unwrap();

    let mut job_req = sample_job(ns.id, "alert-job");
    job_req.max_attempts = 2;
    let job = store.create_job(job_req).await.unwrap();
    let (_exec, tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();

    let (w, _) = store
        .upsert_worker_register(RegisterWorkerRequest {
            worker_key: "w-alert".to_string(),
            worker_group: "default".to_string(),
            hostname: "localhost".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            tags: vec!["linux".to_string()],
            executors: vec![ExecutorType::Shell],
            capabilities: vec!["exec:shell".to_string()],
            version: "0.2.0".to_string(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s1".to_string(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();

    // Attempt 1 fails -> retry_wait (no alert yet).
    let c1 = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: tasks[0].id,
            attempt_id: c1[0].attempt.id,
            status: TaskAttemptStatus::Failed,
            exit_code: Some(1),
            error_code: Some("ERR".to_string()),
            error_message: Some("first fail".to_string()),
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: Some(Utc::now() - Duration::seconds(1)),
        })
        .await
        .unwrap();
    assert!(store
        .list_alert_deliveries(AlertDeliveryFilter {
            namespace_id: Some(ns.id),
            ..Default::default()
        })
        .await
        .unwrap()
        .is_empty());

    // Promote and fail attempt 2 -> RetryExhausted + ExecutionFailed outbox entries.
    store.promote_due_retries(10).await.unwrap();
    let c2 = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: tasks[0].id,
            attempt_id: c2[0].attempt.id,
            status: TaskAttemptStatus::Failed,
            exit_code: Some(2),
            error_code: Some("ERR".to_string()),
            error_message: Some("final fail".to_string()),
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap();

    let claimed = store.claim_due_alert_deliveries(10, 60).await.unwrap();
    assert_eq!(claimed.len(), 2);
    assert!(claimed
        .iter()
        .any(|c| c.delivery.event_kind == AlertEventKind::RetryExhausted));
    assert!(claimed
        .iter()
        .any(|c| c.delivery.event_kind == AlertEventKind::ExecutionFailed));

    // Fail delivery once -> back to pending; fail twice -> terminal failed.
    let d_id = claimed[0].delivery.id;
    store
        .complete_alert_delivery(CompleteAlertDeliveryRequest {
            delivery_id: d_id,
            succeeded: false,
            http_status: Some(500),
            error_message: Some("boom".to_string()),
        })
        .await
        .unwrap();
    let d2_id = claimed[1].delivery.id;
    store
        .complete_alert_delivery(CompleteAlertDeliveryRequest {
            delivery_id: d2_id,
            succeeded: true,
            http_status: Some(200),
            error_message: None,
        })
        .await
        .unwrap();

    let deliveries = store
        .list_alert_deliveries(AlertDeliveryFilter {
            channel_id: Some(ch.id),
            ..Default::default()
        })
        .await
        .unwrap();
    let retried = deliveries.iter().find(|d| d.id == d_id).unwrap();
    assert_eq!(retried.status, AlertDeliveryStatus::Pending);
    assert_eq!(retried.attempt_count, 1);

    store
        .complete_alert_delivery(CompleteAlertDeliveryRequest {
            delivery_id: d_id,
            succeeded: false,
            http_status: Some(502),
            error_message: Some("still down".to_string()),
        })
        .await
        .unwrap();
    let deliveries = store
        .list_alert_deliveries(AlertDeliveryFilter {
            channel_id: Some(ch.id),
            ..Default::default()
        })
        .await
        .unwrap();
    let exhausted = deliveries.iter().find(|d| d.id == d_id).unwrap();
    assert_eq!(exhausted.status, AlertDeliveryStatus::Failed);
    assert_eq!(exhausted.attempt_count, 2);
}

#[tokio::test]
async fn map_reduce_spawns_idempotently_and_fans_in_reduce() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut job_req = sample_job(ns.id, "mr-job");
    job_req.dispatch_mode = DispatchMode::MapReduce;
    job_req.executor_config = json!({
        "script": "echo map",
        "reduce_config": { "script": "echo reduce" }
    });
    let job = store.create_job(job_req).await.unwrap();
    let (exec, tasks) = store
        .trigger_job_manual(job.id, json!({ "batch": 42 }), None)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_role, TaskRole::MapRoot);
    assert_eq!(tasks[0].node_key, "map_root");

    let (w, _) = store
        .upsert_worker_register(RegisterWorkerRequest {
            worker_key: "w-mr".to_string(),
            worker_group: "default".to_string(),
            hostname: "localhost".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            tags: vec!["linux".to_string()],
            executors: vec![ExecutorType::Shell],
            capabilities: vec!["exec:shell".to_string()],
            version: "0.2.0".to_string(),
            max_slots: 8,
            used_slots: 0,
            connected_scheduler: "s1".to_string(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();

    let root_claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    let root_att = root_claimed[0].attempt.id;

    let spawn_req = SpawnSubtasksRequest {
        parent_task_instance_id: tasks[0].id,
        parent_attempt_id: root_att,
        batch_id: "b1".to_string(),
        subtasks: vec![
            SubtaskSpecInput {
                node_key: "part-0".to_string(),
                params_json: json!({ "v": 10 }),
                executor_config: None,
                priority: None,
            },
            SubtaskSpecInput {
                node_key: "part-1".to_string(),
                params_json: json!({ "v": 20 }),
                executor_config: None,
                priority: None,
            },
        ],
    };
    let s1 = store.spawn_subtasks(spawn_req.clone()).await.unwrap();
    assert_eq!(s1.created_task_instance_ids.len(), 2);
    assert!(!s1.deduplicated);
    let s2 = store.spawn_subtasks(spawn_req).await.unwrap();
    assert!(s2.deduplicated);
    assert_eq!(s2.created_task_instance_ids, s1.created_task_instance_ids);

    // Finish BOTH subtasks BEFORE map_root finishes; reduce must wait for map_root.
    let sub_claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            4,
            30,
        )
        .await
        .unwrap();
    assert_eq!(sub_claimed.len(), 2);
    for (idx, sc) in sub_claimed.iter().enumerate() {
        let r = store
            .complete_task_attempt(CompleteTaskRequest {
                task_instance_id: sc.task_instance.id,
                attempt_id: sc.attempt.id,
                status: TaskAttemptStatus::Succeeded,
                exit_code: Some(0),
                error_code: None,
                error_message: None,
                output_json: Some(json!({ "sum": (idx + 1) * 10 })),
                metrics_json: None,
                finished_at: Utc::now(),
                retry_ready_at: None,
            })
            .await
            .unwrap()
            .unwrap();
        assert!(!r.spawned_reduce);
    }

    // Complete map_root -> triggers reduce fan-in!
    let root_done = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: tasks[0].id,
            attempt_id: root_att,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: Some(json!({ "split": 2 })),
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    assert!(root_done.spawned_reduce);
    assert!(!root_done.execution_status.is_terminal());

    let detail = store.get_execution_detail(exec.id).await.unwrap().unwrap();
    let reduce = detail
        .tasks
        .iter()
        .find(|t| t.task_role == TaskRole::Reduce)
        .expect("reduce task created");
    assert_eq!(reduce.executor_config["script"], "echo reduce");
    assert_eq!(
        reduce.params_json["subtask_results"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(reduce.params_json["map_root_output"]["split"], 2);

    // Complete reduce -> execution succeeds.
    let red_claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    assert_eq!(red_claimed[0].task_instance.id, reduce.id);
    let red_done = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: reduce.id,
            attempt_id: red_claimed[0].attempt.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: Some(json!({ "total": 30 })),
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(red_done.execution_status, ExecutionStatus::Succeeded);
}

fn wf_shell_node(key: &str) -> DagNode {
    DagNode {
        key: key.to_string(),
        label: None,
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo ok" }),
        params_json: json!({}),
        secret_refs: Vec::new(),
        mode: DagNodeMode::Normal,
        shard_total: 1,
        map_config: None,
        target_group: "default".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: 30_000,
        max_attempts: 1,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 10_000,
    }
}

fn sample_workflow(ns_id: Uuid, name: &str, dag: DagDefinition) -> CreateWorkflow {
    CreateWorkflow {
        namespace_id: ns_id,
        name: name.to_string(),
        description: "test workflow".to_string(),
        enabled: true,
        schedule_kind: ScheduleKind::None,
        cron_expr: None,
        timezone: "UTC".to_string(),
        run_at: None,
        next_fire_at: None,
        misfire_policy: MisfirePolicy::FireOnce,
        misfire_grace_ms: 60_000,
        max_misfire_catchup: 10,
        concurrency_policy: ConcurrencyPolicy::Allow,
        dag,
        created_by: "tester".to_string(),
    }
}

async fn claim_and_complete_next(
    store: &SqliteStore,
    worker_id: Uuid,
    status: TaskAttemptStatus,
    output_json: Option<serde_json::Value>,
) -> (
    schedar_storage::DispatchedTaskRecord,
    schedar_storage::CompleteTaskResult,
) {
    let claimed = store
        .claim_ready_tasks_for_worker(
            worker_id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1, "expected 1 ready task to claim");
    let rec = claimed.into_iter().next().unwrap();
    let res = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: rec.task_instance.id,
            attempt_id: rec.attempt.id,
            status,
            exit_code: Some(if status == TaskAttemptStatus::Succeeded {
                0
            } else {
                1
            }),
            error_code: None,
            error_message: if status == TaskAttemptStatus::Failed {
                Some("boom".into())
            } else {
                None
            },
            output_json,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap()
        .unwrap();
    (rec, res)
}

#[tokio::test]
async fn workflow_version_bump_vs_ui_only_update() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let dag = DagDefinition {
        schema_version: 1,
        nodes: vec![wf_shell_node("start")],
        edges: Vec::new(),
        ui: None,
    };
    let created = store
        .create_workflow(sample_workflow(ns.id, "wf-ver", dag.clone()))
        .await
        .unwrap();
    assert_eq!(created.workflow.active_version, 1);
    assert_eq!(created.active_version.version, 1);

    // UI-only layout update keeps version at 1.
    let mut ui_dag = dag.clone();
    let mut positions = std::collections::BTreeMap::new();
    positions.insert("start".to_string(), DagNodePosition { x: 120.0, y: 80.0 });
    ui_dag.ui = Some(DagUiLayout {
        positions,
        viewport: None,
    });
    let ui_updated = store
        .update_workflow(
            created.workflow.id,
            UpdateWorkflow {
                dag: Some(ui_dag),
                updated_by: Some("ui".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ui_updated.workflow.active_version, 1);
    assert_eq!(
        store
            .list_workflow_versions(created.workflow.id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        ui_updated.active_version.dag_json["ui"]["positions"]["start"]["x"],
        120.0
    );

    // Logical DAG change bumps version to 2.
    let mut changed_dag = dag;
    changed_dag.nodes.push(wf_shell_node("finish"));
    changed_dag.edges.push(DagEdge {
        from: "start".into(),
        to: "finish".into(),
        condition: DagEdgeCondition::OnSuccess,
        expr: None,
    });
    let bumped = store
        .update_workflow(
            created.workflow.id,
            UpdateWorkflow {
                dag: Some(changed_dag),
                updated_by: Some("admin".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(bumped.workflow.active_version, 2);
    assert_eq!(bumped.active_version.version, 2);
    let versions = store
        .list_workflow_versions(created.workflow.id)
        .await
        .unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].version, 2);
    assert_eq!(versions[1].version, 1);
}

#[tokio::test]
async fn workflow_diamond_dag_fan_in_and_conditional_skip_cascade() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-wf", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    // 1. Diamond DAG: start -> {left, right} -> join
    let mut join = wf_shell_node("join");
    join.params_json = json!({
        "left": "{{ nodes.left.output.val }}",
        "right": "{{ nodes.right.output.val }}"
    });
    let diamond = DagDefinition {
        schema_version: 1,
        nodes: vec![
            wf_shell_node("start"),
            wf_shell_node("left"),
            wf_shell_node("right"),
            join,
        ],
        edges: vec![
            DagEdge {
                from: "start".into(),
                to: "left".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "start".into(),
                to: "right".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "left".into(),
                to: "join".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "right".into(),
                to: "join".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
        ],
        ui: None,
    };
    let wf = store
        .create_workflow(sample_workflow(ns.id, "wf-diamond", diamond))
        .await
        .unwrap();
    let (exec, tasks) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: wf.workflow.id,
            params_json: json!({}),
            traceparent: None,
        })
        .await
        .unwrap();
    assert_eq!(
        tasks
            .iter()
            .filter(|t| t.status == TaskInstanceStatus::Ready)
            .count(),
        1
    );

    let (r0, c0) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"ok": true})),
    )
    .await;
    assert_eq!(r0.task_instance.node_key, "start");
    assert_eq!(c0.activated_tasks, 2);

    let (r1, c1) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"val": 10})),
    )
    .await;
    assert_eq!(c1.activated_tasks, 0);
    let (r2, c2) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"val": 20})),
    )
    .await;
    assert_ne!(r1.task_instance.node_key, r2.task_instance.node_key);
    assert_eq!(c2.activated_tasks, 1);

    let (r3, c3) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"done": true})),
    )
    .await;
    assert_eq!(r3.task_instance.node_key, "join");
    let expected_left = if r1.task_instance.node_key == "left" {
        10
    } else {
        20
    };
    let expected_right = if r1.task_instance.node_key == "right" {
        10
    } else {
        20
    };
    assert_eq!(r3.task_instance.params_json["left"], expected_left);
    assert_eq!(r3.task_instance.params_json["right"], expected_right);
    assert_eq!(c3.execution_status, ExecutionStatus::Succeeded);
    assert_eq!(
        store.get_execution(exec.id).await.unwrap().unwrap().status,
        ExecutionStatus::Succeeded
    );

    // 2. Conditional on_failure + expr + skipped cascade
    let cond_dag = DagDefinition {
        schema_version: 1,
        nodes: vec![
            wf_shell_node("root"),
            wf_shell_node("branch_true"),
            wf_shell_node("branch_false"),
            wf_shell_node("downstream_false"),
            wf_shell_node("on_fail"),
        ],
        edges: vec![
            DagEdge {
                from: "root".into(),
                to: "branch_true".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: Some("nodes.root.output.score >= 80".into()),
            },
            DagEdge {
                from: "root".into(),
                to: "branch_false".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: Some("nodes.root.output.score < 80".into()),
            },
            DagEdge {
                from: "branch_false".into(),
                to: "downstream_false".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "root".into(),
                to: "on_fail".into(),
                condition: DagEdgeCondition::OnFailure,
                expr: None,
            },
        ],
        ui: None,
    };
    let cond_wf = store
        .create_workflow(sample_workflow(ns.id, "wf-cond", cond_dag))
        .await
        .unwrap();
    let (cond_exec, _) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: cond_wf.workflow.id,
            params_json: json!({}),
            traceparent: None,
        })
        .await
        .unwrap();
    claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"score": 95})),
    )
    .await;
    let detail = store
        .get_execution_detail(cond_exec.id)
        .await
        .unwrap()
        .unwrap();
    let status_of = |key: &str| {
        detail
            .tasks
            .iter()
            .find(|t| t.node_key == key)
            .unwrap()
            .status
    };
    assert_eq!(status_of("branch_true"), TaskInstanceStatus::Ready);
    assert_eq!(status_of("branch_false"), TaskInstanceStatus::Skipped);
    assert_eq!(status_of("downstream_false"), TaskInstanceStatus::Skipped);
    assert_eq!(status_of("on_fail"), TaskInstanceStatus::Skipped);

    let (_, final_res) =
        claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(final_res.execution_status, ExecutionStatus::Succeeded);
}

#[tokio::test]
async fn workflow_dynamic_map_sliding_window_and_empty_skip() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-map", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    let mut map_node = wf_shell_node("process");
    map_node.mode = DagNodeMode::DynamicMap;
    map_node.map_config = Some(DynamicMapConfig {
        map_from: "nodes.list.output.items".into(),
        max_concurrency: 2,
        max_items: 100,
        empty_policy: DynamicMapEmptyPolicy::Skip,
    });
    map_node.params_json = json!({
        "item": "{{ item }}",
        "idx": "{{ item_index }}"
    });

    let mut reduce_node = wf_shell_node("reduce");
    reduce_node.params_json = json!({
        "results": "{{ nodes.process.outputs }}"
    });

    let dag = DagDefinition {
        schema_version: 1,
        nodes: vec![wf_shell_node("list"), map_node, reduce_node],
        edges: vec![
            DagEdge {
                from: "list".into(),
                to: "process".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "process".into(),
                to: "reduce".into(),
                condition: DagEdgeCondition::Always,
                expr: None,
            },
        ],
        ui: None,
    };
    let wf = store
        .create_workflow(sample_workflow(ns.id, "wf-map", dag))
        .await
        .unwrap();

    // Case 1: 4 items with max_concurrency = 2
    let (exec, _) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: wf.workflow.id,
            params_json: json!({}),
            traceparent: None,
        })
        .await
        .unwrap();
    let (_, c_list) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"items": [1, 2, 3, 4]})),
    )
    .await;
    assert_eq!(c_list.activated_tasks, 2);

    let d1 = store.get_execution_detail(exec.id).await.unwrap().unwrap();
    let subtasks: Vec<_> = d1
        .tasks
        .iter()
        .filter(|t| t.task_role == TaskRole::MapSubtask)
        .collect();
    assert_eq!(subtasks.len(), 4);
    assert_eq!(
        subtasks
            .iter()
            .filter(|t| t.status == TaskInstanceStatus::Ready)
            .count(),
        2
    );
    assert_eq!(
        subtasks
            .iter()
            .filter(|t| t.status == TaskInstanceStatus::Blocked)
            .count(),
        2
    );

    // Complete subtasks one by one:
    // #0 promotes #2, #1 promotes #3, #2 promotes none, #3 activates downstream `reduce`.
    let expected_activated = [1, 1, 0, 1];
    for (i, expected) in expected_activated.into_iter().enumerate() {
        let (rec, res) = claim_and_complete_next(
            &store,
            w.id,
            TaskAttemptStatus::Succeeded,
            Some(json!((i + 1) * 10)),
        )
        .await;
        assert_eq!(rec.task_instance.task_role, TaskRole::MapSubtask);
        assert_eq!(res.activated_tasks, expected);
    }

    let (red_rec, red_res) =
        claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(red_rec.task_instance.node_key, "reduce");
    assert_eq!(
        red_rec.task_instance.params_json["results"],
        json!([10, 20, 30, 40])
    );
    assert_eq!(red_res.execution_status, ExecutionStatus::Succeeded);

    // Case 2: empty array with empty_policy = skip -> reduce receives []
    let (empty_exec, _) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: wf.workflow.id,
            params_json: json!({}),
            traceparent: None,
        })
        .await
        .unwrap();
    claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"items": []})),
    )
    .await;
    let empty_detail = store
        .get_execution_detail(empty_exec.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        empty_detail
            .tasks
            .iter()
            .find(|t| t.node_key == "process")
            .unwrap()
            .status,
        TaskInstanceStatus::Skipped
    );
    let (red_empty, red_empty_res) =
        claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(red_empty.task_instance.node_key, "reduce");
    assert_eq!(red_empty.task_instance.params_json["results"], json!([]));
    assert_eq!(red_empty_res.execution_status, ExecutionStatus::Succeeded);
}

#[tokio::test]
async fn workflow_queue_policy_promotes_fifo() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-wfq", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    let t2 = t0 + Duration::seconds(120);

    let dag = DagDefinition {
        schema_version: 1,
        nodes: vec![wf_shell_node("step1"), wf_shell_node("step2")],
        edges: vec![DagEdge {
            from: "step1".into(),
            to: "step2".into(),
            condition: DagEdgeCondition::OnSuccess,
            expr: None,
        }],
        ui: None,
    };
    let mut req = sample_workflow(ns.id, "wf-queue", dag);
    req.schedule_kind = ScheduleKind::Cron;
    req.cron_expr = Some("* * * * *".into());
    req.next_fire_at = Some(t0);
    req.concurrency_policy = ConcurrencyPolicy::Queue;
    let wf = store.create_workflow(req).await.unwrap();

    let fired = store
        .fire_workflow_schedule(FireWorkflowScheduleRequest {
            workflow_id: wf.workflow.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0, t1],
            new_next_fire_at: Some(t2),
            disable_workflow: false,
            traceparent: None,
        })
        .await
        .unwrap();
    let execs = match fired {
        FireScheduleResult::Fired { executions, .. } => executions,
        other => panic!("expected Fired, got {other:?}"),
    };
    assert_eq!(execs.len(), 2);

    // Execution 1 has step1 ready; Execution 2 has both step1 and step2 blocked.
    let d1 = store
        .get_execution_detail(execs[0].id)
        .await
        .unwrap()
        .unwrap();
    let d2 = store
        .get_execution_detail(execs[1].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        d1.tasks
            .iter()
            .find(|t| t.node_key == "step1")
            .unwrap()
            .status,
        TaskInstanceStatus::Ready
    );
    assert!(d2
        .tasks
        .iter()
        .all(|t| t.status == TaskInstanceStatus::Blocked));

    // Finish Execution 1 -> Execution 2's step1 becomes Ready (step2 stays Blocked).
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    let d2_mid = store
        .get_execution_detail(execs[1].id)
        .await
        .unwrap()
        .unwrap();
    assert!(d2_mid
        .tasks
        .iter()
        .all(|t| t.status == TaskInstanceStatus::Blocked));
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;

    let d2_after = store
        .get_execution_detail(execs[1].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        d2_after
            .tasks
            .iter()
            .find(|t| t.node_key == "step1")
            .unwrap()
            .status,
        TaskInstanceStatus::Ready
    );
    assert_eq!(
        d2_after
            .tasks
            .iter()
            .find(|t| t.node_key == "step2")
            .unwrap()
            .status,
        TaskInstanceStatus::Blocked
    );
}

#[tokio::test]
async fn workflow_rerun_from_failed_and_from_nodes_and_job_rerun() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker(
            "w-rerun",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    // Workflow: a -> b -> c
    let mut b_node = wf_shell_node("b");
    b_node.params_json = json!({ "from_a": "{{ nodes.a.output.val }}" });
    let mut c_node = wf_shell_node("c");
    c_node.params_json = json!({ "from_b": "{{ nodes.b.output.doubled }}" });
    let wf = store
        .create_workflow(sample_workflow(
            ns.id,
            "wf-rerun",
            DagDefinition {
                schema_version: 1,
                nodes: vec![wf_shell_node("a"), b_node, c_node],
                edges: vec![
                    DagEdge {
                        from: "a".into(),
                        to: "b".into(),
                        condition: DagEdgeCondition::OnSuccess,
                        expr: None,
                    },
                    DagEdge {
                        from: "b".into(),
                        to: "c".into(),
                        condition: DagEdgeCondition::OnSuccess,
                        expr: None,
                    },
                ],
                ui: None,
            },
        ))
        .await
        .unwrap();

    let (exec1, _) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: wf.workflow.id,
            params_json: json!({ "env": "prod" }),
            traceparent: None,
        })
        .await
        .unwrap();
    let (rec_a, _) = claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"val": 7})),
    )
    .await;
    assert_eq!(rec_a.task_instance.node_key, "a");
    let (rec_b, res_b) =
        claim_and_complete_next(&store, w.id, TaskAttemptStatus::Failed, None).await;
    assert_eq!(rec_b.task_instance.node_key, "b");
    assert_eq!(res_b.execution_status, ExecutionStatus::Failed);

    // Rerun from_failed: node `a` is reused with its succeeded attempt ID, `b` starts Ready, `c` stays Blocked.
    let (rerun1, rerun_tasks) = store
        .rerun_execution(RerunExecutionRequest {
            execution_id: exec1.id,
            mode: RerunMode::FromFailed,
            nodes: Vec::new(),
            params_override: None,
            traceparent: None,
        })
        .await
        .unwrap();
    assert_eq!(rerun1.trigger_kind, TriggerKind::Rerun);
    assert_eq!(rerun1.parent_execution_id, Some(exec1.id));
    let task_a = rerun_tasks.iter().find(|t| t.node_key == "a").unwrap();
    let task_b = rerun_tasks.iter().find(|t| t.node_key == "b").unwrap();
    let task_c = rerun_tasks.iter().find(|t| t.node_key == "c").unwrap();
    assert_eq!(task_a.status, TaskInstanceStatus::Succeeded);
    assert_eq!(task_a.reused_from_attempt_id, Some(rec_a.attempt.id));
    assert_eq!(task_b.status, TaskInstanceStatus::Ready);
    assert_eq!(task_b.params_json["from_a"], 7);
    assert_eq!(task_c.status, TaskInstanceStatus::Blocked);

    // Complete b and c -> rerun1 succeeds.
    claim_and_complete_next(
        &store,
        w.id,
        TaskAttemptStatus::Succeeded,
        Some(json!({"doubled": 14})),
    )
    .await;
    let (rec_c, res_c) =
        claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(rec_c.task_instance.params_json["from_b"], 14);
    assert_eq!(res_c.execution_status, ExecutionStatus::Succeeded);

    // Rerun from_nodes=["b"]: reuses `a`, reruns `b` and downstream `c`.
    let (rerun2, r2_tasks) = store
        .rerun_execution(RerunExecutionRequest {
            execution_id: rerun1.id,
            mode: RerunMode::FromNodes,
            nodes: vec!["b".into()],
            params_override: Some(json!({"extra": true})),
            traceparent: None,
        })
        .await
        .unwrap();
    assert_eq!(rerun2.params_json["env"], "prod");
    assert_eq!(rerun2.params_json["extra"], true);
    assert_eq!(
        r2_tasks.iter().find(|t| t.node_key == "a").unwrap().status,
        TaskInstanceStatus::Succeeded
    );
    assert_eq!(
        r2_tasks.iter().find(|t| t.node_key == "b").unwrap().status,
        TaskInstanceStatus::Ready
    );
    assert_eq!(
        r2_tasks.iter().find(|t| t.node_key == "c").unwrap().status,
        TaskInstanceStatus::Blocked
    );

    // Single job rerun
    let mut job_req = sample_job(ns.id, "job-rerun");
    job_req.max_attempts = 1;
    let job = store.create_job(job_req).await.unwrap();
    let (jexec, _) = store
        .trigger_job_manual(job.id, json!({"k": 1}), None)
        .await
        .unwrap();
    // Claim & fail job so it is terminal.
    let jc = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            5,
            30,
        )
        .await
        .unwrap();
    let jt = jc
        .into_iter()
        .find(|r| r.task_instance.execution_id == jexec.id)
        .unwrap();
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: jt.task_instance.id,
            attempt_id: jt.attempt.id,
            status: TaskAttemptStatus::Failed,
            exit_code: Some(1),
            error_code: None,
            error_message: Some("err".into()),
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap();
    let (jrerun, _) = store
        .rerun_execution(RerunExecutionRequest {
            execution_id: jexec.id,
            mode: RerunMode::FromFailed,
            nodes: Vec::new(),
            params_override: Some(json!({"k": 2})),
            traceparent: None,
        })
        .await
        .unwrap();
    assert_eq!(jrerun.trigger_kind, TriggerKind::Rerun);
    assert_eq!(jrerun.parent_execution_id, Some(jexec.id));
    assert_eq!(jrerun.params_json["k"], 2);
}

#[tokio::test]
async fn backfill_sliding_window_skip_existing_and_cancel() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-bf", "default", vec!["linux".to_string()]))
        .await
        .unwrap();

    let job = store.create_job(sample_job(ns.id, "bf-job")).await.unwrap();
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-06-15T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t1 = t0 + Duration::minutes(5);
    let t2 = t0 + Duration::minutes(10);

    // Pre-create slot t0 via schedule fire so reprocess_existing=false skips it.
    store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: job.next_fire_at.unwrap(),
            scheduled_times: vec![t0],
            new_next_fire_at: Some(t2 + Duration::minutes(5)),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    // Finish pre-existing task so only backfill tasks remain in queue.
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;

    let bf = store
        .create_backfill(CreateBackfill {
            namespace_id: ns.id,
            target_kind: TargetKind::Job,
            target_id: job.id,
            start_time: t0,
            end_time: t2,
            order_dir: BackfillOrder::Asc,
            max_active_runs: 1,
            reprocess_existing: false,
            params_override: json!({ "backfill": true }),
            slots: vec![t0, t1, t2],
            created_by: "tester".into(),
        })
        .await
        .unwrap();
    assert_eq!(bf.total_slots, 3);

    // First advance skips t0 and fires only t1 (max_active_runs=1).
    let spawned1 = store.advance_active_backfills(10).await.unwrap();
    assert_eq!(spawned1, 1);
    let bf1 = store.get_backfill(bf.id).await.unwrap().unwrap();
    assert_eq!(bf1.skipped_slots, 1);
    assert_eq!(bf1.next_slot_index, 2);
    assert_eq!(bf1.status, BackfillStatus::Running);

    // Advancing while t1 is still active spawns nothing.
    assert_eq!(store.advance_active_backfills(10).await.unwrap(), 0);

    // Complete t1 -> next advance spawns t2.
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(store.advance_active_backfills(10).await.unwrap(), 1);
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;

    // Next advance sees 0 active and all slots done -> completed.
    assert_eq!(store.advance_active_backfills(10).await.unwrap(), 0);
    let bf_done = store.get_backfill(bf.id).await.unwrap().unwrap();
    assert_eq!(bf_done.status, BackfillStatus::Completed);
    assert_eq!(bf_done.completed_slots, 2);
    assert_eq!(bf_done.skipped_slots, 1);

    // Cancel flow on a pending backfill.
    let bf2 = store
        .create_backfill(CreateBackfill {
            namespace_id: ns.id,
            target_kind: TargetKind::Job,
            target_id: job.id,
            start_time: t0,
            end_time: t2,
            order_dir: BackfillOrder::Desc,
            max_active_runs: 1,
            reprocess_existing: true,
            params_override: json!({}),
            slots: vec![t0, t1, t2],
            created_by: "tester".into(),
        })
        .await
        .unwrap();
    let canceled = store.cancel_backfill(bf2.id).await.unwrap().unwrap();
    assert_eq!(canceled.status, BackfillStatus::Canceled);
    assert_eq!(
        store
            .list_backfills(BackfillFilter::default())
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn task_progress_fencing_and_clamping() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker(
            "w-prog",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    let job = store
        .create_job(sample_job(ns.id, "prog-job"))
        .await
        .unwrap();
    let (exec, _) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[ExecutorType::Shell],
            &["linux".to_string()],
            1,
            30,
        )
        .await
        .unwrap();
    let tid = claimed[0].task_instance.id;
    let att = claimed[0].attempt.id;

    // Stale attempt ID is fenced out.
    assert!(!store
        .update_task_progress(tid, Uuid::now_v7(), 50, "nope")
        .await
        .unwrap());
    // Active attempt succeeds and clamps > 100 to 100.
    assert!(store
        .update_task_progress(tid, att, 150, "almost done")
        .await
        .unwrap());
    let detail = store.get_execution_detail(exec.id).await.unwrap().unwrap();
    assert_eq!(detail.tasks[0].progress_percent, 100);
    assert_eq!(detail.tasks[0].progress_message, "almost done");
}

#[tokio::test]
async fn cross_workflow_trigger_fires_on_terminal_status() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker(
            "w-trig",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    let src_job = store
        .create_job(sample_job(ns.id, "src-job"))
        .await
        .unwrap();
    let dst_wf = store
        .create_workflow(sample_workflow(
            ns.id,
            "dst-wf",
            DagDefinition {
                schema_version: 1,
                nodes: vec![wf_shell_node("downstream")],
                edges: Vec::new(),
                ui: None,
            },
        ))
        .await
        .unwrap();

    store
        .create_workflow_trigger(CreateWorkflowTrigger {
            namespace_id: ns.id,
            name: "chain-src-to-dst".into(),
            source_kind: TargetKind::Job,
            source_id: src_job.id,
            on_status: WorkflowTriggerStatus::Succeeded,
            target_workflow_id: dst_wf.workflow.id,
            enabled: true,
        })
        .await
        .unwrap();

    store
        .trigger_job_manual(src_job.id, json!({}), None)
        .await
        .unwrap();
    let (_, res) = claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    assert_eq!(res.execution_status, ExecutionStatus::Succeeded);
    assert_eq!(res.activated_tasks, 1);

    let wf_execs = store
        .list_executions(schedar_storage::ExecutionFilter {
            target_kind: Some(TargetKind::Workflow),
            target_id: Some(dst_wf.workflow.id),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(wf_execs.len(), 1);
    assert_eq!(wf_execs[0].trigger_kind, TriggerKind::Api);
}

#[tokio::test]
async fn purge_expired_history_deletes_old_terminal_rows_only() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-gc", "default", vec!["linux".to_string()]))
        .await
        .unwrap();
    let job = store.create_job(sample_job(ns.id, "gc-job")).await.unwrap();

    let (old_exec, _) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    claim_and_complete_next(&store, w.id, TaskAttemptStatus::Succeeded, None).await;
    let (active_exec, _) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();

    let old_ms = (Utc::now() - Duration::days(40)).timestamp_millis();
    sqlx::query("UPDATE executions SET finished_at = ?, updated_at = ? WHERE id = ?")
        .bind(old_ms)
        .bind(old_ms)
        .bind(old_exec.id.to_string())
        .execute(store.write_pool())
        .await
        .unwrap();
    sqlx::query("UPDATE executions SET updated_at = ? WHERE id = ?")
        .bind(old_ms)
        .bind(active_exec.id.to_string())
        .execute(store.write_pool())
        .await
        .unwrap();

    let cutoff = Utc::now() - Duration::days(30);
    let stats = store.purge_expired_history(cutoff, 100).await.unwrap();
    assert_eq!(stats.deleted_executions, 1);
    assert!(store.get_execution(old_exec.id).await.unwrap().is_none());
    assert!(store.get_execution(active_exec.id).await.unwrap().is_some());
}

#[tokio::test]
async fn sdk_handler_capability_routing() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut worker_a = sample_worker("w-sdk-a", "default", vec![]);
    worker_a.executors = vec![ExecutorType::Sdk];
    worker_a.capabilities = vec!["exec:sdk".into(), "handler:billing.sync".into()];
    let (wa, _) = store.upsert_worker_register(worker_a).await.unwrap();

    let mut worker_b = sample_worker("w-sdk-b", "default", vec![]);
    worker_b.executors = vec![ExecutorType::Sdk];
    worker_b.capabilities = vec!["exec:sdk".into(), "handler:reports.daily".into()];
    let (wb, _) = store.upsert_worker_register(worker_b).await.unwrap();

    let mut job_a = sample_job(ns.id, "sdk-billing");
    job_a.executor_type = ExecutorType::Sdk;
    job_a.executor_config = json!({ "handler": "billing.sync" });
    job_a.target_tags = vec![];
    let job_a = store.create_job(job_a).await.unwrap();

    let mut job_b = sample_job(ns.id, "sdk-reports");
    job_b.executor_type = ExecutorType::Sdk;
    job_b.executor_config = json!({ "handler": "reports.daily" });
    job_b.target_tags = vec![];
    let job_b = store.create_job(job_b).await.unwrap();

    store
        .trigger_job_manual(job_a.id, json!({}), None)
        .await
        .unwrap();
    store
        .trigger_job_manual(job_b.id, json!({}), None)
        .await
        .unwrap();

    // Worker A claims only billing.sync, never reports.daily.
    let claimed_a = store
        .claim_ready_tasks_for_worker(wa.id, "s1", "default", &[ExecutorType::Sdk], &[], 5, 30)
        .await
        .unwrap();
    assert_eq!(claimed_a.len(), 1);
    assert_eq!(
        claimed_a[0].task_instance.executor_config["handler"],
        "billing.sync"
    );

    // Worker B claims reports.daily.
    let claimed_b = store
        .claim_ready_tasks_for_worker(wb.id, "s1", "default", &[ExecutorType::Sdk], &[], 5, 30)
        .await
        .unwrap();
    assert_eq!(claimed_b.len(), 1);
    assert_eq!(
        claimed_b[0].task_instance.executor_config["handler"],
        "reports.daily"
    );
}

#[tokio::test]
async fn api_key_namespace_scopes_and_secret_key_rotation_storage() {
    let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();

    // Scoped API key persists normalized sorted namespace list.
    let (_tok, prefix, hash) = generate_api_key().unwrap();
    let key = store
        .create_api_key(CreateApiKey {
            name: "team-a-op".to_string(),
            key_prefix: prefix,
            key_hash: hash.clone(),
            role: Role::Operator,
            namespaces: vec!["team-b".into(), "team-a".into(), "team-a".into()],
            created_by: "bootstrap-admin".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();
    assert_eq!(key.namespaces, vec!["team-a", "team-b"]);
    let authed = store.authenticate_api_key(&hash).await.unwrap().unwrap();
    assert_eq!(authed.namespaces, vec!["team-a", "team-b"]);

    // Wildcard normalizes to empty (global).
    let (_tok2, prefix2, hash2) = generate_api_key().unwrap();
    let global_key = store
        .create_api_key(CreateApiKey {
            name: "global-key".to_string(),
            key_prefix: prefix2,
            key_hash: hash2,
            role: Role::Admin,
            namespaces: vec!["team-a".into(), "*".into()],
            created_by: "bootstrap-admin".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();
    assert!(global_key.namespaces.is_empty());

    // Secret key rotation cursor listing & optimistic-concurrency guard.
    let k1 = MasterKey::generate().unwrap();
    let k2 = MasterKey::generate().unwrap();
    let aad1 = secret_aad(ns.id, "S1");
    let enc1 = encrypt_secret(&k1, 1, &aad1, b"val-1").unwrap();
    let s1 = store
        .upsert_secret(UpsertSecret {
            namespace_id: ns.id,
            name: "S1".into(),
            description: String::new(),
            key_version: enc1.key_version,
            encrypted_dek: enc1.encrypted_dek,
            dek_nonce: enc1.dek_nonce,
            ciphertext: enc1.ciphertext,
            data_nonce: enc1.data_nonce,
        })
        .await
        .unwrap();

    let pending = store.list_secrets_for_rotation(2, None, 10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].metadata.id, s1.id);
    assert!(store
        .list_secrets_for_rotation(2, Some(s1.id), 10)
        .await
        .unwrap()
        .is_empty());

    let new_enc = encrypt_secret(&k2, 2, &aad1, b"val-1").unwrap();
    // Stale expected_key_version must not update.
    assert!(!store
        .rotate_secret_ciphertext(schedar_storage::RotateSecretCiphertext {
            secret_id: s1.id,
            expected_key_version: 99,
            new_key_version: 2,
            encrypted_dek: new_enc.encrypted_dek.clone(),
            dek_nonce: new_enc.dek_nonce.clone(),
            ciphertext: new_enc.ciphertext.clone(),
            data_nonce: new_enc.data_nonce.clone(),
        })
        .await
        .unwrap());
    // Matching expected_key_version succeeds.
    assert!(store
        .rotate_secret_ciphertext(schedar_storage::RotateSecretCiphertext {
            secret_id: s1.id,
            expected_key_version: 1,
            new_key_version: 2,
            encrypted_dek: new_enc.encrypted_dek,
            dek_nonce: new_enc.dek_nonce,
            ciphertext: new_enc.ciphertext,
            data_nonce: new_enc.data_nonce,
        })
        .await
        .unwrap());
    assert!(store
        .list_secrets_for_rotation(2, None, 10)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn update_webhook_trigger_preserves_token_and_hash() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let job_a = store
        .create_job(sample_job(ns.id, "wh-job-a"))
        .await
        .unwrap();
    let job_b = store
        .create_job(sample_job(ns.id, "wh-job-b"))
        .await
        .unwrap();

    let created = store
        .create_webhook_trigger(schedar_storage::CreateWebhookTrigger {
            namespace_id: ns.id,
            name: "deploy-hook".into(),
            target_kind: TargetKind::Job,
            target_id: job_a.id,
            token_prefix: "swh_abc1".into(),
            token_hash: "hash-deploy-hook-1".into(),
            signing_secret: Some("orig-secret".into()),
            enabled: true,
        })
        .await
        .unwrap();

    // Updating target and preserving secret keeps token_prefix/token_hash intact.
    let updated = store
        .update_webhook_trigger(
            created.id,
            schedar_storage::UpdateWebhookTrigger {
                target_id: Some(job_b.id),
                signing_secret: None,
                enabled: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.id, created.id);
    assert_eq!(updated.target_id, job_b.id);
    assert_eq!(updated.token_prefix, "swh_abc1");
    assert!(updated.has_signing_secret);

    let looked_up = store
        .lookup_webhook_trigger_by_hash("hash-deploy-hook-1")
        .await
        .unwrap()
        .expect("token hash lookup must still succeed after update");
    assert_eq!(looked_up.trigger.target_id, job_b.id);
    assert_eq!(looked_up.signing_secret.as_deref(), Some("orig-secret"));

    // Updating signing_secret rotates secret; clearing sets None.
    let rotated = store
        .update_webhook_trigger(
            created.id,
            schedar_storage::UpdateWebhookTrigger {
                signing_secret: Some(Some("new-secret".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(rotated.has_signing_secret);
    let rec = store
        .lookup_webhook_trigger_by_hash("hash-deploy-hook-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec.signing_secret.as_deref(), Some("new-secret"));

    let cleared = store
        .update_webhook_trigger(
            created.id,
            schedar_storage::UpdateWebhookTrigger {
                signing_secret: Some(None),
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!cleared.has_signing_secret);
    assert!(!cleared.enabled);
    assert!(store
        .lookup_webhook_trigger_by_hash("hash-deploy-hook-1")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn update_workflow_trigger_in_place_and_conflict() {
    let store = setup_memory_store().await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let job_a = store
        .create_job(sample_job(ns.id, "wt-job-a"))
        .await
        .unwrap();
    let job_b = store
        .create_job(sample_job(ns.id, "wt-job-b"))
        .await
        .unwrap();
    let wf_detail = store
        .create_workflow(schedar_storage::CreateWorkflow {
            namespace_id: ns.id,
            name: "wt-target-wf".into(),
            description: "".into(),
            enabled: true,
            schedule_kind: ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 100,
            concurrency_policy: ConcurrencyPolicy::Allow,
            dag: schedar_core::DagDefinition {
                schema_version: 1,
                nodes: vec![schedar_core::DagNode {
                    key: "step1".into(),
                    label: None,
                    executor_type: ExecutorType::Shell,
                    executor_config: serde_json::json!({"cmd": "echo ok"}),
                    params_json: serde_json::json!({}),
                    secret_refs: vec![],
                    mode: schedar_core::DagNodeMode::Normal,
                    shard_total: 1,
                    map_config: None,
                    target_group: "default".into(),
                    target_tags: vec![],
                    priority: 0,
                    timeout_ms: 30_000,
                    max_attempts: 1,
                    retry_backoff_ms: 1000,
                    retry_backoff_factor: 2.0,
                    retry_max_backoff_ms: 10_000,
                }],
                edges: vec![],
                ui: None,
            },
            created_by: "test".into(),
        })
        .await
        .unwrap();

    let t1 = store
        .create_workflow_trigger(schedar_storage::CreateWorkflowTrigger {
            namespace_id: ns.id,
            name: "chain-1".into(),
            source_kind: TargetKind::Job,
            source_id: job_a.id,
            on_status: schedar_core::WorkflowTriggerStatus::Succeeded,
            target_workflow_id: wf_detail.workflow.id,
            enabled: true,
        })
        .await
        .unwrap();
    let t2 = store
        .create_workflow_trigger(schedar_storage::CreateWorkflowTrigger {
            namespace_id: ns.id,
            name: "chain-2".into(),
            source_kind: TargetKind::Job,
            source_id: job_a.id,
            on_status: schedar_core::WorkflowTriggerStatus::Failed,
            target_workflow_id: wf_detail.workflow.id,
            enabled: true,
        })
        .await
        .unwrap();

    let updated = store
        .update_workflow_trigger(
            t1.id,
            schedar_storage::UpdateWorkflowTrigger {
                source_id: Some(job_b.id),
                on_status: Some(schedar_core::WorkflowTriggerStatus::Any),
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.source_id, job_b.id);
    assert_eq!(updated.on_status, schedar_core::WorkflowTriggerStatus::Any);
    assert!(!updated.enabled);

    // Renaming to an existing name returns Conflict.
    let err = store
        .update_workflow_trigger(
            t2.id,
            schedar_storage::UpdateWorkflowTrigger {
                name: Some("chain-1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::Conflict(_)));
}
