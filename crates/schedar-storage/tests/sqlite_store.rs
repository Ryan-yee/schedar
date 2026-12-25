use chrono::{Duration, Utc};
use schedar_core::{
    ConcurrencyPolicy, DispatchMode, ExecutionStatus, ExecutorType, LogStream, MisfirePolicy,
    ScheduleKind, TaskAttemptStatus, TaskInstanceStatus, WorkerStatus,
};
use schedar_storage::{
    CompleteTaskRequest, CreateJob, CreateNamespace, FireScheduleRequest, FireScheduleResult,
    JobFilter, NewLogChunk, RegisterWorkerRequest, RevokeReason, SqliteStore, Storage,
    StorageBackend, StorageError, UpdateJob, UpsertSchedulerNodeRequest,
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
            scheduled_time: slot_time,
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
            scheduled_time: slot_time,
            new_next_fire_at: Some(next_time),
            disable_job: false,
            traceparent: Some("00-abc".to_string()),
        })
        .await
        .unwrap();
    let (exec1, _task1) = match fired {
        FireScheduleResult::Fired {
            execution,
            task_instance,
        } => (execution, task_instance),
        other => panic!("expected Fired, got {other:?}"),
    };
    assert_eq!(exec1.status, ExecutionStatus::Pending);
    assert_eq!(exec1.traceparent.as_deref(), Some("00-abc"));

    // Forbid concurrency skips the next tick while exec1 is still active.
    let skipped = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: next_time,
            scheduled_time: next_time,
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
            scheduled_time: slot_time,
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
            scheduled_time: slot_time,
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
    let (exec, task) = store
        .trigger_job_manual(job.id, json!({ "k": "v" }), Some("00-trace".to_string()))
        .await
        .unwrap();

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
    let (exec, task) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();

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
