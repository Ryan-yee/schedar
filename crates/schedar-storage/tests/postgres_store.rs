//! PostgreSQL storage integration test suite.
//!
//! Runs when `SCHEDAR_TEST_POSTGRES_URL` is set (e.g. in CI with a `postgres:16-alpine` service).
//! Tests skip cleanly when the variable is unset so local `cargo test --workspace` stays green.

use std::time::Duration as StdDuration;

use chrono::{Duration, Utc};
use schedar_core::{
    decrypt_secret, encrypt_secret, generate_api_key, secret_aad, BackfillOrder, BackfillStatus,
    ConcurrencyPolicy, DagDefinition, DagEdge, DagEdgeCondition, DagNode, DagNodeMode,
    DispatchMode, DynamicMapConfig, DynamicMapEmptyPolicy, EnvelopeCiphertext, ExecutionStatus,
    ExecutorType, LogStream, MasterKey, MisfirePolicy, RerunMode, Role, ScheduleKind, TargetKind,
    TaskAttemptStatus, TaskInstanceStatus, TaskRole, TriggerKind, WorkerStatus,
    WorkflowTriggerStatus,
};
use schedar_storage::{
    AuditLogFilter, BackfillStore, CancelNotifyReason, CompleteTaskRequest, CreateApiKey,
    CreateBackfill, CreateJob, CreateNamespace, CreateWorkflow, CreateWorkflowTrigger,
    ExecutionStore, FireScheduleRequest, FireScheduleResult, JobFilter, JobStore, NamespaceStore,
    NewAuditLog, NewLogChunk, PostgresStore, RegisterWorkerRequest, RerunExecutionRequest,
    RevokeReason, SecretStore, StorageEvent, TriggerWorkflowRequest, UpdateJob,
    UpsertSchedulerNodeRequest, UpsertSecret, WorkerStore, WorkflowStore,
};
use serde_json::json;
use tokio::sync::Mutex;
use uuid::Uuid;

static PG_TEST_LOCK: Mutex<()> = Mutex::const_new(());

fn pg_url() -> Option<String> {
    std::env::var("SCHEDAR_TEST_POSTGRES_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn setup_postgres_store(url: &str) -> PostgresStore {
    let store = PostgresStore::connect(url).await.unwrap();
    store.migrate().await.unwrap();
    sqlx::query(
        "TRUNCATE TABLE workflow_triggers, webhook_triggers, alert_deliveries, alert_channels, audit_logs, api_keys, secrets, task_log_chunks, task_attempts, task_instances, executions, backfills, workflow_versions, workflows, jobs, workers, scheduler_nodes, namespaces CASCADE",
    )
    .execute(store.pool())
    .await
    .unwrap();
    store
}

fn sample_job(namespace_id: Uuid, name: &str) -> CreateJob {
    CreateJob {
        namespace_id,
        name: name.to_string(),
        description: "pg sample job".to_string(),
        enabled: true,
        schedule_kind: ScheduleKind::Cron,
        cron_expr: Some("0 * * * *".to_string()),
        timezone: "UTC".to_string(),
        run_at: None,
        next_fire_at: Some(Utc::now()),
        misfire_policy: MisfirePolicy::FireOnce,
        misfire_grace_ms: 60_000,
        max_misfire_catchup: 10,
        concurrency_policy: ConcurrencyPolicy::Allow,
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo pg" }),
        default_params: json!({}),
        secret_refs: vec![],
        dispatch_mode: DispatchMode::Normal,
        shard_total: 1,
        target_group: "default".to_string(),
        target_tags: vec!["linux".to_string()],
        priority: 0,
        timeout_ms: 60_000,
        max_attempts: 2,
        retry_backoff_ms: 1000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 60_000,
    }
}

fn sample_worker(key: &str, group: &str, tags: Vec<String>) -> RegisterWorkerRequest {
    RegisterWorkerRequest {
        worker_key: key.to_string(),
        worker_group: group.to_string(),
        hostname: "pg-host".to_string(),
        ip_addr: "127.0.0.1".to_string(),
        tags,
        executors: vec![ExecutorType::Shell, ExecutorType::Http],
        capabilities: vec!["exec:shell".to_string()],
        version: "0.2.0".to_string(),
        max_slots: 4,
        used_slots: 0,
        connected_scheduler: "sched-pg-1".to_string(),
        active_attempt_ids: vec![],
        lease_ttl_secs: 30,
    }
}

#[tokio::test]
async fn pg_migrations_namespaces_and_job_crud() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;

    let ns = store.ensure_default_namespace().await.unwrap();
    assert_eq!(ns.name, "default");

    let custom_ns = store
        .create_namespace(CreateNamespace {
            name: "analytics".to_string(),
            description: "analytics ns".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(store.list_namespaces().await.unwrap().len(), 2);

    let job = store
        .create_job(sample_job(custom_ns.id, "daily-etl"))
        .await
        .unwrap();
    assert_eq!(
        store
            .list_jobs(JobFilter {
                namespace_id: Some(custom_ns.id),
                ..Default::default()
            })
            .await
            .unwrap()
            .len(),
        1
    );

    let updated = store
        .update_job(
            job.id,
            UpdateJob {
                description: Some("updated etl".to_string()),
                dispatch_mode: Some(DispatchMode::Shard),
                shard_total: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.description, "updated etl");
    assert_eq!(updated.dispatch_mode, DispatchMode::Shard);
    assert_eq!(updated.shard_total, 3);

    assert!(store.delete_job(job.id).await.unwrap());
    assert!(store.get_job(job.id).await.unwrap().is_none());
}

#[tokio::test]
async fn pg_schedule_fire_misfire_and_concurrency_policies() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w1, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-q",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    let t2 = t0 + Duration::seconds(120);
    let t3 = t0 + Duration::seconds(180);

    // 1. Forbid concurrency + idempotent duplicate slot
    let mut forbid_req = sample_job(ns.id, "pg-forbid");
    forbid_req.concurrency_policy = ConcurrencyPolicy::Forbid;
    forbid_req.next_fire_at = Some(t0);
    let forbid_job = store.create_job(forbid_req).await.unwrap();

    let claimed = store.claim_due_jobs("sched-1", 5, 15, 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(store
        .claim_due_jobs("sched-2", 5, 15, 10)
        .await
        .unwrap()
        .is_empty());

    let fired = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: forbid_job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0],
            new_next_fire_at: Some(t1),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(fired, FireScheduleResult::Fired { .. }));

    let skipped = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: forbid_job.id,
            expected_next_fire_at: t1,
            scheduled_times: vec![t1],
            new_next_fire_at: Some(t2),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        skipped,
        FireScheduleResult::SkippedConcurrency { .. }
    ));
    let forbid_claimed = store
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
    assert_eq!(forbid_claimed.len(), 1);
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: forbid_claimed[0].task_instance.id,
            attempt_id: forbid_claimed[0].attempt.id,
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

    // 2. Ignore misfire
    let mut ignore_req = sample_job(ns.id, "pg-ignore");
    ignore_req.misfire_policy = MisfirePolicy::Ignore;
    ignore_req.next_fire_at = Some(t0);
    let ignore_job = store.create_job(ignore_req).await.unwrap();
    let ign = store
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
    assert!(matches!(ign, FireScheduleResult::SkippedMisfire { .. }));

    // 3. Queue FIFO promotion
    let mut queue_req = sample_job(ns.id, "pg-queue");
    queue_req.concurrency_policy = ConcurrencyPolicy::Queue;
    queue_req.next_fire_at = Some(t0);
    let queue_job = store.create_job(queue_req).await.unwrap();
    let q_fired = store
        .fire_job_schedule(FireScheduleRequest {
            job_id: queue_job.id,
            expected_next_fire_at: t0,
            scheduled_times: vec![t0, t1, t2],
            new_next_fire_at: Some(t3),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();
    let (execs, tasks) = match q_fired {
        FireScheduleResult::Fired {
            executions, tasks, ..
        } => (executions, tasks),
        other => panic!("expected Fired, got {other:?}"),
    };
    assert_eq!(execs.len(), 3);
    assert_eq!(tasks[0].status, TaskInstanceStatus::Ready);
    assert_eq!(tasks[1].status, TaskInstanceStatus::Blocked);
    assert_eq!(tasks[2].status, TaskInstanceStatus::Blocked);

    let claimed = store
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
    assert_eq!(claimed.len(), 1);
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: claimed[0].task_instance.id,
            attempt_id: claimed[0].attempt.id,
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
}

#[tokio::test]
async fn pg_shard_broadcast_and_stale_worker_offline() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();

    // Shard
    let mut shard_req = sample_job(ns.id, "pg-shard");
    shard_req.dispatch_mode = DispatchMode::Shard;
    shard_req.shard_total = 3;
    let shard_job = store.create_job(shard_req).await.unwrap();
    let (_sexec, stasks) = store
        .trigger_job_manual(shard_job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(stasks.len(), 3);
    assert!(stasks.iter().all(|t| t.task_role == TaskRole::Shard));

    // Broadcast with 0 workers fails immediately
    let mut bc_req = sample_job(ns.id, "pg-broadcast");
    bc_req.dispatch_mode = DispatchMode::Broadcast;
    let bc_job = store.create_job(bc_req).await.unwrap();
    let (empty_exec, empty_tasks) = store
        .trigger_job_manual(bc_job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(empty_exec.status, ExecutionStatus::Failed);
    assert_eq!(
        empty_tasks[0].error_code.as_deref(),
        Some("NO_ELIGIBLE_WORKERS")
    );

    // Register fresh + stale workers
    let (w_fresh, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-fresh",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    let (w_stale, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-stale",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();
    sqlx::query("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '120 seconds', used_slots = 2 WHERE id = $1")
        .bind(w_stale.id)
        .execute(store.pool())
        .await
        .unwrap();

    let (_bc_exec, bc_tasks) = store
        .trigger_job_manual(bc_job.id, json!({}), None)
        .await
        .unwrap();
    assert_eq!(bc_tasks.len(), 1);
    assert_eq!(bc_tasks[0].pinned_worker_id, Some(w_fresh.id));

    let offlined = store.mark_stale_workers_offline(60).await.unwrap();
    assert_eq!(offlined, vec![w_stale.id]);
    let workers = store.list_workers().await.unwrap();
    let stale_after = workers.into_iter().find(|w| w.id == w_stale.id).unwrap();
    assert_eq!(stale_after.status, WorkerStatus::Offline);
    assert_eq!(stale_after.used_slots, 0);
}

#[tokio::test]
async fn pg_dispatch_fencing_lease_reap_retry_and_logs() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(sample_job(ns.id, "pg-lifecycle"))
        .await
        .unwrap();
    let (_exec, tasks) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    let task_id = tasks[0].id;

    let (w1, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-1",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    let claimed1 = store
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
    let att1 = claimed1[0].attempt.id;

    assert!(store.reject_dispatched_task(task_id, att1).await.unwrap());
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
    assert_ne!(att1, att2);
    assert!(store
        .mark_task_started(task_id, att2, Utc::now())
        .await
        .unwrap());

    // Heartbeat with bogus attempt returns Stale revoke.
    let bogus = Uuid::now_v7();
    let revoked = store
        .heartbeat_worker(w1.id, "sched-1", 1, 4, json!({}), &[att2, bogus], 30)
        .await
        .unwrap();
    assert_eq!(revoked.len(), 1);
    assert_eq!(revoked[0].reason, RevokeReason::Stale);

    // Log chunks are idempotent.
    let now = Utc::now();
    let chunks = vec![
        NewLogChunk {
            seq: 1,
            stream: LogStream::Stdout,
            data: b"pg line 1\n".to_vec(),
            ts: now,
        },
        NewLogChunk {
            seq: 2,
            stream: LogStream::Stderr,
            data: b"pg line 2\n".to_vec(),
            ts: now,
        },
    ];
    assert_eq!(store.append_log_chunks(att2, &chunks).await.unwrap(), 2);
    assert_eq!(
        store.append_log_chunks(att2, &chunks[1..]).await.unwrap(),
        2
    );

    // Lease reap moves task to retry_wait, then promote moves back to ready.
    sqlx::query(
        "UPDATE task_instances SET lease_expires_at = NOW() - INTERVAL '5 seconds' WHERE id = $1",
    )
    .bind(task_id)
    .execute(store.pool())
    .await
    .unwrap();
    let reaped = store.reap_expired_leases(10).await.unwrap();
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].task_status, TaskInstanceStatus::RetryWait);

    sqlx::query("UPDATE task_instances SET ready_at = NOW() - INTERVAL '1 second' WHERE id = $1")
        .bind(task_id)
        .execute(store.pool())
        .await
        .unwrap();
    let promoted = store.promote_due_retries(10).await.unwrap();
    assert_eq!(promoted.len(), 1);

    store
        .upsert_scheduler_node(UpsertSchedulerNodeRequest {
            id: "sched-pg-1".to_string(),
            advertise_addr: "127.0.0.1:50051".to_string(),
            status: WorkerStatus::Online,
            version: "0.2.0".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(
        store.get_cluster_stats().await.unwrap().online_schedulers,
        1
    );
}

#[tokio::test]
async fn pg_listen_notify_delivers_task_ready_and_cancel_events() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();

    let mut rx = store.subscribe_events().await.unwrap().unwrap();

    let mut job_req = sample_job(ns.id, "pg-notify");
    job_req.concurrency_policy = ConcurrencyPolicy::Replace;
    let t0 = Utc::now();
    let t1 = t0 + Duration::seconds(60);
    job_req.next_fire_at = Some(t0);
    let job = store.create_job(job_req).await.unwrap();

    let (w1, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-n",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    // Manual trigger emits TaskReady.
    let (exec1, _) = store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    let ev = tokio::time::timeout(StdDuration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev,
        StorageEvent::TaskReady {
            target_group: "default".to_string()
        }
    );

    let claimed1 = store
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
    let att1 = claimed1[0].attempt.id;

    // User cancel emits CancelTask(UserCanceled).
    store.request_cancel_execution(exec1.id).await.unwrap();
    let cancel_ev = tokio::time::timeout(StdDuration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cancel_ev,
        StorageEvent::CancelTask {
            worker_id: Some(w1.id),
            task_instance_id: claimed1[0].task_instance.id,
            attempt_id: att1,
            reason: CancelNotifyReason::UserCanceled,
        }
    );

    // Replace policy emits CancelTask(ConcurrencyReplaced) and TaskReady.
    store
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
    let _ = tokio::time::timeout(StdDuration::from_secs(3), rx.recv())
        .await
        .unwrap();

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

    store
        .fire_job_schedule(FireScheduleRequest {
            job_id: job.id,
            expected_next_fire_at: t1,
            scheduled_times: vec![t1],
            new_next_fire_at: Some(t1 + Duration::seconds(60)),
            disable_job: false,
            traceparent: None,
        })
        .await
        .unwrap();

    let mut saw_replace = false;
    let mut saw_ready = false;
    for _ in 0..2 {
        let ev = tokio::time::timeout(StdDuration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match ev {
            StorageEvent::CancelTask {
                worker_id,
                attempt_id,
                reason,
                ..
            } if worker_id == Some(w1.id)
                && attempt_id == att2
                && reason == CancelNotifyReason::ConcurrencyReplaced =>
            {
                saw_replace = true;
            }
            StorageEvent::TaskReady { target_group } if target_group == "default" => {
                saw_ready = true;
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert!(saw_replace && saw_ready);
}

#[tokio::test]
async fn pg_secrets_api_keys_and_audit_logs_lifecycle() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let master_key = MasterKey::generate().unwrap();

    let aad = secret_aad(ns.id, "PG_SECRET");
    let enc = encrypt_secret(&master_key, 1, &aad, b"pg-secret-value").unwrap();
    let meta = store
        .upsert_secret(UpsertSecret {
            namespace_id: ns.id,
            name: "PG_SECRET".to_string(),
            description: "pg secret".to_string(),
            key_version: enc.key_version,
            encrypted_dek: enc.encrypted_dek,
            dek_nonce: enc.dek_nonce,
            ciphertext: enc.ciphertext,
            data_nonce: enc.data_nonce,
        })
        .await
        .unwrap();
    let recs = store
        .get_secrets_by_names(ns.id, &["PG_SECRET".to_string()])
        .await
        .unwrap();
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
    assert_eq!(plain, b"pg-secret-value");
    assert!(store.delete_secret(ns.id, "PG_SECRET").await.unwrap());

    let (_tok, prefix, hash) = generate_api_key().unwrap();
    let key = store
        .create_api_key(CreateApiKey {
            name: "pg-operator".to_string(),
            key_prefix: prefix,
            key_hash: hash.clone(),
            role: Role::Operator,
            namespaces: vec![],
            created_by: "bootstrap-admin".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();
    assert!(store.authenticate_api_key(&hash).await.unwrap().is_some());
    assert!(store.revoke_api_key(key.id).await.unwrap());
    assert!(store.authenticate_api_key(&hash).await.unwrap().is_none());

    store
        .append_audit_log(NewAuditLog {
            namespace_id: Some(ns.id),
            actor: "bootstrap-admin".to_string(),
            role: Role::Admin,
            action: "secret.upsert".to_string(),
            resource_type: "secret".to_string(),
            resource_id: Some(meta.id.to_string()),
            detail_json: json!({ "name": "PG_SECRET" }),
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
}

#[tokio::test]
async fn pg_workflow_dag_fan_in_and_dynamic_map() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-wf",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    let node = |key: &str| DagNode {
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
    };

    let mut map_node = node("double");
    map_node.mode = DagNodeMode::DynamicMap;
    map_node.map_config = Some(DynamicMapConfig {
        map_from: "nodes.src.output.items".into(),
        max_concurrency: 2,
        max_items: 100,
        empty_policy: DynamicMapEmptyPolicy::Skip,
    });
    map_node.params_json = json!({ "item": "{{ item }}" });

    let mut reduce = node("sum");
    reduce.params_json = json!({ "outputs": "{{ nodes.double.outputs }}" });

    let wf = store
        .create_workflow(CreateWorkflow {
            namespace_id: ns.id,
            name: "pg-wf-map".into(),
            description: "pg dynamic map".into(),
            enabled: true,
            schedule_kind: ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: ConcurrencyPolicy::Allow,
            dag: DagDefinition {
                schema_version: 1,
                nodes: vec![node("src"), map_node, reduce],
                edges: vec![
                    DagEdge {
                        from: "src".into(),
                        to: "double".into(),
                        condition: DagEdgeCondition::OnSuccess,
                        expr: None,
                    },
                    DagEdge {
                        from: "double".into(),
                        to: "sum".into(),
                        condition: DagEdgeCondition::OnSuccess,
                        expr: None,
                    },
                ],
                ui: None,
            },
            created_by: "tester".into(),
        })
        .await
        .unwrap();

    let (exec, _) = store
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: wf.workflow.id,
            params_json: json!({}),
            traceparent: None,
        })
        .await
        .unwrap();

    let c0 = store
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
            task_instance_id: c0[0].task_instance.id,
            attempt_id: c0[0].attempt.id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: Some(json!({ "items": [2, 3, 4] })),
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap();

    for i in 0..3 {
        let c = store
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
        assert_eq!(c[0].task_instance.task_role, TaskRole::MapSubtask);
        store
            .complete_task_attempt(CompleteTaskRequest {
                task_instance_id: c[0].task_instance.id,
                attempt_id: c[0].attempt.id,
                status: TaskAttemptStatus::Succeeded,
                exit_code: Some(0),
                error_code: None,
                error_message: None,
                output_json: Some(json!((i + 2) * 2)),
                metrics_json: None,
                finished_at: Utc::now(),
                retry_ready_at: None,
            })
            .await
            .unwrap();
    }

    let c_red = store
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
    assert_eq!(c_red[0].task_instance.node_key, "sum");
    assert_eq!(
        c_red[0].task_instance.params_json["outputs"],
        json!([4, 6, 8])
    );
    let done = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: c_red[0].task_instance.id,
            attempt_id: c_red[0].attempt.id,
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
    assert_eq!(done.execution_status, ExecutionStatus::Succeeded);
    assert_eq!(
        store.get_execution(exec.id).await.unwrap().unwrap().status,
        ExecutionStatus::Succeeded
    );
}

#[tokio::test]
async fn pg_v03_s2_rerun_backfill_progress_triggers_and_gc() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let ns = store.ensure_default_namespace().await.unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker(
            "w-pg-s2",
            "default",
            vec!["linux".to_string()],
        ))
        .await
        .unwrap();

    let src_job = store
        .create_job(sample_job(ns.id, "pg-s2-job"))
        .await
        .unwrap();
    let dst_wf = store
        .create_workflow(CreateWorkflow {
            namespace_id: ns.id,
            name: "pg-s2-wf".into(),
            description: "downstream".into(),
            enabled: true,
            schedule_kind: ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: ConcurrencyPolicy::Allow,
            dag: DagDefinition {
                schema_version: 1,
                nodes: vec![DagNode {
                    key: "step1".into(),
                    label: None,
                    executor_type: ExecutorType::Shell,
                    executor_config: json!({ "script": "echo ok" }),
                    params_json: json!({}),
                    secret_refs: Vec::new(),
                    mode: DagNodeMode::Normal,
                    shard_total: 1,
                    map_config: None,
                    target_group: "default".into(),
                    target_tags: Vec::new(),
                    priority: 0,
                    timeout_ms: 30_000,
                    max_attempts: 1,
                    retry_backoff_ms: 1_000,
                    retry_backoff_factor: 2.0,
                    retry_max_backoff_ms: 10_000,
                }],
                edges: Vec::new(),
                ui: None,
            },
            created_by: "tester".into(),
        })
        .await
        .unwrap();

    store
        .create_workflow_trigger(CreateWorkflowTrigger {
            namespace_id: ns.id,
            name: "pg-chain".into(),
            source_kind: TargetKind::Job,
            source_id: src_job.id,
            on_status: WorkflowTriggerStatus::Succeeded,
            target_workflow_id: dst_wf.workflow.id,
            enabled: true,
        })
        .await
        .unwrap();

    let (exec, _) = store
        .trigger_job_manual(src_job.id, json!({}), None)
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
    assert!(store
        .update_task_progress(
            claimed[0].task_instance.id,
            claimed[0].attempt.id,
            65,
            "halfway"
        )
        .await
        .unwrap());
    let done = store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: claimed[0].task_instance.id,
            attempt_id: claimed[0].attempt.id,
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
    assert_eq!(done.activated_tasks, 1);

    let (rerun, _) = store
        .rerun_execution(RerunExecutionRequest {
            execution_id: exec.id,
            mode: RerunMode::FromFailed,
            nodes: Vec::new(),
            params_override: None,
            traceparent: None,
        })
        .await
        .unwrap();
    assert_eq!(rerun.trigger_kind, TriggerKind::Rerun);

    let t0 = Utc::now();
    let bf = store
        .create_backfill(CreateBackfill {
            namespace_id: ns.id,
            target_kind: TargetKind::Job,
            target_id: src_job.id,
            start_time: t0,
            end_time: t0,
            order_dir: BackfillOrder::Asc,
            max_active_runs: 1,
            reprocess_existing: false,
            params_override: json!({}),
            slots: vec![t0],
            created_by: "tester".into(),
        })
        .await
        .unwrap();
    assert_eq!(store.advance_active_backfills(10).await.unwrap(), 1);
    assert_eq!(
        store.get_backfill(bf.id).await.unwrap().unwrap().status,
        BackfillStatus::Running
    );

    sqlx::query("UPDATE executions SET finished_at = NOW() - INTERVAL '40 days', updated_at = NOW() - INTERVAL '40 days' WHERE id = $1")
        .bind(exec.id)
        .execute(store.pool())
        .await
        .unwrap();
    let gc = store
        .purge_expired_history(Utc::now() - Duration::days(30), 100)
        .await
        .unwrap();
    assert_eq!(gc.deleted_executions, 1);
    assert!(store.get_execution(exec.id).await.unwrap().is_none());
    assert_eq!(
        store
            .get_execution(rerun.id)
            .await
            .unwrap()
            .unwrap()
            .parent_execution_id,
        None
    );
}

#[tokio::test]
async fn pg_log_append_and_attempt_done_emit_notify_events() {
    let Some(url) = pg_url() else {
        return;
    };
    let _guard = PG_TEST_LOCK.lock().await;
    let store = setup_postgres_store(&url).await;
    let mut rx = store.subscribe_events().await.unwrap().unwrap();

    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(sample_job(ns.id, "pg-sse-notify"))
        .await
        .unwrap();
    let (w, _) = store
        .upsert_worker_register(sample_worker("w-pg-sse", "default", vec!["linux".into()]))
        .await
        .unwrap();
    store
        .trigger_job_manual(job.id, json!({}), None)
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "sched-pg-1",
            "default",
            &[ExecutorType::Shell],
            &["linux".into()],
            1,
            30,
        )
        .await
        .unwrap();
    let ti_id = claimed[0].task_instance.id;
    let attempt_id = claimed[0].attempt.id;

    // Small batch should arrive inline.
    store
        .append_log_chunks(
            attempt_id,
            &[NewLogChunk {
                seq: 1,
                stream: LogStream::Stdout,
                data: b"hello cross-node\n".to_vec(),
                ts: Utc::now(),
            }],
        )
        .await
        .unwrap();

    let mut saw_inline = false;
    while let Ok(Some(ev)) = tokio::time::timeout(StdDuration::from_secs(2), rx.recv()).await {
        if let StorageEvent::LogAppended {
            attempt_id: got,
            min_seq,
            max_seq,
            chunks,
        } = ev
        {
            assert_eq!(got, attempt_id);
            assert_eq!(min_seq, 1);
            assert_eq!(max_seq, 1);
            let items = chunks.expect("small batch should be inline");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].data, b"hello cross-node\n".to_vec());
            saw_inline = true;
            break;
        }
    }
    assert!(saw_inline, "expected inline LogAppended event");

    // Large batch (>8KB) should fall back to pointer-only notification.
    store
        .append_log_chunks(
            attempt_id,
            &[NewLogChunk {
                seq: 2,
                stream: LogStream::Stdout,
                data: vec![b'z'; 9_000],
                ts: Utc::now(),
            }],
        )
        .await
        .unwrap();

    let mut saw_pointer = false;
    while let Ok(Some(ev)) = tokio::time::timeout(StdDuration::from_secs(2), rx.recv()).await {
        if let StorageEvent::LogAppended {
            attempt_id: got,
            min_seq,
            max_seq,
            chunks,
        } = ev
        {
            assert_eq!(got, attempt_id);
            assert_eq!(min_seq, 2);
            assert_eq!(max_seq, 2);
            assert!(chunks.is_none(), "large batch must be pointer-only");
            saw_pointer = true;
            break;
        }
    }
    assert!(saw_pointer, "expected pointer-only LogAppended event");

    // Completion should emit AttemptDone.
    store
        .complete_task_attempt(CompleteTaskRequest {
            task_instance_id: ti_id,
            attempt_id,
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

    let mut saw_done = false;
    while let Ok(Some(ev)) = tokio::time::timeout(StdDuration::from_secs(2), rx.recv()).await {
        if let StorageEvent::AttemptDone {
            attempt_id: got,
            status,
        } = ev
        {
            assert_eq!(got, attempt_id);
            assert_eq!(status, TaskAttemptStatus::Succeeded);
            saw_done = true;
            break;
        }
    }
    assert!(saw_done, "expected AttemptDone event");
}
