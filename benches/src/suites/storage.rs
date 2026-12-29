//! Storage-layer benchmarks covering manual triggers, schedule claim+fire, and task lifecycle.

use std::time::Instant;

use anyhow::Result;
use chrono::{Duration as ChronoDuration, Utc};
use schedar_core::{
    new_id, ConcurrencyPolicy, DispatchMode, ExecutorType, MisfirePolicy, ScheduleKind,
    TaskAttemptStatus,
};
use schedar_storage::{
    CompleteTaskRequest, CreateJob, FireScheduleRequest, RegisterWorkerRequest, Storage,
};
use serde_json::json;
use uuid::Uuid;

use crate::stats::{BenchResult, LatencySummary};
use crate::suites::{create_bench_namespace, open_bench_storage, ScaleConfig};

fn bench_job_spec(namespace_id: Uuid, name: String, scheduled: bool) -> CreateJob {
    let now = Utc::now();
    CreateJob {
        namespace_id,
        name,
        description: "Benchmark job".to_string(),
        enabled: scheduled,
        schedule_kind: if scheduled {
            ScheduleKind::Cron
        } else {
            ScheduleKind::None
        },
        cron_expr: if scheduled {
            Some("*/5 * * * *".to_string())
        } else {
            None
        },
        timezone: "UTC".to_string(),
        run_at: None,
        next_fire_at: if scheduled {
            Some(now - ChronoDuration::seconds(1))
        } else {
            None
        },
        misfire_policy: MisfirePolicy::FireOnce,
        misfire_grace_ms: 60_000,
        max_misfire_catchup: 10,
        concurrency_policy: ConcurrencyPolicy::Allow,
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo ok" }),
        default_params: json!({}),
        secret_refs: Vec::new(),
        dispatch_mode: DispatchMode::Normal,
        shard_total: 1,
        target_group: "bench".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: 60_000,
        max_attempts: 1,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 10_000,
    }
}

async fn register_bench_worker(storage: &dyn Storage, suffix: &str) -> Result<Uuid> {
    let (worker, _) = storage
        .upsert_worker_register(RegisterWorkerRequest {
            worker_key: format!("bench-worker-{suffix}"),
            worker_group: "bench".to_string(),
            hostname: "bench-host".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            tags: Vec::new(),
            executors: vec![ExecutorType::Shell],
            capabilities: vec!["exec:shell".to_string()],
            version: env!("CARGO_PKG_VERSION").to_string(),
            max_slots: 1_000,
            used_slots: 0,
            connected_scheduler: "bench-sched".to_string(),
            active_attempt_ids: Vec::new(),
            lease_ttl_secs: 60,
        })
        .await?;
    Ok(worker.id)
}

/// Runs storage-layer benchmarks against the provided database URL or a temp SQLite DB.
pub async fn run(
    scale: ScaleConfig,
    database_url: Option<&str>,
) -> Result<(String, Vec<BenchResult>)> {
    let ctx = open_bench_storage(database_url).await?;
    let storage = &*ctx.storage;
    let ns = create_bench_namespace(storage, "storage").await?;
    let mut results = Vec::new();

    // 1. Manual trigger throughput
    let manual_job = storage
        .create_job(bench_job_spec(ns.id, "manual-bench".to_string(), false))
        .await?;
    let mut trigger_samples = Vec::with_capacity(scale.storage_jobs);
    let total_start = Instant::now();
    for _ in 0..scale.storage_jobs {
        let t0 = Instant::now();
        storage
            .trigger_job_manual(manual_job.id, json!({}), None)
            .await?;
        trigger_samples.push(t0.elapsed());
    }
    let elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "storage".to_string(),
        name: "job_trigger_manual".to_string(),
        backend: ctx.backend.clone(),
        unit: "triggers/s".to_string(),
        summary: LatencySummary::from_durations(&trigger_samples, Some(elapsed)),
        notes: None,
    });

    // 2. Schedule claim_due_jobs + fire_job_schedule
    let mut scheduled_ids = Vec::with_capacity(scale.storage_jobs);
    for i in 0..scale.storage_jobs {
        let job = storage
            .create_job(bench_job_spec(ns.id, format!("sched-bench-{i}"), true))
            .await?;
        scheduled_ids.push(job.id);
    }

    let fire_start = Instant::now();
    let mut fired_count = 0usize;
    let mut fire_samples = Vec::with_capacity(scale.storage_jobs);
    loop {
        let claimed = storage
            .claim_due_jobs("bench-sched", 5, 15, 100)
            .await?
            .into_iter()
            .filter(|j| j.namespace_id == ns.id)
            .collect::<Vec<_>>();
        if claimed.is_empty() {
            break;
        }
        for job in claimed {
            let t0 = Instant::now();
            storage
                .fire_job_schedule(FireScheduleRequest {
                    job_id: job.id,
                    expected_next_fire_at: job.next_fire_at,
                    scheduled_times: vec![job.next_fire_at],
                    new_next_fire_at: Some(job.next_fire_at + ChronoDuration::minutes(5)),
                    disable_job: false,
                    traceparent: None,
                })
                .await?;
            fire_samples.push(t0.elapsed());
            fired_count += 1;
        }
    }
    let fire_elapsed = fire_start.elapsed();
    results.push(BenchResult {
        suite: "storage".to_string(),
        name: "schedule_claim_and_fire".to_string(),
        backend: ctx.backend.clone(),
        unit: "fires/s".to_string(),
        summary: LatencySummary::from_durations(&fire_samples, Some(fire_elapsed)),
        notes: Some(format!("{fired_count} jobs")),
    });

    // 3. Task lifecycle: claim_ready_tasks_for_worker -> mark_task_started -> complete_task_attempt
    let suffix = new_id().to_string();
    let worker_id = register_bench_worker(storage, &suffix[..8]).await?;
    let mut lifecycle_samples = Vec::new();
    let lc_start = Instant::now();
    loop {
        let claimed = storage
            .claim_ready_tasks_for_worker(
                worker_id,
                "bench-sched",
                "bench",
                &[ExecutorType::Shell],
                &[],
                64,
                15,
            )
            .await?;
        if claimed.is_empty() {
            break;
        }
        for rec in claimed {
            let t0 = Instant::now();
            let now = Utc::now();
            storage
                .mark_task_started(rec.task_instance.id, rec.attempt.id, now)
                .await?;
            storage
                .complete_task_attempt(CompleteTaskRequest {
                    task_instance_id: rec.task_instance.id,
                    attempt_id: rec.attempt.id,
                    status: TaskAttemptStatus::Succeeded,
                    exit_code: Some(0),
                    error_code: None,
                    error_message: None,
                    output_json: Some(json!({ "ok": true })),
                    metrics_json: None,
                    finished_at: Utc::now(),
                    retry_ready_at: None,
                })
                .await?;
            lifecycle_samples.push(t0.elapsed());
        }
    }
    let lc_elapsed = lc_start.elapsed();
    results.push(BenchResult {
        suite: "storage".to_string(),
        name: "task_claim_start_complete".to_string(),
        backend: ctx.backend.clone(),
        unit: "tasks/s".to_string(),
        summary: LatencySummary::from_durations(&lifecycle_samples, Some(lc_elapsed)),
        notes: Some("claim+start+complete".to_string()),
    });

    Ok((ctx.backend, results))
}
