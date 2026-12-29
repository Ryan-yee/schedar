//! End-to-end benchmarks running a real in-process `SchedulerService`, gRPC server,
//! and `schedar-sdk` worker over loopback TCP to measure trigger lag and dispatch latency.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use chrono::{Duration as ChronoDuration, Utc};
use futures::stream::Stream;
use schedar_core::{
    new_id, ConcurrencyPolicy, DispatchMode, ExecutionStatus, ExecutorType, MisfirePolicy,
    ScheduleKind,
};
use schedar_scheduler::{SchedulerConfig, SchedulerService};
use schedar_sdk::WorkerBuilder;
use schedar_storage::{CreateJob, Storage};
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server as TonicServer;
use uuid::Uuid;

use crate::stats::{BenchResult, LatencySummary};
use crate::suites::{create_bench_namespace, open_bench_storage, ScaleConfig};

struct TcpListenerStream {
    inner: TcpListener,
}

impl Stream for TcpListenerStream {
    type Item = io::Result<TcpStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.poll_accept(cx) {
            Poll::Ready(Ok((stream, _addr))) => Poll::Ready(Some(Ok(stream))),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Pending => Poll::Pending,
        }
    }
}

async fn wait_for_worker_online(storage: &dyn Storage, worker_key: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if storage
            .list_workers()
            .await?
            .iter()
            .any(|w| w.worker_key == worker_key)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    bail!("timed out waiting for benchmark SDK worker `{worker_key}` to register")
}

async fn wait_for_executions(
    storage: &dyn Storage,
    execution_ids: &[Uuid],
    timeout: Duration,
) -> Result<(Vec<Duration>, Vec<Duration>, Vec<Duration>)> {
    let deadline = Instant::now() + timeout;
    loop {
        let mut all_done = true;
        let mut trigger_lags = Vec::with_capacity(execution_ids.len());
        let mut dispatch_latencies = Vec::with_capacity(execution_ids.len());
        let mut roundtrip_latencies = Vec::with_capacity(execution_ids.len());

        for &exec_id in execution_ids {
            let Some(detail) = storage.get_execution_detail(exec_id).await? else {
                all_done = false;
                break;
            };
            if !detail.execution.status.is_terminal() {
                all_done = false;
                break;
            }
            if detail.execution.status != ExecutionStatus::Succeeded {
                bail!(
                    "benchmark execution `{exec_id}` ended with unexpected status {:?}",
                    detail.execution.status
                );
            }
            if let Some(sched) = detail.execution.scheduled_time {
                let lag_ms = (detail.execution.created_at - sched)
                    .num_milliseconds()
                    .max(0) as u64;
                trigger_lags.push(Duration::from_millis(lag_ms));
            }
            if let Some(attempt) = detail.attempts.first() {
                if let Some(started) = attempt.started_at {
                    let disp_ms = (started - detail.execution.created_at)
                        .num_milliseconds()
                        .max(0) as u64;
                    dispatch_latencies.push(Duration::from_millis(disp_ms));
                }
            }
            if let Some(finished) = detail.execution.finished_at {
                let rt_ms = (finished - detail.execution.created_at)
                    .num_milliseconds()
                    .max(0) as u64;
                roundtrip_latencies.push(Duration::from_millis(rt_ms));
            }
        }

        if all_done {
            return Ok((trigger_lags, dispatch_latencies, roundtrip_latencies));
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for {} benchmark executions to complete",
                execution_ids.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Runs end-to-end trigger lag and gRPC dispatch latency benchmarks.
pub async fn run(
    scale: ScaleConfig,
    database_url: Option<&str>,
) -> Result<(String, Vec<BenchResult>)> {
    let ctx = open_bench_storage(database_url).await?;
    let storage = Arc::clone(&ctx.storage);
    let ns = create_bench_namespace(&*storage, "e2e").await?;
    let suffix = new_id().to_string();
    let group = format!("bench-e2e-{}", &suffix[..8]);
    let worker_key = format!("bench-sdk-{}", &suffix[..8]);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let grpc_addr = listener.local_addr()?;
    let grpc_url = format!("http://{grpc_addr}");

    let scheduler_cfg = SchedulerConfig {
        scheduler_id: format!("bench-ctrl-{}", &suffix[..8]),
        advertise_addr: grpc_addr.to_string(),
        trigger_poll_interval: Duration::from_millis(50),
        dispatch_poll_interval: Duration::from_millis(50),
        reaper_interval: Duration::from_secs(5),
        scheduler_heartbeat_interval: Duration::from_secs(5),
        ..SchedulerConfig::default()
    };
    let scheduler = SchedulerService::new(Arc::clone(&storage), scheduler_cfg);
    let handle = scheduler.handle();
    let grpc_service = scheduler.grpc_service();

    let server_shutdown = CancellationToken::new();
    let worker_shutdown = CancellationToken::new();

    let grpc_shutdown = server_shutdown.clone();
    let grpc_task = tokio::spawn(async move {
        TonicServer::builder()
            .add_service(grpc_service)
            .serve_with_incoming_shutdown(TcpListenerStream { inner: listener }, async move {
                grpc_shutdown.cancelled().await;
            })
            .await
    });

    let sched_shutdown = server_shutdown.clone();
    let sched_task = tokio::spawn(async move { scheduler.run(sched_shutdown).await });

    let sdk_worker = WorkerBuilder::new(grpc_url, worker_key.clone())
        .group(group.clone())
        .max_slots(16)
        .register_handler(
            "bench.noop",
            |_ctx| async move { Ok(json!({ "ok": true })) },
        )
        .build()?;
    let w_shutdown = worker_shutdown.clone();
    let worker_task = tokio::spawn(async move { sdk_worker.run(w_shutdown).await });

    wait_for_worker_online(&*storage, &worker_key).await?;

    let mut results = Vec::new();

    // 1. Schedule trigger lag (`ScheduleKind::Once` jobs scheduled just ahead of now)
    let mut sched_job_ids = Vec::with_capacity(scale.e2e_schedule_jobs);
    let base_fire = Utc::now() + ChronoDuration::milliseconds(400);
    for i in 0..scale.e2e_schedule_jobs {
        let run_at = base_fire + ChronoDuration::milliseconds((i as i64) * 30);
        let job = storage
            .create_job(CreateJob {
                namespace_id: ns.id,
                name: format!("e2e-sched-{i}"),
                description: "E2E trigger lag benchmark".to_string(),
                enabled: true,
                schedule_kind: ScheduleKind::Once,
                cron_expr: None,
                timezone: "UTC".to_string(),
                run_at: Some(run_at),
                next_fire_at: Some(run_at),
                misfire_policy: MisfirePolicy::FireOnce,
                misfire_grace_ms: 60_000,
                max_misfire_catchup: 1,
                concurrency_policy: ConcurrencyPolicy::Allow,
                executor_type: ExecutorType::Sdk,
                executor_config: json!({ "handler": "bench.noop" }),
                default_params: json!({}),
                secret_refs: Vec::new(),
                dispatch_mode: DispatchMode::Normal,
                shard_total: 1,
                target_group: group.clone(),
                target_tags: Vec::new(),
                priority: 0,
                timeout_ms: 30_000,
                max_attempts: 1,
                retry_backoff_ms: 1_000,
                retry_backoff_factor: 2.0,
                retry_max_backoff_ms: 10_000,
            })
            .await?;
        sched_job_ids.push(job.id);
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut sched_exec_ids = Vec::new();
    while Instant::now() < deadline {
        sched_exec_ids.clear();
        for &job_id in &sched_job_ids {
            let execs = storage
                .list_executions(schedar_storage::ExecutionFilter {
                    target_id: Some(job_id),
                    limit: Some(1),
                    ..Default::default()
                })
                .await?;
            if let Some(ex) = execs.first() {
                sched_exec_ids.push(ex.id);
            }
        }
        if sched_exec_ids.len() == sched_job_ids.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    if sched_exec_ids.len() != sched_job_ids.len() {
        bail!(
            "only {}/{} scheduled e2e jobs fired before timeout",
            sched_exec_ids.len(),
            sched_job_ids.len()
        );
    }

    let (trigger_lags, _, _) =
        wait_for_executions(&*storage, &sched_exec_ids, Duration::from_secs(30)).await?;
    results.push(BenchResult {
        suite: "e2e".to_string(),
        name: "schedule_trigger_lag".to_string(),
        backend: ctx.backend.clone(),
        unit: "ms lag".to_string(),
        summary: LatencySummary::from_durations(&trigger_lags, None),
        notes: Some("created_at - scheduled_time".to_string()),
    });

    // 2. Dispatch latency & end-to-end round-trip throughput
    let noop_job = storage
        .create_job(CreateJob {
            namespace_id: ns.id,
            name: "e2e-dispatch-noop".to_string(),
            description: "E2E dispatch latency benchmark".to_string(),
            enabled: false,
            schedule_kind: ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".to_string(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: MisfirePolicy::Ignore,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 1,
            concurrency_policy: ConcurrencyPolicy::Allow,
            executor_type: ExecutorType::Sdk,
            executor_config: json!({ "handler": "bench.noop" }),
            default_params: json!({}),
            secret_refs: Vec::new(),
            dispatch_mode: DispatchMode::Normal,
            shard_total: 1,
            target_group: group,
            target_tags: Vec::new(),
            priority: 0,
            timeout_ms: 30_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await?;

    let mut exec_ids = Vec::with_capacity(scale.e2e_dispatch_jobs);
    let burst_start = Instant::now();
    for _ in 0..scale.e2e_dispatch_jobs {
        let (exec, _) = storage
            .trigger_job_manual(noop_job.id, json!({}), None)
            .await?;
        exec_ids.push(exec.id);
    }
    handle.notify_task_ready();

    let (_, dispatch_latencies, roundtrip_latencies) =
        wait_for_executions(&*storage, &exec_ids, Duration::from_secs(30)).await?;
    let burst_elapsed = burst_start.elapsed();

    results.push(BenchResult {
        suite: "e2e".to_string(),
        name: "e2e_dispatch_latency".to_string(),
        backend: ctx.backend.clone(),
        unit: "ms wait".to_string(),
        summary: LatencySummary::from_durations(&dispatch_latencies, Some(burst_elapsed)),
        notes: Some("started_at - created_at".to_string()),
    });
    results.push(BenchResult {
        suite: "e2e".to_string(),
        name: "e2e_roundtrip_throughput".to_string(),
        backend: ctx.backend.clone(),
        unit: "tasks/s".to_string(),
        summary: LatencySummary::from_durations(&roundtrip_latencies, Some(burst_elapsed)),
        notes: Some("16-slot SDK worker".to_string()),
    });

    // Graceful shutdown
    worker_shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), worker_task).await;
    server_shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), grpc_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), sched_task).await;

    Ok((ctx.backend, results))
}
