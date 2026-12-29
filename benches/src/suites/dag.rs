//! DAG workflow benchmarks: expansion, fan-out/fan-in cascade, and `dynamic_map` sliding window.

use std::time::Instant;

use anyhow::Result;
use chrono::Utc;
use schedar_core::{
    new_id, ConcurrencyPolicy, DagDefinition, ExecutorType, MisfirePolicy, ScheduleKind,
    TaskAttemptStatus,
};
use schedar_storage::{
    CompleteTaskRequest, CreateWorkflow, RegisterWorkerRequest, Storage, TriggerWorkflowRequest,
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::dag_gen::{dynamic_map_dag, layered_dag};
use crate::stats::{BenchResult, LatencySummary};
use crate::suites::{create_bench_namespace, open_bench_storage, ScaleConfig};

fn set_group(dag: &mut DagDefinition, group: &str) {
    for node in &mut dag.nodes {
        node.target_group = group.to_string();
    }
}

async fn create_workflow_def(
    storage: &dyn Storage,
    namespace_id: Uuid,
    name: &str,
    dag: DagDefinition,
) -> Result<Uuid> {
    let detail = storage
        .create_workflow(CreateWorkflow {
            namespace_id,
            name: name.to_string(),
            description: "Benchmark workflow".to_string(),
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
            dag,
            created_by: "schedar-bench".to_string(),
        })
        .await?;
    Ok(detail.workflow.id)
}

async fn register_dag_worker(storage: &dyn Storage, group: &str) -> Result<Uuid> {
    let suffix = new_id().to_string();
    let (worker, _) = storage
        .upsert_worker_register(RegisterWorkerRequest {
            worker_key: format!("bench-dag-worker-{}", &suffix[..8]),
            worker_group: group.to_string(),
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

async fn drain_ready_tasks<F>(
    storage: &dyn Storage,
    worker_id: Uuid,
    group: &str,
    mut output_for: F,
) -> Result<usize>
where
    F: FnMut(&str) -> Value,
{
    let mut completed = 0usize;
    loop {
        let claimed = storage
            .claim_ready_tasks_for_worker(
                worker_id,
                "bench-sched",
                group,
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
            let now = Utc::now();
            storage
                .mark_task_started(rec.task_instance.id, rec.attempt.id, now)
                .await?;
            let output = output_for(&rec.task_instance.node_key);
            storage
                .complete_task_attempt(CompleteTaskRequest {
                    task_instance_id: rec.task_instance.id,
                    attempt_id: rec.attempt.id,
                    status: TaskAttemptStatus::Succeeded,
                    exit_code: Some(0),
                    error_code: None,
                    error_message: None,
                    output_json: Some(output),
                    metrics_json: None,
                    finished_at: Utc::now(),
                    retry_ready_at: None,
                })
                .await?;
            completed += 1;
        }
    }
    Ok(completed)
}

/// Runs workflow DAG expansion, fan-out/fan-in cascade, and `dynamic_map` benchmarks.
pub async fn run(
    scale: ScaleConfig,
    database_url: Option<&str>,
) -> Result<(String, Vec<BenchResult>)> {
    let ctx = open_bench_storage(database_url).await?;
    let storage = &*ctx.storage;
    let ns = create_bench_namespace(storage, "dag").await?;
    let mut results = Vec::new();

    // 1. Large layered DAG expansion (`trigger_workflow_manual`)
    let expand_group = format!("bench-expand-{}", &new_id().to_string()[..8]);
    let mut expand_dag = layered_dag(scale.dag_layers, scale.dag_width);
    set_group(&mut expand_dag, &expand_group);
    let node_count = expand_dag.nodes.len();
    let expand_wf_id = create_workflow_def(storage, ns.id, "layered-expand", expand_dag).await?;

    let mut expand_samples = Vec::with_capacity(scale.dag_expand_runs);
    let total_start = Instant::now();
    for _ in 0..scale.dag_expand_runs {
        let t0 = Instant::now();
        storage
            .trigger_workflow_manual(TriggerWorkflowRequest {
                workflow_id: expand_wf_id,
                params_json: json!({}),
                traceparent: None,
            })
            .await?;
        expand_samples.push(t0.elapsed());
    }
    let expand_elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "dag".to_string(),
        name: "dag_expansion".to_string(),
        backend: ctx.backend.clone(),
        unit: "dags/s".to_string(),
        summary: LatencySummary::from_durations(&expand_samples, Some(expand_elapsed)),
        notes: Some(format!("{node_count} nodes/dag")),
    });

    // 2. Layered DAG fan-out / fan-in completion cascade
    let cascade_group = format!("bench-cascade-{}", &new_id().to_string()[..8]);
    let mut cascade_dag = layered_dag(scale.dag_layers, scale.dag_width);
    set_group(&mut cascade_dag, &cascade_group);
    let cascade_wf_id = create_workflow_def(storage, ns.id, "layered-cascade", cascade_dag).await?;
    let cascade_worker = register_dag_worker(storage, &cascade_group).await?;

    let mut total_tasks = 0usize;
    let cascade_start = Instant::now();
    for _ in 0..scale.dag_cascade_runs {
        storage
            .trigger_workflow_manual(TriggerWorkflowRequest {
                workflow_id: cascade_wf_id,
                params_json: json!({}),
                traceparent: None,
            })
            .await?;
        total_tasks +=
            drain_ready_tasks(storage, cascade_worker, &cascade_group, |_| json!({})).await?;
    }
    let cascade_elapsed = cascade_start.elapsed();
    results.push(BenchResult {
        suite: "dag".to_string(),
        name: "dag_fanout_fanin_cascade".to_string(),
        backend: ctx.backend.clone(),
        unit: "tasks/s".to_string(),
        summary: LatencySummary::from_batch(total_tasks, cascade_elapsed),
        notes: Some(format!("{}x {node_count}-node DAG", scale.dag_cascade_runs)),
    });

    // 3. Declarative `dynamic_map` sliding concurrency window (`split -> map_items -> reduce`)
    let map_group = format!("bench-dmap-{}", &new_id().to_string()[..8]);
    let mut map_dag = dynamic_map_dag(
        scale.dynamic_map_items.max(1) as i32,
        scale.dynamic_map_concurrency,
    );
    set_group(&mut map_dag, &map_group);
    let map_wf_id = create_workflow_def(storage, ns.id, "dynamic-map-window", map_dag).await?;
    let map_worker = register_dag_worker(storage, &map_group).await?;

    let items: Vec<String> = (0..scale.dynamic_map_items)
        .map(|i| format!("item-{i:04}"))
        .collect();
    let split_output = json!({ "items": items });

    let dmap_start = Instant::now();
    storage
        .trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id: map_wf_id,
            params_json: json!({}),
            traceparent: None,
        })
        .await?;
    let dmap_tasks = drain_ready_tasks(storage, map_worker, &map_group, |node_key| {
        if node_key == "split" {
            split_output.clone()
        } else {
            json!({ "ok": true })
        }
    })
    .await?;
    let dmap_elapsed = dmap_start.elapsed();
    results.push(BenchResult {
        suite: "dag".to_string(),
        name: "dag_dynamic_map_window".to_string(),
        backend: ctx.backend.clone(),
        unit: "tasks/s".to_string(),
        summary: LatencySummary::from_batch(dmap_tasks, dmap_elapsed),
        notes: Some(format!(
            "{} items, conc={}",
            scale.dynamic_map_items, scale.dynamic_map_concurrency
        )),
    });

    Ok((ctx.backend, results))
}
