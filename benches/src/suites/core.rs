//! Pure CPU benchmarks for Cron/DST math, DAG validation/checksum, and template/expr evaluation.

use std::hint::black_box;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Utc};
use schedar_core::{
    dag_checksum, evaluate_edge_condition, next_fire_time, render_template_value, validate_dag,
    DagEdge, DagEdgeCondition, TaskInstanceStatus,
};
use serde_json::json;

use crate::dag_gen::layered_dag;
use crate::stats::{BenchResult, LatencySummary};
use crate::suites::ScaleConfig;

/// Runs all pure `schedar-core` benchmarks (zero I/O).
pub fn run(scale: ScaleConfig) -> Result<Vec<BenchResult>> {
    let mut results = Vec::new();
    let base_time: DateTime<Utc> = DateTime::parse_from_rfc3339("2026-11-01T05:30:00Z")?.into();

    // 1. Cron next_fire_time (UTC)
    let mut samples = Vec::with_capacity(scale.cron_iterations);
    let total_start = Instant::now();
    for _ in 0..scale.cron_iterations {
        let t0 = Instant::now();
        let next = next_fire_time("*/5 * * * *", "UTC", base_time)?;
        black_box(next);
        samples.push(t0.elapsed());
    }
    let elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "core".to_string(),
        name: "cron_next_fire_utc".to_string(),
        backend: "none".to_string(),
        unit: "ops/s".to_string(),
        summary: LatencySummary::from_durations(&samples, Some(elapsed)),
        notes: None,
    });

    // 2. Cron next_fire_time across DST transition (America/New_York fall-back)
    let mut dst_samples = Vec::with_capacity(scale.cron_iterations);
    let total_start = Instant::now();
    for _ in 0..scale.cron_iterations {
        let t0 = Instant::now();
        let next = next_fire_time("30 1 * * *", "America/New_York", base_time)?;
        black_box(next);
        dst_samples.push(t0.elapsed());
    }
    let elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "core".to_string(),
        name: "cron_next_fire_dst".to_string(),
        backend: "none".to_string(),
        unit: "ops/s".to_string(),
        summary: LatencySummary::from_durations(&dst_samples, Some(elapsed)),
        notes: Some("America/New_York".to_string()),
    });

    // 3. DAG validate + checksum on a large layered topology
    let dag = layered_dag(scale.core_dag_layers, scale.core_dag_width);
    let node_count = dag.nodes.len();
    let validate_iters = 50usize;
    let mut dag_samples = Vec::with_capacity(validate_iters);
    let total_start = Instant::now();
    for _ in 0..validate_iters {
        let t0 = Instant::now();
        let topo = validate_dag(&dag)?;
        let hash = dag_checksum(&dag);
        black_box((topo, hash));
        dag_samples.push(t0.elapsed());
    }
    let elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "core".to_string(),
        name: "dag_validate_and_checksum".to_string(),
        backend: "none".to_string(),
        unit: "dags/s".to_string(),
        summary: LatencySummary::from_durations(&dag_samples, Some(elapsed)),
        notes: Some(format!("{node_count} nodes")),
    });

    // 4. Template rendering + edge expression evaluation
    let template = json!({
        "date": "{{params.biz_date}}",
        "url": "https://api.internal/reports/{{params.env}}/{{nodes.extract.output.batch_id}}",
        "items": "{{nodes.extract.output.items}}"
    });
    let ctx = json!({
        "params": { "biz_date": "2026-12-28", "env": "prod" },
        "nodes": {
            "extract": {
                "output": { "batch_id": "b-0042", "row_count": 1200, "items": ["a", "b", "c"] }
            }
        }
    });
    let edge = DagEdge {
        from: "extract".to_string(),
        to: "load".to_string(),
        condition: DagEdgeCondition::OnSuccess,
        expr: Some("nodes.extract.output.row_count > 0 && params.env == \"prod\"".to_string()),
    };

    let mut expr_samples: Vec<Duration> = Vec::with_capacity(scale.template_iterations);
    let total_start = Instant::now();
    for _ in 0..scale.template_iterations {
        let t0 = Instant::now();
        let rendered = render_template_value(&template, &ctx);
        let ok = evaluate_edge_condition(&edge, TaskInstanceStatus::Succeeded, &ctx)?;
        black_box((rendered, ok));
        expr_samples.push(t0.elapsed());
    }
    let elapsed = total_start.elapsed();
    results.push(BenchResult {
        suite: "core".to_string(),
        name: "dag_template_and_expr".to_string(),
        backend: "none".to_string(),
        unit: "ops/s".to_string(),
        summary: LatencySummary::from_durations(&expr_samples, Some(elapsed)),
        notes: None,
    });

    Ok(results)
}
