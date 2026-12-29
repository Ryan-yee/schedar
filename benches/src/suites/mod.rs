//! Benchmark suite dispatcher and shared scale presets / storage helpers.

pub mod core;
pub mod dag;
pub mod e2e;
pub mod storage;

use std::sync::Arc;

use anyhow::Result;
use schedar_core::{new_id, Namespace};
use schedar_storage::{CreateNamespace, Storage};
use tempfile::TempDir;

use crate::cli::{BenchCli, BenchScale, BenchSuite};
use crate::stats::BenchReport;

/// Workload dimensions derived from [`BenchScale`].
#[derive(Debug, Clone, Copy)]
pub struct ScaleConfig {
    pub cron_iterations: usize,
    pub core_dag_layers: usize,
    pub core_dag_width: usize,
    pub template_iterations: usize,
    pub storage_jobs: usize,
    pub dag_expand_runs: usize,
    pub dag_layers: usize,
    pub dag_width: usize,
    pub dag_cascade_runs: usize,
    pub dynamic_map_items: usize,
    pub dynamic_map_concurrency: i32,
    pub e2e_schedule_jobs: usize,
    pub e2e_dispatch_jobs: usize,
}

impl ScaleConfig {
    pub fn for_scale(scale: BenchScale) -> Self {
        match scale {
            BenchScale::Quick => Self {
                cron_iterations: 2_000,
                core_dag_layers: 5,
                core_dag_width: 10,
                template_iterations: 5_000,
                storage_jobs: 40,
                dag_expand_runs: 5,
                dag_layers: 5,
                dag_width: 10,
                dag_cascade_runs: 1,
                dynamic_map_items: 20,
                dynamic_map_concurrency: 4,
                e2e_schedule_jobs: 8,
                e2e_dispatch_jobs: 20,
            },
            BenchScale::Standard => Self {
                cron_iterations: 10_000,
                core_dag_layers: 10,
                core_dag_width: 20,
                template_iterations: 25_000,
                storage_jobs: 150,
                dag_expand_runs: 10,
                dag_layers: 10,
                dag_width: 20,
                dag_cascade_runs: 2,
                dynamic_map_items: 60,
                dynamic_map_concurrency: 10,
                e2e_schedule_jobs: 20,
                e2e_dispatch_jobs: 60,
            },
            BenchScale::Large => Self {
                cron_iterations: 50_000,
                core_dag_layers: 10,
                core_dag_width: 50,
                template_iterations: 100_000,
                storage_jobs: 500,
                dag_expand_runs: 10,
                dag_layers: 10,
                dag_width: 50,
                dag_cascade_runs: 3,
                dynamic_map_items: 200,
                dynamic_map_concurrency: 20,
                e2e_schedule_jobs: 40,
                e2e_dispatch_jobs: 150,
            },
        }
    }
}

/// Connected storage handle alongside backend label and optional temp directory guard.
pub struct BenchStorage {
    pub storage: Arc<dyn Storage>,
    pub backend: String,
    pub _tempdir: Option<TempDir>,
}

/// Opens either the user-supplied `--database-url` or a fresh temporary SQLite database,
/// runs migrations, and ensures the default namespace exists.
pub async fn open_bench_storage(database_url: Option<&str>) -> Result<BenchStorage> {
    let (url, backend, tempdir) = match database_url {
        Some(raw) => {
            let label = if raw.starts_with("postgres") {
                "postgres"
            } else {
                "sqlite"
            };
            (raw.to_string(), label.to_string(), None)
        }
        None => {
            let dir = tempfile::tempdir()?;
            let db_path = dir.path().join("schedar-bench.db");
            let url = format!("sqlite://{}?mode=rwc", db_path.display());
            (url, "sqlite".to_string(), Some(dir))
        }
    };

    let storage = schedar_storage::connect(&url).await?.into_arc();
    storage.migrate().await?;
    storage.ensure_default_namespace().await?;

    Ok(BenchStorage {
        storage,
        backend,
        _tempdir: tempdir,
    })
}

/// Creates a unique benchmark namespace so repeated runs against a shared DB never collide.
pub async fn create_bench_namespace(storage: &dyn Storage, prefix: &str) -> Result<Namespace> {
    let suffix = new_id().to_string();
    let name = format!("bench-{prefix}-{}", &suffix[..8]);
    let ns = storage
        .create_namespace(CreateNamespace {
            name,
            description: "Temporary namespace created by schedar-bench".to_string(),
        })
        .await?;
    Ok(ns)
}

/// Executes the requested benchmark suite(s) and returns the aggregated report.
pub async fn execute(args: &BenchCli) -> Result<BenchReport> {
    let scale = ScaleConfig::for_scale(args.scale);
    let mut results = Vec::new();
    let mut backend_label = match args.database_url.as_deref() {
        Some(url) if url.starts_with("postgres") => "postgres".to_string(),
        Some(_) => "sqlite".to_string(),
        None if args.suite == BenchSuite::Core => "none".to_string(),
        None => "sqlite".to_string(),
    };

    if matches!(args.suite, BenchSuite::All | BenchSuite::Core) {
        results.extend(core::run(scale)?);
    }
    if matches!(args.suite, BenchSuite::All | BenchSuite::Storage) {
        let (backend, res) = storage::run(scale, args.database_url.as_deref()).await?;
        backend_label = backend;
        results.extend(res);
    }
    if matches!(args.suite, BenchSuite::All | BenchSuite::Dag) {
        let (backend, res) = dag::run(scale, args.database_url.as_deref()).await?;
        backend_label = backend;
        results.extend(res);
    }
    if matches!(args.suite, BenchSuite::All | BenchSuite::E2e) {
        let (backend, res) = e2e::run(scale, args.database_url.as_deref()).await?;
        backend_label = backend;
        results.extend(res);
    }

    Ok(BenchReport {
        scale: args.scale.as_str().to_string(),
        backend: backend_label,
        results,
    })
}
