//! Subcommand dispatch and shared control-plane runtime assembly.

mod migrate;
mod server;
mod standalone;
mod worker;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result};
use schedar_api::{build_router, AppState, SchedulerBridge};
use schedar_core::ExecutorType;
use schedar_scheduler::{SchedulerConfig, SchedulerService};
use schedar_storage::Storage;
use schedar_worker::{run_worker, WorkerConfig};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server as TonicServer;

use crate::bridge::SchedulerHandleBridge;
use crate::cli::{normalize_optional_token, Commands};
use crate::net::{normalize_loopback_addr, shutdown_signal, TcpListenerStream};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn run(command: Commands) -> Result<()> {
    match command {
        Commands::Standalone(args) => standalone::run(args).await,
        Commands::Server(args) => server::run(args).await,
        Commands::Worker(args) => worker::run(args).await,
        Commands::Migrate(args) => migrate::run(args).await,
    }
}

pub(crate) struct ControlPlaneConfig {
    pub database_url: String,
    pub http_addr: String,
    pub grpc_addr: String,
    pub advertise_addr: Option<String>,
    pub scheduler_id: Option<String>,
    pub worker_token: Option<String>,
    pub embedded_worker: Option<EmbeddedWorkerConfig>,
}

pub(crate) struct EmbeddedWorkerConfig {
    pub worker_key: String,
    pub worker_group: String,
    pub max_slots: u32,
}

pub(crate) async fn connect_and_migrate(
    database_url: &str,
) -> Result<(Arc<dyn Storage>, schedar_core::Namespace)> {
    let storage = schedar_storage::connect(database_url)
        .await
        .with_context(|| format!("failed to connect to database `{database_url}`"))?
        .into_arc();
    storage
        .migrate()
        .await
        .context("failed to run database migrations")?;
    let default_ns = storage
        .ensure_default_namespace()
        .await
        .context("failed to ensure default namespace")?;
    tracing::debug!(namespace = %default_ns.name, id = %default_ns.id, "default namespace ready");
    Ok((storage, default_ns))
}

pub(crate) async fn run_control_plane(cfg: ControlPlaneConfig) -> Result<()> {
    let (storage, _default_ns) = connect_and_migrate(&cfg.database_url).await?;

    // Bind TCP listeners up front so port conflicts fail fast before starting services.
    let http_listener = TcpListener::bind(&cfg.http_addr)
        .await
        .with_context(|| format!("failed to bind HTTP address `{}`", cfg.http_addr))?;
    let grpc_listener = TcpListener::bind(&cfg.grpc_addr)
        .await
        .with_context(|| format!("failed to bind gRPC address `{}`", cfg.grpc_addr))?;

    let http_local_addr = http_listener
        .local_addr()
        .context("failed to read bound HTTP local address")?;
    let grpc_local_addr = grpc_listener
        .local_addr()
        .context("failed to read bound gRPC local address")?;

    let advertise_addr = cfg
        .advertise_addr
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| grpc_local_addr.to_string());

    let mut sched_cfg = SchedulerConfig::default();
    if let Some(id) = cfg.scheduler_id.filter(|s| !s.trim().is_empty()) {
        sched_cfg.scheduler_id = id;
    }
    sched_cfg.advertise_addr = advertise_addr.clone();
    let worker_token = normalize_optional_token(cfg.worker_token);
    sched_cfg.worker_token = worker_token.clone();

    let scheduler_id = sched_cfg.scheduler_id.clone();
    let scheduler = SchedulerService::new(Arc::clone(&storage), sched_cfg);
    let handle = scheduler.handle();
    let grpc_service = scheduler.grpc_service();

    let bridge: Arc<dyn SchedulerBridge> = Arc::new(SchedulerHandleBridge(handle));
    let app = build_router(AppState::new(Arc::clone(&storage), bridge));

    let server_shutdown = CancellationToken::new();
    let worker_shutdown = CancellationToken::new();

    let grpc_shutdown = server_shutdown.clone();
    let grpc_task = tokio::spawn(async move {
        let incoming = TcpListenerStream {
            inner: grpc_listener,
        };
        TonicServer::builder()
            .add_service(grpc_service)
            .serve_with_incoming_shutdown(incoming, grpc_shutdown.cancelled())
            .await
            .context("gRPC server error")
    });

    let http_shutdown = server_shutdown.clone();
    let http_task = tokio::spawn(async move {
        axum::serve(http_listener, app)
            .with_graceful_shutdown(async move { http_shutdown.cancelled().await })
            .await
            .context("HTTP server error")
    });

    let scheduler_shutdown = server_shutdown.clone();
    let scheduler_task = tokio::spawn(async move {
        scheduler
            .run(scheduler_shutdown)
            .await
            .context("scheduler service error")
    });

    let worker_task = spawn_embedded_worker(
        cfg.embedded_worker,
        grpc_local_addr,
        worker_token,
        worker_shutdown.clone(),
    )?;

    let http_display = normalize_loopback_addr(http_local_addr);
    let mode = if worker_task.is_some() {
        "standalone"
    } else {
        "server"
    };
    tracing::info!(
        mode,
        version = env!("CARGO_PKG_VERSION"),
        scheduler_id = %scheduler_id,
        ui_url = %format!("http://{http_display}"),
        openapi_url = %format!("http://{http_display}/api/v1/openapi.json"),
        http_addr = %http_local_addr,
        grpc_addr = %grpc_local_addr,
        advertise_addr = %advertise_addr,
        database_url = %cfg.database_url,
        "Schedar control plane started"
    );

    shutdown_signal().await;
    tracing::info!("shutdown signal received; draining gracefully");

    // Cancel embedded worker first so in-flight tasks finish and flush logs before gRPC stops.
    if let Some(handle) = worker_task {
        worker_shutdown.cancel();
        match tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, handle).await {
            Ok(Ok(Ok(()))) => tracing::info!("embedded worker exited cleanly"),
            Ok(Ok(Err(err))) => tracing::warn!(error = %err, "embedded worker exited with error"),
            Ok(Err(err)) => tracing::warn!(error = %err, "embedded worker task panicked"),
            Err(_) => tracing::warn!("timed out waiting for embedded worker to exit"),
        }
    }

    server_shutdown.cancel();
    let drain = async {
        let (sched_res, grpc_res, http_res) = tokio::join!(scheduler_task, grpc_task, http_task);
        log_task_outcome("scheduler", sched_res);
        log_task_outcome("gRPC server", grpc_res);
        log_task_outcome("HTTP server", http_res);
    };
    if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, drain)
        .await
        .is_err()
    {
        tracing::warn!("timed out waiting for control plane services to stop");
    }

    tracing::info!("schedar stopped");
    Ok(())
}

fn spawn_embedded_worker(
    embedded: Option<EmbeddedWorkerConfig>,
    grpc_local_addr: std::net::SocketAddr,
    worker_token: Option<String>,
    shutdown: CancellationToken,
) -> Result<Option<tokio::task::JoinHandle<Result<()>>>> {
    let Some(ew) = embedded else {
        return Ok(None);
    };

    let worker_grpc_url = format!("http://{}", normalize_loopback_addr(grpc_local_addr));
    let mut worker_cfg = WorkerConfig::new(worker_grpc_url.clone(), ew.worker_key.clone());
    worker_cfg.worker_group = ew.worker_group;
    worker_cfg.max_slots = ew.max_slots;
    worker_cfg.auth_token = worker_token;
    worker_cfg.executors = vec![ExecutorType::Shell, ExecutorType::Http];
    worker_cfg
        .validate()
        .context("invalid embedded worker configuration")?;

    tracing::info!(
        worker_key = %ew.worker_key,
        server = %worker_grpc_url,
        max_slots = ew.max_slots,
        "starting embedded worker"
    );

    Ok(Some(tokio::spawn(async move {
        run_worker(worker_cfg, shutdown)
            .await
            .context("embedded worker error")
    })))
}

fn log_task_outcome(name: &str, result: std::result::Result<Result<()>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => tracing::debug!(service = name, "service stopped cleanly"),
        Ok(Err(err)) => tracing::warn!(service = name, error = %err, "service stopped with error"),
        Err(err) => tracing::warn!(service = name, error = %err, "service task panicked"),
    }
}
