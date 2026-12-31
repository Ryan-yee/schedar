//! Subcommand dispatch and shared control-plane runtime assembly.

#[cfg(feature = "server")]
mod migrate;
#[cfg(feature = "server")]
pub mod rotate_key;
#[cfg(feature = "server")]
mod server;
#[cfg(all(feature = "server", feature = "worker"))]
mod standalone;
#[cfg(feature = "worker")]
pub mod worker;

#[cfg(feature = "server")]
mod control_plane {
    use std::sync::Arc;
    use std::time::Duration;

    use anyhow::{bail, Context as _, Result};
    use schedar_api::{
        build_router, parse_namespace_map, parse_role_map, AppState, AuthConfig, OidcClient,
        OidcConfig, RetentionPolicyInfo, SchedulerBridge,
    };
    use schedar_core::{MasterKeyRing, Role};
    use schedar_scheduler::{SchedulerConfig, SchedulerService};
    use schedar_storage::{build_log_archive_store, LogArchiveConfig, Storage};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;
    use tonic::transport::Server as TonicServer;

    use crate::bridge::SchedulerHandleBridge;
    use crate::cli::{normalize_optional_token, parse_tags, OidcArgs};
    use crate::net::{normalize_loopback_addr, shutdown_signal, TcpListenerStream};
    use crate::tls::{build_tls_acceptor, spawn_tls_incoming, GrpcTlsConfig};

    const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

    pub(crate) struct ControlPlaneConfig {
        pub database_url: String,
        pub http_addr: String,
        pub grpc_addr: String,
        pub advertise_addr: Option<String>,
        pub scheduler_id: Option<String>,
        pub worker_token: Option<String>,
        pub secret_master_key: Option<String>,
        pub admin_token: Option<String>,
        pub auth_enabled: bool,
        pub oidc: OidcArgs,
        pub grpc_tls: Option<GrpcTlsConfig>,
        pub log_archive: Option<LogArchiveConfig>,
        pub log_archive_after_secs: u64,
        pub retention_days: u32,
        #[cfg(feature = "worker")]
        pub embedded_worker: Option<EmbeddedWorkerConfig>,
    }

    #[cfg(feature = "worker")]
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

        let secret_master_key = match normalize_optional_token(cfg.secret_master_key) {
            Some(raw) => Some(Arc::new(
                MasterKeyRing::parse(&raw).context("invalid --secret-master-key")?,
            )),
            None => None,
        };
        sched_cfg.secret_master_key = secret_master_key.clone();

        let log_archive = match cfg.log_archive {
            Some(ref archive_cfg) => Some(
                build_log_archive_store(archive_cfg)
                    .context("failed to initialize log archive store")?,
            ),
            None => None,
        };
        sched_cfg.log_archive = log_archive.clone();
        sched_cfg.log_archive_after = Duration::from_secs(cfg.log_archive_after_secs);
        sched_cfg.retention_days = cfg.retention_days;

        let oidc_client =
            parse_oidc_client(&cfg.oidc, cfg.admin_token.as_deref(), &cfg.database_url)?;
        let auth_cfg = AuthConfig::new(cfg.auth_enabled, cfg.admin_token).with_oidc(oidc_client);
        let tls_acceptor = match cfg.grpc_tls {
            Some(ref tls_cfg) => Some(build_tls_acceptor(tls_cfg)?),
            None => None,
        };

        let log_archive_backend = cfg.log_archive.as_ref().map(|archive_cfg| {
            let lower = archive_cfg.uri.trim().to_ascii_lowercase();
            if lower.starts_with("s3://") {
                "s3".to_string()
            } else if lower.starts_with("file://") {
                "file".to_string()
            } else {
                "unknown".to_string()
            }
        });
        let retention_policy = RetentionPolicyInfo {
            retention_days: cfg.retention_days,
            gc_enabled: cfg.retention_days > 0,
            gc_interval_secs: sched_cfg.gc_interval.as_secs(),
            log_archive_enabled: log_archive.is_some(),
            log_archive_backend,
            log_archive_after_secs: cfg.log_archive_after_secs,
        };

        let scheduler_id = sched_cfg.scheduler_id.clone();
        let scheduler = SchedulerService::new(Arc::clone(&storage), sched_cfg);
        let handle = scheduler.handle();
        let grpc_service = scheduler.grpc_service();

        let bridge: Arc<dyn SchedulerBridge> = Arc::new(SchedulerHandleBridge(handle));
        let app_state = AppState::new(Arc::clone(&storage), bridge)
            .with_auth(auth_cfg.clone())
            .with_secret_master_key(secret_master_key.clone())
            .with_log_archive(log_archive)
            .with_retention_policy(retention_policy);
        let app = build_router(app_state);

        let server_shutdown = CancellationToken::new();
        let worker_shutdown = CancellationToken::new();

        let grpc_shutdown = server_shutdown.clone();
        let grpc_task = tokio::spawn(async move {
            if let Some(acceptor) = tls_acceptor {
                let incoming = spawn_tls_incoming(grpc_listener, acceptor, grpc_shutdown.clone());
                TonicServer::builder()
                    .add_service(grpc_service)
                    .serve_with_incoming_shutdown(incoming, grpc_shutdown.cancelled())
                    .await
                    .context("gRPC TLS server error")
            } else {
                let incoming = TcpListenerStream {
                    inner: grpc_listener,
                };
                TonicServer::builder()
                    .add_service(grpc_service)
                    .serve_with_incoming_shutdown(incoming, grpc_shutdown.cancelled())
                    .await
                    .context("gRPC server error")
            }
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

        let worker_task = {
            #[cfg(feature = "worker")]
            {
                spawn_embedded_worker(
                    cfg.embedded_worker,
                    grpc_local_addr,
                    worker_token,
                    worker_shutdown.clone(),
                )?
            }
            #[cfg(not(feature = "worker"))]
            {
                let _ = (&worker_token, &worker_shutdown);
                Option::<tokio::task::JoinHandle<Result<()>>>::None
            }
        };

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
            auth_enabled = auth_cfg.enabled,
            secrets_enabled = secret_master_key.is_some(),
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
                Ok(Ok(Err(err))) => {
                    tracing::warn!(error = %err, "embedded worker exited with error")
                }
                Ok(Err(err)) => tracing::warn!(error = %err, "embedded worker task panicked"),
                Err(_) => tracing::warn!("timed out waiting for embedded worker to exit"),
            }
        }

        server_shutdown.cancel();
        let drain = async {
            let (sched_res, grpc_res, http_res) =
                tokio::join!(scheduler_task, grpc_task, http_task);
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

    #[cfg(feature = "worker")]
    fn spawn_embedded_worker(
        embedded: Option<EmbeddedWorkerConfig>,
        grpc_local_addr: std::net::SocketAddr,
        worker_token: Option<String>,
        shutdown: CancellationToken,
    ) -> Result<Option<tokio::task::JoinHandle<Result<()>>>> {
        use schedar_core::ExecutorType;
        use schedar_worker::{run_worker, WorkerConfig};

        let Some(ew) = embedded else {
            return Ok(None);
        };

        let worker_grpc_url = format!("http://{}", normalize_loopback_addr(grpc_local_addr));
        let mut worker_cfg = WorkerConfig::new(worker_grpc_url.clone(), ew.worker_key.clone());
        worker_cfg.worker_group = ew.worker_group;
        worker_cfg.max_slots = ew.max_slots;
        worker_cfg.auth_token = worker_token;
        worker_cfg.executors = vec![ExecutorType::Shell, ExecutorType::Http, ExecutorType::Grpc];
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

    pub(crate) fn parse_log_archive_config(
        uri: Option<String>,
        s3_endpoint: Option<String>,
        s3_region: String,
        s3_access_key: Option<String>,
        s3_secret_key: Option<String>,
    ) -> Option<LogArchiveConfig> {
        let uri = normalize_optional_token(uri)?;
        Some(LogArchiveConfig {
            uri,
            s3_endpoint: normalize_optional_token(s3_endpoint),
            s3_region,
            s3_access_key: normalize_optional_token(s3_access_key),
            s3_secret_key: normalize_optional_token(s3_secret_key),
            s3_path_style: false,
        })
    }

    pub(crate) fn parse_grpc_tls_config(
        cert: Option<String>,
        key: Option<String>,
        client_ca: Option<String>,
    ) -> Result<Option<GrpcTlsConfig>> {
        let cert = normalize_optional_token(cert);
        let key = normalize_optional_token(key);
        let client_ca = normalize_optional_token(client_ca);
        match (cert, key) {
            (Some(cert_path), Some(key_path)) => Ok(Some(GrpcTlsConfig {
                cert_path,
                key_path,
                client_ca_path: client_ca,
            })),
            (None, None) if client_ca.is_none() => Ok(None),
            _ => {
                bail!("--grpc-tls-cert and --grpc-tls-key must both be specified for gRPC TLS/mTLS")
            }
        }
    }

    pub(crate) fn parse_oidc_client(
        args: &OidcArgs,
        admin_token: Option<&str>,
        database_url: &str,
    ) -> Result<Option<Arc<OidcClient>>> {
        let Some(issuer) = normalize_optional_token(args.oidc_issuer.clone()) else {
            return Ok(None);
        };
        let client_id = normalize_optional_token(args.oidc_client_id.clone())
            .context("--oidc-client-id is required when --oidc-issuer is set")?;
        let role_map = match normalize_optional_token(args.oidc_role_map.clone()) {
            Some(raw) => {
                parse_role_map(&raw).map_err(|e| anyhow::anyhow!("invalid --oidc-role-map: {e}"))?
            }
            None => Default::default(),
        };
        let default_role = match normalize_optional_token(args.oidc_default_role.clone()) {
            Some(raw) => Some(
                raw.to_ascii_lowercase()
                    .parse::<Role>()
                    .with_context(|| format!("invalid --oidc-default-role `{raw}`"))?,
            ),
            None => None,
        };
        let namespace_map = match normalize_optional_token(args.oidc_namespace_map.clone()) {
            Some(raw) => parse_namespace_map(&raw)
                .map_err(|e| anyhow::anyhow!("invalid --oidc-namespace-map: {e}"))?,
            None => Default::default(),
        };
        let default_namespaces = parse_tags(args.oidc_default_namespaces.as_deref());
        let session_secret = normalize_optional_token(args.oidc_session_secret.clone())
            .or_else(|| normalize_optional_token(admin_token.map(ToOwned::to_owned)))
            .unwrap_or_else(|| {
                format!("schedar-oidc-fallback:{database_url}:{issuer}:{client_id}")
            });

        if args.oidc_session_secret.is_none() {
            tracing::warn!(
            "SCHEDAR_OIDC_SESSION_SECRET is not set; using derived fallback key (set explicitly for multi-node HA)"
        );
        }

        let client = OidcClient::new(OidcConfig {
            issuer,
            client_id,
            client_secret: normalize_optional_token(args.oidc_client_secret.clone()),
            redirect_url: normalize_optional_token(args.oidc_redirect_url.clone()),
            scopes: args.oidc_scopes.clone(),
            audience: normalize_optional_token(args.oidc_audience.clone()),
            provider_name: args.oidc_provider_name.clone(),
            auth_url: normalize_optional_token(args.oidc_auth_url.clone()),
            token_url: normalize_optional_token(args.oidc_token_url.clone()),
            userinfo_url: normalize_optional_token(args.oidc_userinfo_url.clone()),
            jwks_url: normalize_optional_token(args.oidc_jwks_url.clone()),
            username_claim: args.oidc_username_claim.clone(),
            role_claim: args.oidc_role_claim.clone(),
            role_map,
            default_role,
            namespace_claim: args.oidc_namespace_claim.clone(),
            namespace_map,
            default_namespaces,
            session_secret,
            session_ttl_secs: args.oidc_session_ttl_secs,
        })
        .map_err(|e| anyhow::anyhow!("invalid OIDC configuration: {e}"))?;
        Ok(Some(Arc::new(client)))
    }

    fn log_task_outcome(
        name: &str,
        result: std::result::Result<Result<()>, tokio::task::JoinError>,
    ) {
        match result {
            Ok(Ok(())) => tracing::debug!(service = name, "service stopped cleanly"),
            Ok(Err(err)) => {
                tracing::warn!(service = name, error = %err, "service stopped with error")
            }
            Err(err) => tracing::warn!(service = name, error = %err, "service task panicked"),
        }
    }
}

#[cfg(all(feature = "server", feature = "worker"))]
pub(crate) use control_plane::EmbeddedWorkerConfig;
#[cfg(feature = "server")]
pub(crate) use control_plane::{
    connect_and_migrate, parse_grpc_tls_config, parse_log_archive_config, run_control_plane,
    ControlPlaneConfig,
};

#[cfg(all(feature = "server", feature = "worker"))]
pub async fn run(command: crate::cli::Commands) -> anyhow::Result<()> {
    use crate::cli::Commands;
    match command {
        Commands::Standalone(args) => standalone::run(args).await,
        Commands::Server(args) => server::run(args).await,
        Commands::Worker(args) => worker::run(args).await,
        Commands::Migrate(args) => migrate::run(args).await,
        Commands::RotateKey(args) => rotate_key::run(args).await,
    }
}

#[cfg(feature = "server")]
pub async fn run_server_bin(cli: crate::cli::ServerBinCli) -> anyhow::Result<()> {
    use crate::cli::ServerBinCommands;
    match cli.command {
        None => server::run(cli.server).await,
        Some(ServerBinCommands::Migrate(args)) => migrate::run(args).await,
        Some(ServerBinCommands::RotateKey(args)) => rotate_key::run(args).await,
    }
}

#[cfg(feature = "worker")]
pub async fn run_worker_bin(args: crate::cli::WorkerArgs) -> anyhow::Result<()> {
    worker::run(args).await
}
