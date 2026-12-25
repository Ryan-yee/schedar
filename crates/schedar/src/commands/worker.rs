//! `schedar worker` subcommand (standalone worker agent).

use anyhow::{Context as _, Result};
use schedar_worker::{run_worker, WorkerConfig, WorkerTlsConfig};
use tokio_util::sync::CancellationToken;

use crate::cli::{normalize_optional_token, parse_executors, parse_tags, WorkerArgs};
use crate::net::shutdown_signal;

pub async fn run(args: WorkerArgs) -> Result<()> {
    let default_cfg = WorkerConfig::default();
    let tls_ca = normalize_optional_token(args.tls_ca);
    let tls_cert = normalize_optional_token(args.tls_cert);
    let tls_key = normalize_optional_token(args.tls_key);
    let tls_domain = normalize_optional_token(args.tls_domain);
    let tls = if tls_ca.is_some() || tls_cert.is_some() || tls_key.is_some() || tls_domain.is_some()
    {
        Some(WorkerTlsConfig {
            ca_cert_path: tls_ca,
            client_cert_path: tls_cert,
            client_key_path: tls_key,
            domain_name: tls_domain,
        })
    } else {
        None
    };

    let cfg = WorkerConfig {
        server_addr: args.server,
        worker_key: args
            .worker_key
            .filter(|k| !k.trim().is_empty())
            .unwrap_or(default_cfg.worker_key),
        worker_group: args.group,
        tags: parse_tags(args.tags.as_deref()),
        max_slots: args.max_slots,
        auth_token: normalize_optional_token(args.token),
        tls,
        executors: parse_executors(&args.executors)?,
        shutdown_grace_period_ms: args.shutdown_grace_ms,
        ..default_cfg
    };
    cfg.validate().context("invalid worker configuration")?;

    tracing::info!(
        server = %cfg.server_addr,
        worker_key = %cfg.worker_key,
        group = %cfg.worker_group,
        max_slots = cfg.max_slots,
        executors = ?cfg.executors,
        "starting schedar worker"
    );

    let shutdown = CancellationToken::new();
    let shutdown_task = shutdown.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        shutdown_task.cancel();
    });

    run_worker(cfg, shutdown)
        .await
        .context("worker runtime exited with error")
}
