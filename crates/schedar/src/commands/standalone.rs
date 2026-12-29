//! `schedar standalone` subcommand (control plane + embedded worker).

use anyhow::Result;

use super::{
    parse_log_archive_config, run_control_plane, ControlPlaneConfig, EmbeddedWorkerConfig,
};
use crate::cli::StandaloneArgs;

pub async fn run(args: StandaloneArgs) -> Result<()> {
    run_control_plane(ControlPlaneConfig {
        database_url: args.database_url,
        http_addr: args.http_addr,
        grpc_addr: args.grpc_addr,
        advertise_addr: None,
        scheduler_id: args.scheduler_id,
        worker_token: args.worker_token,
        secret_master_key: args.secret_master_key,
        admin_token: args.admin_token,
        auth_enabled: args.auth_enabled,
        oidc: args.oidc,
        grpc_tls: None,
        log_archive: parse_log_archive_config(
            args.log_archive_uri,
            args.log_archive_s3_endpoint,
            args.log_archive_s3_region,
            args.log_archive_s3_access_key,
            args.log_archive_s3_secret_key,
        ),
        log_archive_after_secs: args.log_archive_after_secs,
        retention_days: args.retention_days,
        embedded_worker: Some(EmbeddedWorkerConfig {
            worker_key: args.worker_key,
            worker_group: args.worker_group,
            max_slots: args.max_slots,
        }),
    })
    .await
}
