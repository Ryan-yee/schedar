//! `schedar server` subcommand (control plane only, no embedded worker).

use anyhow::Result;

use super::{parse_grpc_tls_config, run_control_plane, ControlPlaneConfig};
use crate::cli::ServerArgs;

pub async fn run(args: ServerArgs) -> Result<()> {
    let grpc_tls =
        parse_grpc_tls_config(args.grpc_tls_cert, args.grpc_tls_key, args.grpc_client_ca)?;
    run_control_plane(ControlPlaneConfig {
        database_url: args.database_url,
        http_addr: args.http_addr,
        grpc_addr: args.grpc_addr,
        advertise_addr: args.advertise_addr,
        scheduler_id: args.scheduler_id,
        worker_token: args.worker_token,
        secret_master_key: args.secret_master_key,
        admin_token: args.admin_token,
        auth_enabled: args.auth_enabled,
        grpc_tls,
        embedded_worker: None,
    })
    .await
}
