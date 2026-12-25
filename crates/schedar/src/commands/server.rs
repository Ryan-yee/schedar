//! `schedar server` subcommand (control plane only, no embedded worker).

use anyhow::Result;

use super::{run_control_plane, ControlPlaneConfig};
use crate::cli::ServerArgs;

pub async fn run(args: ServerArgs) -> Result<()> {
    run_control_plane(ControlPlaneConfig {
        database_url: args.database_url,
        http_addr: args.http_addr,
        grpc_addr: args.grpc_addr,
        advertise_addr: args.advertise_addr,
        scheduler_id: args.scheduler_id,
        worker_token: args.worker_token,
        embedded_worker: None,
    })
    .await
}
