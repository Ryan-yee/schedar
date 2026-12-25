//! `schedar standalone` subcommand (control plane + embedded worker).

use anyhow::Result;

use super::{run_control_plane, ControlPlaneConfig, EmbeddedWorkerConfig};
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
        grpc_tls: None,
        embedded_worker: Some(EmbeddedWorkerConfig {
            worker_key: args.worker_key,
            worker_group: args.worker_group,
            max_slots: args.max_slots,
        }),
    })
    .await
}
