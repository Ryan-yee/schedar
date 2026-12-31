//! Dedicated `schedar-worker` binary entrypoint (remote worker agent only).

use anyhow::Result;
use schedar::cli::WorkerBinCli;
use schedar::{commands, config, telemetry};

#[tokio::main]
async fn main() -> Result<()> {
    let (cli, matches) = WorkerBinCli::parse_with_matches();
    let cli = config::apply_worker_bin_config(cli, &matches)?;
    telemetry::init_tracing(
        &cli.global.log_level,
        cli.global.otlp_endpoint.clone(),
        cli.global.otlp_service_name.clone(),
    );
    commands::run_worker_bin(cli.worker).await
}
