//! Dedicated `schedar-server` binary entrypoint (control plane, `migrate`, `rotate-key`).

use anyhow::Result;
use schedar::cli::ServerBinCli;
use schedar::{commands, config, telemetry};

#[tokio::main]
async fn main() -> Result<()> {
    let (cli, matches) = ServerBinCli::parse_with_matches();
    let cli = config::apply_server_bin_config(cli, &matches)?;
    telemetry::init_tracing(
        &cli.global.log_level,
        cli.global.otlp_endpoint.clone(),
        cli.global.otlp_service_name.clone(),
    );
    commands::run_server_bin(cli).await
}
