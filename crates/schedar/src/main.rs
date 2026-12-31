//! Unified `schedar` binary entrypoint (`standalone`, `server`, `worker`, `migrate`, `rotate-key`).

use anyhow::Result;
use schedar::cli::Cli;
use schedar::{commands, config, telemetry};

#[tokio::main]
async fn main() -> Result<()> {
    let (cli, matches) = Cli::parse_with_matches();
    let cli = config::apply_config(cli, &matches)?;
    telemetry::init_tracing(
        &cli.global.log_level,
        cli.global.otlp_endpoint.clone(),
        cli.global.otlp_service_name.clone(),
    );
    commands::run(cli.command).await
}
