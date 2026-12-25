//! Unified `schedar` binary entrypoint (`standalone`, `server`, `worker`, `migrate`).

mod bridge;
mod cli;
mod commands;
mod net;
mod telemetry;
mod tls;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

use cli::Cli;
use telemetry::{OtlpConfig, OtlpTraceLayer};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(
        &cli.log_level,
        cli.otlp_endpoint.clone(),
        cli.otlp_service_name.clone(),
    );
    commands::run(cli.command).await
}

fn init_tracing(log_level: &str, otlp_endpoint: Option<String>, otlp_service_name: String) {
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(log_level))
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer().with_target(true);

    if let Some(ep) = otlp_endpoint.filter(|s| !s.trim().is_empty()) {
        let otlp_layer = OtlpTraceLayer::spawn(OtlpConfig {
            endpoint: ep,
            service_name: otlp_service_name,
        });
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .with(otlp_layer)
            .try_init();
    } else {
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .try_init();
    }
}
