use clap::Parser;
use schedar_cli::{run_cli, Cli, DriftDetectedError};

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = run_cli(cli).await {
        if err.downcast_ref::<DriftDetectedError>().is_some() {
            std::process::exit(2);
        }
        eprintln!("Error: {err:#}");
        std::process::exit(1);
    }
}
