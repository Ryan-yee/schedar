//! Schedar benchmark suite covering core scheduling/DAG math, storage throughput,
//! workflow DAG expansion/fan-in/dynamic_map cascades, and end-to-end gRPC dispatch latency.

pub mod cli;
pub mod dag_gen;
pub mod stats;
pub mod suites;

use anyhow::Result;
use clap::Parser;

use crate::cli::BenchCli;

/// Parses CLI arguments, runs the requested benchmark suites, and prints the report.
pub async fn run() -> Result<()> {
    let args = BenchCli::parse();
    let report = suites::execute(&args).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", report.render_table());
    }
    Ok(())
}
