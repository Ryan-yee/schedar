//! Command-line configuration for `schedar-bench`.

use clap::{Parser, ValueEnum};

/// Benchmark suite selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BenchSuite {
    All,
    Core,
    Storage,
    Dag,
    E2e,
}

/// Workload scale preset controlling iteration counts and DAG sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BenchScale {
    Quick,
    Standard,
    Large,
}

impl BenchScale {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quick => "quick",
            Self::Standard => "standard",
            Self::Large => "large",
        }
    }
}

/// CLI options accepted by `cargo bench -p schedar-bench -- [OPTIONS]`.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "schedar-bench",
    about = "Schedar benchmark suite (core, storage, DAG, and end-to-end gRPC dispatch)"
)]
pub struct BenchCli {
    /// Suite to run (`all`, `core`, `storage`, `dag`, or `e2e`).
    #[arg(long, value_enum, default_value_t = BenchSuite::All)]
    pub suite: BenchSuite,

    /// Workload size preset (`quick`, `standard`, or `large`).
    #[arg(long, value_enum, default_value_t = BenchScale::Standard)]
    pub scale: BenchScale,

    /// Optional database URL (`sqlite:...` or `postgres://...`). Defaults to a temp SQLite file.
    #[arg(long, env = "SCHEDAR_BENCH_DATABASE_URL")]
    pub database_url: Option<String>,

    /// Emit machine-readable JSON output instead of an ASCII table.
    #[arg(long)]
    pub json: bool,

    /// Automatically passed by `cargo bench` to custom `harness = false` targets.
    #[arg(long, hide = true)]
    pub bench: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_cargo_bench_flag_and_defaults() {
        let cli = BenchCli::try_parse_from(["schedar_bench", "--bench"]).unwrap();
        assert_eq!(cli.suite, BenchSuite::All);
        assert_eq!(cli.scale, BenchScale::Standard);
        assert!(!cli.json);
        assert!(cli.database_url.is_none());
    }

    #[test]
    fn parses_custom_flags() {
        let cli = BenchCli::try_parse_from([
            "schedar_bench",
            "--suite",
            "dag",
            "--scale",
            "quick",
            "--database-url",
            "sqlite::memory:",
            "--json",
        ])
        .unwrap();
        assert_eq!(cli.suite, BenchSuite::Dag);
        assert_eq!(cli.scale, BenchScale::Quick);
        assert_eq!(cli.database_url.as_deref(), Some("sqlite::memory:"));
        assert!(cli.json);
    }
}
