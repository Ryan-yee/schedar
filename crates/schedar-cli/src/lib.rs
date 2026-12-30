//! Schedar CLI client library (`schedarctl`).

pub mod cli;
pub mod client;
pub mod credentials;
pub mod gitops;
pub mod output;

pub use cli::{
    run_cli, ApplyArgs, Cli, Commands, DiffArgs, ExecutionsCommand, ExportArgs, JobsCommand,
    LogsArgs, WorkersCommand,
};
pub use client::{ExecutionDetailDto, LogChunkItem, SchedarClient};
pub use gitops::DriftDetectedError;
