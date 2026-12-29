//! Schedar CLI client library (`schedarctl`).

pub mod cli;
pub mod client;
pub mod credentials;
pub mod output;

pub use cli::{run_cli, Cli, Commands, ExecutionsCommand, JobsCommand, LogsArgs, WorkersCommand};
pub use client::{ExecutionDetailDto, LogChunkItem, SchedarClient};
