//! Schedar v0.1 scheduler engine: trigger engine, dispatcher, reaper, hub, and gRPC server.

pub mod alerts;
pub mod archiver;
pub mod backfill;
pub mod config;
pub mod dispatcher;
pub mod error;
pub mod events;
pub mod gc;
pub mod grpc;
pub mod hub;
pub mod reaper;
pub mod service;
pub mod trigger;
pub mod worker_registry;

pub use config::SchedulerConfig;
pub use error::SchedulerError;
pub use grpc as grpc_server;
pub use grpc::{validate_bearer_token, WorkerGrpcService};
pub use hub::{ControlHub, LogHub};
pub use service::{SchedulerHandle, SchedulerService};
pub use worker_registry::{
    DispatchCandidate, LocalWorkerRegistry, PushError, WorkerOutbound, WorkerSnapshot,
};
