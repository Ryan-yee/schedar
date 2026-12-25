//! Error types returned by `SchedulerService`.

use thiserror::Error;

/// Errors returned by `SchedulerService`.
#[derive(Debug, Error)]
pub enum SchedulerError {
    #[error("storage error: {0}")]
    Storage(#[from] schedar_storage::StorageError),

    #[error("background task join error: {0}")]
    Join(#[from] tokio::task::JoinError),
}
