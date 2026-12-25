//! Unified storage error type shared by SQLite and PostgreSQL backends.

use schedar_core::CoreError;
use thiserror::Error;

/// Unified storage error type shared by SQLite and PostgreSQL implementations.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("domain validation error: {0}")]
    Core(#[from] CoreError),

    #[error("not found: {entity} `{id}`")]
    NotFound { entity: &'static str, id: String },

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("internal storage error: {0}")]
    Internal(String),
}

pub type StorageResult<T> = Result<T, StorageError>;
