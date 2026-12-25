//! Storage abstraction layer for Schedar (`SQLite` and `PostgreSQL` backends).

pub mod archive;
mod backend;
mod common;
pub mod error;
pub mod postgres;
pub mod sqlite;
pub mod traits;

pub use archive::{
    build_log_archive_store, decode_log_chunks_ndjson, encode_log_chunks_ndjson,
    LocalFileArchiveStore, LogArchiveConfig, LogArchiveStore, S3ArchiveStore,
};
pub use backend::{connect, StorageBackend};
pub use error::{StorageError, StorageResult};
pub use postgres::PostgresStore;
pub use sqlite::SqliteStore;
pub use traits::*;
