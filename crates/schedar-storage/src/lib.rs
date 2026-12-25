//! Storage abstraction layer for Schedar (`SQLite` and `PostgreSQL` backends).

mod backend;
mod common;
pub mod error;
pub mod postgres;
pub mod sqlite;
pub mod traits;

pub use backend::{connect, StorageBackend};
pub use error::{StorageError, StorageResult};
pub use postgres::PostgresStore;
pub use sqlite::SqliteStore;
pub use traits::*;
