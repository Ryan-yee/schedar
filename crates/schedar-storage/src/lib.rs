//! Storage abstraction layer for Schedar (`SQLite` and `PostgreSQL` backends).

pub mod traits;

// Backend implementations added by the storage module (`sqlite.rs`, `postgres.rs`):
// pub mod sqlite;
// pub mod postgres;

pub use traits::*;
