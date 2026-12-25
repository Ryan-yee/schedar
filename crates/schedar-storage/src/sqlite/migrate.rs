//! Embedded SQLite schema migrations.

use super::SqliteStore;
use crate::common::embedded_migrator;
use crate::error::StorageResult;

const SQLITE_MIGRATIONS: &[(i64, &str, &str)] = &[(
    1,
    "init",
    include_str!("../../../../migrations/sqlite/0001_init.sql"),
)];

pub(super) async fn migrate(store: &SqliteStore) -> StorageResult<()> {
    embedded_migrator(SQLITE_MIGRATIONS)
        .await?
        .run(store.write_pool())
        .await?;
    Ok(())
}
