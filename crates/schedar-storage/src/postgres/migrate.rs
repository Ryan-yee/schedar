//! Embedded PostgreSQL schema migrations.

use super::PostgresStore;
use crate::common::embedded_migrator;
use crate::error::StorageResult;

const POSTGRES_MIGRATIONS: &[(i64, &str, &str)] = &[
    (
        1,
        "init",
        include_str!("../../../../migrations/postgres/0001_init.sql"),
    ),
    (
        2,
        "security_and_governance",
        include_str!("../../../../migrations/postgres/0002_security_and_governance.sql"),
    ),
];

pub(super) async fn migrate(store: &PostgresStore) -> StorageResult<()> {
    embedded_migrator(POSTGRES_MIGRATIONS)
        .await?
        .run(store.pool())
        .await?;
    Ok(())
}
