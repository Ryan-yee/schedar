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
    (
        3,
        "alerts_and_observability",
        include_str!("../../../../migrations/postgres/0003_alerts_and_observability.sql"),
    ),
    (
        4,
        "v03_backfills_triggers_progress",
        include_str!("../../../../migrations/postgres/0004_v03_backfills_triggers_progress.sql"),
    ),
    (
        5,
        "v04_multitenant_rbac",
        include_str!("../../../../migrations/postgres/0005_v04_multitenant_rbac.sql"),
    ),
];

pub(super) async fn migrate(store: &PostgresStore) -> StorageResult<()> {
    embedded_migrator(POSTGRES_MIGRATIONS)
        .await?
        .run(store.pool())
        .await?;
    Ok(())
}
