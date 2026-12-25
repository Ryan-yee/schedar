//! `schedar migrate` subcommand (apply DB schema migrations and ensure default namespace).

use anyhow::Result;

use super::connect_and_migrate;
use crate::cli::MigrateArgs;

pub async fn run(args: MigrateArgs) -> Result<()> {
    let (_storage, default_ns) = connect_and_migrate(&args.database_url).await?;

    println!(
        "Migrations applied successfully.\n  database:  {}\n  namespace: {} ({})",
        args.database_url, default_ns.name, default_ns.id
    );
    Ok(())
}
