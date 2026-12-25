//! `clap` command definitions and execution handlers for `schedarctl`.

use std::io;

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use uuid::Uuid;

use crate::client::SchedarClient;
use crate::output;

#[derive(Debug, Parser)]
#[command(
    name = "schedarctl",
    version,
    about = "CLI client for the Schedar control plane API"
)]
pub struct Cli {
    /// Base URL of the Schedar HTTP API server.
    #[arg(
        long,
        global = true,
        env = "SCHEDAR_SERVER",
        default_value = "http://127.0.0.1:8080"
    )]
    pub server: String,

    /// Emit raw JSON output instead of human-readable tables.
    #[arg(long, global = true)]
    pub json: bool,

    /// Optional bearer token / API key for authenticated control planes.
    #[arg(long, global = true, env = "SCHEDAR_API_TOKEN")]
    pub token: Option<String>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Manage and trigger jobs.
    Jobs {
        #[command(subcommand)]
        command: JobsCommand,
    },
    /// Inspect and cancel executions.
    Executions {
        #[command(subcommand)]
        command: ExecutionsCommand,
    },
    /// Inspect registered workers.
    Workers {
        #[command(subcommand)]
        command: WorkersCommand,
    },
    /// Fetch or stream logs for a task attempt.
    Logs(LogsArgs),
    /// Manage encrypted secrets.
    Secrets {
        #[command(subcommand)]
        command: SecretsCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum SecretsCommand {
    /// List secret metadata in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Create or update an encrypted secret.
    Set {
        /// Secret name.
        name: String,
        /// Secret plaintext value.
        #[arg(long)]
        value: String,
        /// Optional description.
        #[arg(long, default_value = "")]
        description: String,
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Delete a secret from a namespace.
    Delete {
        /// Secret name.
        name: String,
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum JobsCommand {
    /// List jobs in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Manually trigger a job execution.
    Trigger {
        /// Job UUID.
        id: Uuid,
        /// Optional JSON object passed as runtime params.
        #[arg(long, default_value = "{}")]
        params: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ExecutionsCommand {
    /// List recent executions in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    /// Get details (tasks and attempts) of an execution.
    Get {
        /// Execution UUID.
        id: Uuid,
    },
    /// Request cancellation of an execution.
    Cancel {
        /// Execution UUID.
        id: Uuid,
    },
}

#[derive(Debug, Subcommand)]
pub enum WorkersCommand {
    /// List registered worker nodes.
    List,
}

#[derive(Debug, Args)]
pub struct LogsArgs {
    /// TaskAttempt UUID.
    pub attempt_id: Uuid,
    /// Only return log chunks with seq strictly greater than this value.
    #[arg(long, default_value_t = 0)]
    pub after_seq: i64,
    /// Maximum number of historical log chunks to fetch (when not using --follow).
    #[arg(long, default_value_t = 500)]
    pub limit: i64,
    /// Follow live logs via SSE until the attempt completes.
    #[arg(short, long)]
    pub follow: bool,
}

/// Runs a parsed `Cli` invocation against the remote Schedar HTTP API.
pub async fn run_cli(cli: Cli) -> Result<()> {
    let client = SchedarClient::new(&cli.server)?.with_token(cli.token);
    let json = cli.json;

    match cli.command {
        Commands::Jobs { command } => match command {
            JobsCommand::List { namespace } => {
                let jobs = client.list_jobs(&namespace).await?;
                output::print_jobs(&jobs, &namespace, json)?;
            }
            JobsCommand::Trigger { id, params } => {
                let params_val: serde_json::Value =
                    serde_json::from_str(&params).context("invalid JSON in --params")?;
                let exec = client.trigger_job(id, params_val).await?;
                output::print_triggered_execution(&exec, json)?;
            }
        },
        Commands::Executions { command } => match command {
            ExecutionsCommand::List { namespace, limit } => {
                let execs = client.list_executions(&namespace, limit).await?;
                output::print_executions(&execs, &namespace, json)?;
            }
            ExecutionsCommand::Get { id } => {
                let detail = client.get_execution(id).await?;
                output::print_execution_detail(&detail, json)?;
            }
            ExecutionsCommand::Cancel { id } => {
                let exec = client.cancel_execution(id).await?;
                output::print_canceled_execution(&exec, json)?;
            }
        },
        Commands::Workers { command } => match command {
            WorkersCommand::List => {
                let workers = client.list_workers().await?;
                output::print_workers(&workers, json)?;
            }
        },
        Commands::Logs(args) => {
            let mut stdout = io::stdout().lock();
            if args.follow {
                let done_status = client
                    .stream_attempt_logs(args.attempt_id, args.after_seq, |item| {
                        output::print_log_item(&mut stdout, &item, json);
                    })
                    .await?;
                if let Some(status) = done_status {
                    output::print_log_done(&status, json);
                }
            } else {
                let items = client
                    .list_attempt_logs(args.attempt_id, args.after_seq, args.limit)
                    .await?;
                output::print_log_list(&mut stdout, &items, json)?;
            }
        }
        Commands::Secrets { command } => match command {
            SecretsCommand::List { namespace } => {
                let secrets = client.list_secrets(&namespace).await?;
                output::print_secrets(&secrets, &namespace, json)?;
            }
            SecretsCommand::Set {
                name,
                value,
                description,
                namespace,
            } => {
                let meta = client
                    .upsert_secret(&namespace, &name, &value, &description)
                    .await?;
                output::print_secret_meta(&meta, json)?;
            }
            SecretsCommand::Delete { name, namespace } => {
                client.delete_secret(&namespace, &name).await?;
                if !json {
                    println!("Deleted secret `{name}` from namespace `{namespace}`.");
                }
            }
        },
    }

    Ok(())
}
