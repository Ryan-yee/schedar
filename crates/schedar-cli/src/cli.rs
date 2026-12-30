//! `clap` command definitions and execution handlers for `schedarctl`.

use std::io;
use std::path::PathBuf;
use std::str::FromStr;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use schedar_core::ManifestFormat;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::client::SchedarClient;
use crate::credentials;
use crate::gitops;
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
    /// Manage and trigger DAG workflows.
    Workflows {
        #[command(subcommand)]
        command: WorkflowsCommand,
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
    /// Manage batch cron window backfills.
    Backfills {
        #[command(subcommand)]
        command: BackfillsCommand,
    },
    /// Fetch or stream logs for a task attempt.
    Logs(LogsArgs),
    /// Manage encrypted secrets.
    Secrets {
        #[command(subcommand)]
        command: SecretsCommand,
    },
    /// Manage alert channels and delivery history.
    Alerts {
        #[command(subcommand)]
        command: AlertsCommand,
    },
    /// Authenticate with the Schedar control plane via SSO / OIDC.
    Login(LoginArgs),
    /// Clear saved credentials for the target Schedar server.
    Logout,
    /// Show the currently authenticated identity, role, and namespace scope.
    Whoami,
    /// Apply declarative YAML/TOML/JSON resource manifests to the control plane.
    Apply(ApplyArgs),
    /// Show configuration drift between declarative manifests and live cluster state.
    Diff(DiffArgs),
    /// Export live resources from a namespace into declarative manifests.
    Export(ExportArgs),
}

#[derive(Debug, Args)]
pub struct ApplyArgs {
    /// Manifest file, directory, or `-` for stdin (can be passed multiple times).
    #[arg(short = 'f', long = "file", required = true)]
    pub files: Vec<PathBuf>,
    /// Recursively scan directories passed to `-f/--file`.
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Override or default target namespace for all non-Namespace resources.
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Explicitly specify manifest format (`yaml`, `toml`, or `json`).
    #[arg(long)]
    pub format: Option<String>,
    /// Preview planned changes without applying any writes.
    #[arg(long)]
    pub dry_run: bool,
    /// Delete remote resources in target namespace(s) absent from the manifests.
    #[arg(long)]
    pub prune: bool,
    /// Disable `${ENV_VAR}` interpolation inside manifest files.
    #[arg(long)]
    pub no_env_subst: bool,
}

#[derive(Debug, Args)]
pub struct DiffArgs {
    /// Manifest file, directory, or `-` for stdin (can be passed multiple times).
    #[arg(short = 'f', long = "file", required = true)]
    pub files: Vec<PathBuf>,
    /// Recursively scan directories passed to `-f/--file`.
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Override or default target namespace for all non-Namespace resources.
    #[arg(short, long)]
    pub namespace: Option<String>,
    /// Explicitly specify manifest format (`yaml`, `toml`, or `json`).
    #[arg(long)]
    pub format: Option<String>,
    /// Include resources that would be deleted by `apply --prune`.
    #[arg(long)]
    pub prune: bool,
    /// Exit with status code `2` when drift is detected (`0` if clean).
    #[arg(long)]
    pub exit_code: bool,
    /// Disable `${ENV_VAR}` interpolation inside manifest files.
    #[arg(long)]
    pub no_env_subst: bool,
}

#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Namespace to export resources from.
    #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
    pub namespace: String,
    /// Comma-separated resource kinds (`jobs,workflows,alerts,triggers,namespaces,all`).
    #[arg(long, default_value = "jobs,workflows,alerts,triggers")]
    pub kinds: String,
    /// Output format (`yaml`, `toml`, or `json`).
    #[arg(long, default_value = "yaml")]
    pub format: String,
    /// Output file path (or directory when `--split` is set). Defaults to stdout.
    #[arg(short, long)]
    pub output: Option<PathBuf>,
    /// Export each resource into its own file under `-o <DIR>/<kind>/`.
    #[arg(long)]
    pub split: bool,
}

#[derive(Debug, Args)]
pub struct LoginArgs {
    /// Exchange an existing OIDC ID token instead of launching a browser flow.
    #[arg(long)]
    pub id_token: Option<String>,
    /// Print the SSO login URL instead of attempting to open a browser.
    #[arg(long)]
    pub no_browser: bool,
    /// Timeout in seconds waiting for the browser OIDC callback.
    #[arg(long, default_value_t = 120)]
    pub timeout_secs: u64,
}

#[derive(Debug, Subcommand)]
pub enum AlertsCommand {
    /// List alert channels in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Create an alert notification channel.
    Create {
        /// Channel name.
        name: String,
        /// Channel template kind (`webhook`, `feishu`, `slack`, `dingtalk`).
        #[arg(long)]
        kind: String,
        /// Destination webhook URL.
        #[arg(long)]
        url: String,
        /// Comma-separated events (`execution_failed,execution_timed_out,retry_exhausted`).
        #[arg(
            long,
            default_value = "execution_failed,execution_timed_out,retry_exhausted"
        )]
        events: String,
        /// Optional signing secret.
        #[arg(long)]
        secret: Option<String>,
        /// Maximum delivery attempts.
        #[arg(long, default_value_t = 3)]
        max_retries: i32,
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Delete an alert channel by ID.
    Delete {
        /// Alert channel UUID.
        id: Uuid,
    },
    /// Send a test alert notification through a channel.
    Test {
        /// Alert channel UUID.
        id: Uuid,
    },
    /// List recent alert delivery attempts.
    Deliveries {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
        #[arg(long, default_value_t = 50)]
        limit: i64,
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
pub enum WorkflowsCommand {
    /// List workflows in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Get workflow details and active DAG version.
    Get {
        /// Workflow UUID.
        id: Uuid,
    },
    /// List immutable version snapshots for a workflow.
    Versions {
        /// Workflow UUID.
        id: Uuid,
    },
    /// Create a workflow from a JSON request file.
    Create {
        /// Path to a JSON file containing a `CreateWorkflowRequest` payload.
        #[arg(short, long)]
        file: std::path::PathBuf,
    },
    /// Manually trigger a workflow execution.
    Trigger {
        /// Workflow UUID.
        id: Uuid,
        /// Optional JSON object passed as runtime params.
        #[arg(long, default_value = "{}")]
        params: String,
    },
    /// Delete a workflow by ID.
    Delete {
        /// Workflow UUID.
        id: Uuid,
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
    /// Rerun a terminal execution (`from_failed` or `from_nodes`).
    Rerun {
        /// Original execution UUID.
        id: Uuid,
        /// Selection mode (`from_failed` or `from_nodes`).
        #[arg(long, default_value = "from_failed")]
        mode: String,
        /// Comma-separated node keys when `--mode from_nodes`.
        #[arg(long)]
        nodes: Option<String>,
        /// Optional JSON object overriding runtime params.
        #[arg(long)]
        params: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum BackfillsCommand {
    /// List backfills in a namespace.
    List {
        #[arg(short, long, default_value = schedar_core::DEFAULT_NAMESPACE)]
        namespace: String,
    },
    /// Create a batch backfill for a cron job or workflow.
    Create {
        /// Target kind (`job` or `workflow`).
        #[arg(long)]
        target_kind: String,
        /// Target job or workflow UUID.
        #[arg(long)]
        target_id: Uuid,
        /// Inclusive window start (RFC3339).
        #[arg(long)]
        start: String,
        /// Inclusive window end (RFC3339).
        #[arg(long)]
        end: String,
        /// Maximum concurrent executions (`1..=32`).
        #[arg(long, default_value_t = 1)]
        max_active_runs: i32,
        /// Order direction (`asc` or `desc`).
        #[arg(long, default_value = "asc")]
        order: String,
        /// Re-run slots that already have an execution record.
        #[arg(long)]
        reprocess_existing: bool,
        /// Optional JSON object overriding runtime params.
        #[arg(long, default_value = "{}")]
        params: String,
    },
    /// Get backfill status and slot progress.
    Get {
        /// Backfill UUID.
        id: Uuid,
    },
    /// Cancel remaining unscheduled slots of a backfill.
    Cancel {
        /// Backfill UUID.
        id: Uuid,
    },
}

#[derive(Debug, Subcommand)]
pub enum WorkersCommand {
    /// List registered worker nodes.
    List,
    /// Mark a worker as draining so no new tasks are dispatched to it.
    Drain {
        /// Worker UUID.
        id: Uuid,
    },
    /// Resume a draining worker back to online.
    Resume {
        /// Worker UUID.
        id: Uuid,
    },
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
    /// Case-insensitive keyword filter applied to log text.
    #[arg(short = 'q', long = "query", alias = "grep")]
    pub query: Option<String>,
    /// Filter logs to a single stream (`stdout`, `stderr`, or `system`).
    #[arg(long)]
    pub stream: Option<String>,
    /// Follow live logs via SSE until the attempt completes.
    #[arg(short, long)]
    pub follow: bool,
}

/// Runs a parsed `Cli` invocation against the remote Schedar HTTP API.
pub async fn run_cli(cli: Cli) -> Result<()> {
    let saved_token = if cli.token.as_deref().is_none_or(|t| t.trim().is_empty()) {
        credentials::load_token(&cli.server)
    } else {
        None
    };
    let effective_token = cli.token.or(saved_token);
    let client = SchedarClient::new(&cli.server)?.with_token(effective_token);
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
        Commands::Workflows { command } => match command {
            WorkflowsCommand::List { namespace } => {
                let workflows = client.list_workflows(&namespace).await?;
                output::print_workflows(&workflows, &namespace, json)?;
            }
            WorkflowsCommand::Get { id } => {
                let detail = client.get_workflow(id).await?;
                output::print_workflow_detail(&detail, json)?;
            }
            WorkflowsCommand::Versions { id } => {
                let versions = client.list_workflow_versions(id).await?;
                output::print_workflow_versions(&versions, json)?;
            }
            WorkflowsCommand::Create { file } => {
                let raw = std::fs::read_to_string(&file)
                    .with_context(|| format!("failed to read workflow file {}", file.display()))?;
                let payload: serde_json::Value = serde_json::from_str(&raw)
                    .with_context(|| format!("invalid JSON in {}", file.display()))?;
                let detail = client.create_workflow(payload).await?;
                output::print_workflow_detail(&detail, json)?;
            }
            WorkflowsCommand::Trigger { id, params } => {
                let params_val: serde_json::Value =
                    serde_json::from_str(&params).context("invalid JSON in --params")?;
                let exec = client.trigger_workflow(id, params_val).await?;
                output::print_triggered_execution(&exec, json)?;
            }
            WorkflowsCommand::Delete { id } => {
                client.delete_workflow(id).await?;
                if !json {
                    println!("Deleted workflow `{id}`.");
                }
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
            ExecutionsCommand::Rerun {
                id,
                mode,
                nodes,
                params,
            } => {
                let node_list: Vec<String> = nodes
                    .unwrap_or_default()
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
                let params_override = params
                    .map(|raw| {
                        serde_json::from_str::<serde_json::Value>(&raw)
                            .context("invalid JSON in --params")
                    })
                    .transpose()?;
                let exec = client
                    .rerun_execution(id, &mode, &node_list, params_override)
                    .await?;
                output::print_triggered_execution(&exec, json)?;
            }
        },
        Commands::Backfills { command } => match command {
            BackfillsCommand::List { namespace } => {
                let items = client.list_backfills(&namespace).await?;
                output::print_backfills(&items, &namespace, json)?;
            }
            BackfillsCommand::Create {
                target_kind,
                target_id,
                start,
                end,
                max_active_runs,
                order,
                reprocess_existing,
                params,
            } => {
                let params_override: serde_json::Value =
                    serde_json::from_str(&params).context("invalid JSON in --params")?;
                let payload = serde_json::json!({
                    "target_kind": target_kind,
                    "target_id": target_id,
                    "start_time": start,
                    "end_time": end,
                    "max_active_runs": max_active_runs,
                    "order_dir": order,
                    "reprocess_existing": reprocess_existing,
                    "params_override": params_override,
                });
                let bf = client.create_backfill(payload).await?;
                output::print_backfill(&bf, json)?;
            }
            BackfillsCommand::Get { id } => {
                let bf = client.get_backfill(id).await?;
                output::print_backfill(&bf, json)?;
            }
            BackfillsCommand::Cancel { id } => {
                let bf = client.cancel_backfill(id).await?;
                output::print_backfill(&bf, json)?;
            }
        },
        Commands::Workers { command } => match command {
            WorkersCommand::List => {
                let workers = client.list_workers().await?;
                output::print_workers(&workers, json)?;
            }
            WorkersCommand::Drain { id } => {
                let worker = client.drain_worker(id).await?;
                output::print_worker_status(&worker, json)?;
            }
            WorkersCommand::Resume { id } => {
                let worker = client.resume_worker(id).await?;
                output::print_worker_status(&worker, json)?;
            }
        },
        Commands::Logs(args) => {
            let mut stdout = io::stdout().lock();
            if args.follow {
                let query_lower = args
                    .query
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_lowercase);
                let stream_lower = args
                    .stream
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_lowercase);
                let done_status = client
                    .stream_attempt_logs(args.attempt_id, args.after_seq, |item| {
                        if let Some(ref s) = stream_lower {
                            if item.stream.to_lowercase() != *s {
                                return;
                            }
                        }
                        if let Some(ref q) = query_lower {
                            if !item.text.to_lowercase().contains(q) {
                                return;
                            }
                        }
                        output::print_log_item(&mut stdout, &item, json);
                    })
                    .await?;
                if let Some(status) = done_status {
                    output::print_log_done(&status, json);
                }
            } else {
                let items = client
                    .list_attempt_logs_filtered(
                        args.attempt_id,
                        args.after_seq,
                        args.limit,
                        args.query.as_deref(),
                        args.stream.as_deref(),
                    )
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
        Commands::Alerts { command } => match command {
            AlertsCommand::List { namespace } => {
                let channels = client.list_alert_channels(&namespace).await?;
                output::print_alert_channels(&channels, &namespace, json)?;
            }
            AlertsCommand::Create {
                name,
                kind,
                url,
                events,
                secret,
                max_retries,
                namespace,
            } => {
                let event_list: Vec<String> = events
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
                let mut config = serde_json::json!({ "url": url });
                if let Some(sec) = secret.filter(|s| !s.trim().is_empty()) {
                    config["secret"] = serde_json::Value::String(sec);
                }
                let ch = client
                    .create_alert_channel(
                        &namespace,
                        &name,
                        &kind,
                        &event_list,
                        config,
                        max_retries,
                    )
                    .await?;
                output::print_alert_channel(&ch, json)?;
            }
            AlertsCommand::Delete { id } => {
                client.delete_alert_channel(id).await?;
                if !json {
                    println!("Deleted alert channel `{id}`.");
                }
            }
            AlertsCommand::Test { id } => {
                let res = client.test_alert_channel(id).await?;
                output::print_alert_test_result(&res, json)?;
            }
            AlertsCommand::Deliveries { namespace, limit } => {
                let deliveries = client.list_alert_deliveries(&namespace, limit).await?;
                output::print_alert_deliveries(&deliveries, &namespace, json)?;
            }
        },
        Commands::Login(args) => {
            if let Some(id_token) = args.id_token {
                let res = client.oidc_exchange(&id_token).await?;
                credentials::save_token(&cli.server, &res.token)?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&res)?);
                } else {
                    let scope = if res.namespaces.is_empty() {
                        "all namespaces".to_string()
                    } else {
                        res.namespaces.join(", ")
                    };
                    println!(
                        "Logged in as {} (role: {}, namespaces: {}).",
                        res.actor, res.role, scope
                    );
                }
            } else {
                let cfg = client.oidc_config().await?;
                if !cfg.enabled {
                    bail!("OIDC SSO is not enabled on {}", cli.server);
                }
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .context("failed to bind local OIDC callback listener")?;
                let port = listener.local_addr()?.port();
                let redirect = format!("http://127.0.0.1:{port}/callback");
                let login_url = format!(
                    "{}/api/v1/auth/oidc/login?redirect={}",
                    cli.server.trim_end_matches('/'),
                    crate::client::url_encode_minimal(&redirect)
                );
                let provider = cfg.provider_name.unwrap_or_else(|| "SSO".to_string());
                eprintln!("Open this URL to sign in with {provider}:\n  {login_url}");
                if !args.no_browser {
                    try_open_browser(&login_url);
                }

                let token = tokio::time::timeout(
                    std::time::Duration::from_secs(args.timeout_secs.max(10)),
                    wait_for_loopback_token(listener),
                )
                .await
                .context("timed out waiting for SSO browser callback")??;
                credentials::save_token(&cli.server, &token)?;
                let authed = SchedarClient::new(&cli.server)?
                    .with_token(Some(token))
                    .auth_me()
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&authed)?);
                } else {
                    let scope = if authed.is_global || authed.namespaces.is_empty() {
                        "all namespaces".to_string()
                    } else {
                        authed.namespaces.join(", ")
                    };
                    println!(
                        "Logged in as {} (role: {}, namespaces: {}).",
                        authed.actor, authed.role, scope
                    );
                }
            }
        }
        Commands::Logout => {
            let removed = credentials::remove_token(&cli.server)?;
            if !json {
                if removed {
                    println!("Logged out from {}.", cli.server);
                } else {
                    println!("No saved credentials for {}.", cli.server);
                }
            } else {
                println!(
                    "{}",
                    serde_json::json!({ "server": cli.server, "removed": removed })
                );
            }
        }
        Commands::Whoami => {
            let me = client.auth_me().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&me)?);
            } else {
                let scope = if me.is_global || me.namespaces.is_empty() {
                    "all namespaces".to_string()
                } else {
                    me.namespaces.join(", ")
                };
                println!("Actor:      {}", me.actor);
                println!("Role:       {}", me.role);
                println!("Namespaces: {scope}");
                println!(
                    "Auth:       {}",
                    if me.auth_enabled {
                        "enabled"
                    } else {
                        "disabled"
                    }
                );
            }
        }
        Commands::Apply(args) => {
            let format_override = args
                .format
                .as_deref()
                .map(ManifestFormat::from_str)
                .transpose()?;
            let resources = gitops::load_manifests(&gitops::LoadOptions {
                paths: args.files,
                recursive: args.recursive,
                namespace_override: args.namespace.clone(),
                env_subst: !args.no_env_subst,
                format_override,
            })?;
            let target_namespaces = args.namespace.into_iter().collect();
            let report = gitops::apply_manifests(
                &client,
                &resources,
                &gitops::PlanOptions {
                    prune: args.prune,
                    target_namespaces,
                },
                args.dry_run,
            )
            .await?;
            output::print_apply_report(&report, json)?;
        }
        Commands::Diff(args) => {
            let format_override = args
                .format
                .as_deref()
                .map(ManifestFormat::from_str)
                .transpose()?;
            let resources = gitops::load_manifests(&gitops::LoadOptions {
                paths: args.files,
                recursive: args.recursive,
                namespace_override: args.namespace.clone(),
                env_subst: !args.no_env_subst,
                format_override,
            })?;
            let target_namespaces = args.namespace.into_iter().collect();
            let plan = gitops::plan_manifests(
                &client,
                &resources,
                &gitops::PlanOptions {
                    prune: args.prune,
                    target_namespaces,
                },
            )
            .await?;
            output::print_reconcile_plan(&plan, json)?;
            if args.exit_code && plan.has_changes() {
                return Err(anyhow::Error::new(gitops::DriftDetectedError));
            }
        }
        Commands::Export(args) => {
            let format = ManifestFormat::from_str(&args.format)?;
            let kinds = gitops::parse_kinds_filter(&args.kinds)?;
            let res = gitops::export_manifests(
                &client,
                &gitops::ExportOptions {
                    namespace: args.namespace,
                    kinds,
                    format,
                },
            )
            .await?;
            for w in &res.warnings {
                eprintln!("warning: {w}");
            }
            gitops::write_exported_manifests(&res, format, args.output.as_deref(), args.split)?;
        }
    }

    Ok(())
}

fn try_open_browser(url: &str) {
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(url).spawn();
    #[cfg(target_os = "linux")]
    let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
}

async fn wait_for_loopback_token(listener: TcpListener) -> Result<String> {
    let (mut socket, _) = listener.accept().await?;
    let mut buf = vec![0u8; 4096];
    let n = socket.read(&mut buf).await?;
    let req = String::from_utf8_lossy(&buf[..n]);
    let target = req
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");
    let query = target.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut token = None;
    let mut err_msg = None;
    for pair in query.split('&') {
        if let Some(v) = pair.strip_prefix("token=") {
            token = Some(url_decode_simple(v));
        } else if let Some(v) = pair.strip_prefix("error=") {
            err_msg = Some(url_decode_simple(v));
        }
    }
    let (status_line, body) = if token.is_some() {
        (
            "HTTP/1.1 200 OK",
            "<html><body><h2>Schedar SSO login succeeded.</h2><p>You may close this tab and return to your terminal.</p></body></html>",
        )
    } else {
        (
            "HTTP/1.1 400 Bad Request",
            "<html><body><h2>Schedar SSO login failed.</h2><p>Return to your terminal for details.</p></body></html>",
        )
    };
    let resp = format!(
        "{status_line}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = socket.write_all(resp.as_bytes()).await;
    if let Some(err) = err_msg {
        bail!("SSO login failed: {err}");
    }
    token
        .filter(|t| !t.is_empty())
        .context("OIDC callback did not include a token")
}

fn url_decode_simple(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(10 + b - b'a'),
        b'A'..=b'F' => Some(10 + b - b'A'),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_logs_query_and_stream_filters() {
        let id = Uuid::nil();
        let cli = Cli::try_parse_from([
            "schedarctl",
            "logs",
            &id.to_string(),
            "--query",
            "timeout",
            "--stream",
            "stderr",
            "--limit",
            "200",
        ])
        .unwrap();
        match cli.command {
            Commands::Logs(args) => {
                assert_eq!(args.attempt_id, id);
                assert_eq!(args.query.as_deref(), Some("timeout"));
                assert_eq!(args.stream.as_deref(), Some("stderr"));
                assert_eq!(args.limit, 200);
                assert!(!args.follow);
            }
            _ => panic!("expected Logs command"),
        }

        let cli = Cli::try_parse_from([
            "schedarctl",
            "logs",
            &id.to_string(),
            "-q",
            "err",
            "--follow",
        ])
        .unwrap();
        match cli.command {
            Commands::Logs(args) => {
                assert_eq!(args.query.as_deref(), Some("err"));
                assert!(args.follow);
            }
            _ => panic!("expected Logs command"),
        }
    }

    #[test]
    fn parse_login_logout_whoami() {
        let cli = Cli::try_parse_from([
            "schedarctl",
            "login",
            "--no-browser",
            "--timeout-secs",
            "30",
        ])
        .unwrap();
        match cli.command {
            Commands::Login(args) => {
                assert!(args.no_browser);
                assert_eq!(args.timeout_secs, 30);
                assert!(args.id_token.is_none());
            }
            _ => panic!("expected Login command"),
        }
        assert!(matches!(
            Cli::try_parse_from(["schedarctl", "logout"])
                .unwrap()
                .command,
            Commands::Logout
        ));
        assert!(matches!(
            Cli::try_parse_from(["schedarctl", "whoami"])
                .unwrap()
                .command,
            Commands::Whoami
        ));
    }
}
