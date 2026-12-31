//! `clap` CLI definitions and argument parsing helpers for `schedar`.

use std::path::PathBuf;
use std::str::FromStr;

use anyhow::{bail, Context as _, Result};
use clap::{ArgMatches, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use schedar_core::ExecutorType;

pub const DEFAULT_DATABASE_URL: &str = "sqlite://./schedar.db?mode=rwc";
pub const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8080";
pub const DEFAULT_GRPC_ADDR: &str = "127.0.0.1:50051";
pub const DEFAULT_GRPC_URL: &str = "http://127.0.0.1:50051";

/// Global options shared by `schedar`, `schedar-server`, and `schedar-worker`.
#[derive(Debug, Clone, Args)]
pub struct GlobalArgs {
    /// Path to a YAML or TOML configuration file (CLI flags and env vars take precedence).
    #[arg(short = 'c', long, global = true, env = "SCHEDAR_CONFIG")]
    pub config: Option<PathBuf>,

    /// Tracing log level filter (overridden by RUST_LOG when set).
    #[arg(long, global = true, default_value = "info", env = "RUST_LOG")]
    pub log_level: String,

    /// Optional OTLP/HTTP trace collector endpoint (e.g. `http://127.0.0.1:4318`).
    #[arg(long, global = true, env = "SCHEDAR_OTLP_ENDPOINT")]
    pub otlp_endpoint: Option<String>,

    /// Service name attached to exported OTLP spans.
    #[arg(
        long,
        global = true,
        default_value = "schedar",
        env = "SCHEDAR_OTLP_SERVICE_NAME"
    )]
    pub otlp_service_name: String,
}

/// Schedar distributed job and DAG scheduler.
#[derive(Debug, Parser)]
#[command(
    name = "schedar",
    version,
    about = "Schedar distributed job and DAG scheduler"
)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalArgs,

    #[command(subcommand)]
    pub command: Commands,
}

/// Dedicated `schedar-server` binary CLI (runs control plane by default, plus `migrate`/`rotate-key`).
#[derive(Debug, Parser)]
#[command(
    name = "schedar-server",
    version,
    about = "Schedar control-plane server (HTTP/UI + gRPC + scheduler)"
)]
pub struct ServerBinCli {
    #[command(flatten)]
    pub global: GlobalArgs,

    #[command(flatten)]
    pub server: ServerArgs,

    #[command(subcommand)]
    pub command: Option<ServerBinCommands>,
}

impl ServerBinCli {
    pub fn parse_with_matches() -> (Self, ArgMatches) {
        let matches = Self::command().get_matches();
        let cli = Self::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
        (cli, matches)
    }

    #[cfg(test)]
    pub fn try_parse_with_matches<I, T>(
        itr: I,
    ) -> std::result::Result<(Self, ArgMatches), clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let matches = Self::command().try_get_matches_from(itr)?;
        let cli = Self::from_arg_matches(&matches)?;
        Ok((cli, matches))
    }
}

#[derive(Debug, Subcommand)]
pub enum ServerBinCommands {
    /// Run database schema migrations and ensure the default namespace exists.
    Migrate(MigrateArgs),
    /// Re-encrypt stored secrets online to a new master key version.
    RotateKey(RotateKeyArgs),
}

/// Dedicated `schedar-worker` binary CLI (worker agent only).
#[derive(Debug, Parser)]
#[command(
    name = "schedar-worker",
    version,
    about = "Schedar remote worker agent"
)]
pub struct WorkerBinCli {
    #[command(flatten)]
    pub global: GlobalArgs,

    #[command(flatten)]
    pub worker: WorkerArgs,
}

impl WorkerBinCli {
    pub fn parse_with_matches() -> (Self, ArgMatches) {
        let matches = Self::command().get_matches();
        let cli = Self::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
        (cli, matches)
    }

    #[cfg(test)]
    pub fn try_parse_with_matches<I, T>(
        itr: I,
    ) -> std::result::Result<(Self, ArgMatches), clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let matches = Self::command().try_get_matches_from(itr)?;
        let cli = Self::from_arg_matches(&matches)?;
        Ok((cli, matches))
    }
}

impl Cli {
    pub fn parse_with_matches() -> (Self, ArgMatches) {
        let matches = Self::command().get_matches();
        let cli = Self::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
        (cli, matches)
    }

    #[cfg(test)]
    pub fn try_parse_with_matches<I, T>(
        itr: I,
    ) -> std::result::Result<(Self, ArgMatches), clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let matches = Self::command().try_get_matches_from(itr)?;
        let cli = Self::from_arg_matches(&matches)?;
        Ok((cli, matches))
    }
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Run control plane (HTTP + gRPC + scheduler) and an embedded worker in one process.
    Standalone(StandaloneArgs),
    /// Run control plane only (HTTP + gRPC + scheduler), without an embedded worker.
    Server(ServerArgs),
    /// Run a standalone worker agent connecting to a scheduler gRPC endpoint.
    Worker(WorkerArgs),
    /// Run database schema migrations and ensure the default namespace exists.
    Migrate(MigrateArgs),
    /// Re-encrypt stored secrets online to a new master key version.
    RotateKey(RotateKeyArgs),
}

/// Optional OIDC / SSO authentication settings shared by `standalone` and `server`.
#[derive(Debug, Clone, Default, Args)]
pub struct OidcArgs {
    /// OIDC issuer URL (enables SSO when set, e.g. `https://keycloak.example.com/realms/schedar`).
    #[arg(long, env = "SCHEDAR_OIDC_ISSUER")]
    pub oidc_issuer: Option<String>,

    /// OIDC client ID.
    #[arg(long, env = "SCHEDAR_OIDC_CLIENT_ID")]
    pub oidc_client_id: Option<String>,

    /// Optional OIDC client secret (omit for public PKCE clients).
    #[arg(long, env = "SCHEDAR_OIDC_CLIENT_SECRET")]
    pub oidc_client_secret: Option<String>,

    /// Optional explicit OIDC callback URL (defaults to `<request-origin>/api/v1/auth/oidc/callback`).
    #[arg(long, env = "SCHEDAR_OIDC_REDIRECT_URL")]
    pub oidc_redirect_url: Option<String>,

    /// Space-separated OAuth2 scopes requested during SSO login.
    #[arg(
        long,
        default_value = "openid profile email",
        env = "SCHEDAR_OIDC_SCOPES"
    )]
    pub oidc_scopes: String,

    /// Expected JWT audience (`aud`); defaults to `--oidc-client-id`.
    #[arg(long, env = "SCHEDAR_OIDC_AUDIENCE")]
    pub oidc_audience: Option<String>,

    /// Display name shown on the Web UI SSO sign-in button.
    #[arg(long, default_value = "SSO", env = "SCHEDAR_OIDC_PROVIDER_NAME")]
    pub oidc_provider_name: String,

    /// Optional override for OIDC authorization endpoint URL.
    #[arg(long, env = "SCHEDAR_OIDC_AUTH_URL")]
    pub oidc_auth_url: Option<String>,

    /// Optional override for OIDC token endpoint URL.
    #[arg(long, env = "SCHEDAR_OIDC_TOKEN_URL")]
    pub oidc_token_url: Option<String>,

    /// Optional override for OIDC userinfo endpoint URL.
    #[arg(long, env = "SCHEDAR_OIDC_USERINFO_URL")]
    pub oidc_userinfo_url: Option<String>,

    /// Optional override for OIDC JWKS endpoint URL.
    #[arg(long, env = "SCHEDAR_OIDC_JWKS_URL")]
    pub oidc_jwks_url: Option<String>,

    /// JWT claim used as the Schedar actor username.
    #[arg(long, default_value = "email", env = "SCHEDAR_OIDC_USERNAME_CLAIM")]
    pub oidc_username_claim: String,

    /// Dotted JWT claim path used for role mapping (e.g. `groups` or `realm_access.roles`).
    #[arg(long, default_value = "groups", env = "SCHEDAR_OIDC_ROLE_CLAIM")]
    pub oidc_role_claim: String,

    /// Role mappings formatted as `claim=role,claim2=role2` (e.g. `sre=admin,devs=operator`).
    #[arg(long, env = "SCHEDAR_OIDC_ROLE_MAP")]
    pub oidc_role_map: Option<String>,

    /// Fallback role when no `oidc_role_map` entry matches (`viewer`, `operator`, or `admin`).
    #[arg(long, env = "SCHEDAR_OIDC_DEFAULT_ROLE")]
    pub oidc_default_role: Option<String>,

    /// Dotted JWT claim path used for namespace scope mapping.
    #[arg(long, default_value = "groups", env = "SCHEDAR_OIDC_NAMESPACE_CLAIM")]
    pub oidc_namespace_claim: String,

    /// Namespace mappings formatted as `claim=ns1|ns2,platform=*`.
    #[arg(long, env = "SCHEDAR_OIDC_NAMESPACE_MAP")]
    pub oidc_namespace_map: Option<String>,

    /// Fallback comma-separated namespaces when no `oidc_namespace_map` entry matches.
    #[arg(long, env = "SCHEDAR_OIDC_DEFAULT_NAMESPACES")]
    pub oidc_default_namespaces: Option<String>,

    /// Secret used to encrypt PKCE state and sign SSO session tokens across replicas.
    #[arg(long, env = "SCHEDAR_OIDC_SESSION_SECRET")]
    pub oidc_session_secret: Option<String>,

    /// Lifetime of issued SSO session tokens in seconds.
    #[arg(long, default_value_t = 28_800, env = "SCHEDAR_OIDC_SESSION_TTL_SECS")]
    pub oidc_session_ttl_secs: i64,
}

#[derive(Debug, Args)]
pub struct StandaloneArgs {
    /// Database connection URL (`sqlite:...` or `postgres://...`).
    #[arg(
        long,
        default_value = DEFAULT_DATABASE_URL,
        env = "SCHEDAR_DATABASE_URL"
    )]
    pub database_url: String,

    /// HTTP REST/UI listen address.
    #[arg(long, default_value = DEFAULT_HTTP_ADDR, env = "SCHEDAR_HTTP_ADDR")]
    pub http_addr: String,

    /// gRPC worker service listen address.
    #[arg(long, default_value = DEFAULT_GRPC_ADDR, env = "SCHEDAR_GRPC_ADDR")]
    pub grpc_addr: String,

    /// Optional explicit scheduler node ID.
    #[arg(long, env = "SCHEDAR_SCHEDULER_ID")]
    pub scheduler_id: Option<String>,

    /// Optional shared bearer token required for worker gRPC authentication.
    #[arg(long, env = "SCHEDAR_WORKER_TOKEN")]
    pub worker_token: Option<String>,

    /// Optional 32-byte master key (64-char hex or base64) for AES-256-GCM secret encryption.
    #[arg(long, env = "SCHEDAR_SECRET_MASTER_KEY")]
    pub secret_master_key: Option<String>,

    /// Optional bootstrap admin bearer token for control-plane REST API authentication.
    #[arg(long, env = "SCHEDAR_ADMIN_TOKEN")]
    pub admin_token: Option<String>,

    /// Enforce authentication and RBAC on control-plane REST API routes.
    #[arg(long, env = "SCHEDAR_AUTH_ENABLED")]
    pub auth_enabled: bool,

    /// Logical key identifying the embedded worker.
    #[arg(long, default_value = "local-worker", env = "SCHEDAR_WORKER_KEY")]
    pub worker_key: String,

    /// Routing group for the embedded worker.
    #[arg(long, default_value = "default", env = "SCHEDAR_WORKER_GROUP")]
    pub worker_group: String,

    /// Maximum concurrent task slots on the embedded worker.
    #[arg(long, default_value_t = 4, env = "SCHEDAR_MAX_SLOTS")]
    pub max_slots: u32,

    /// Optional cold log archive URI (`file:///path` or `s3://bucket/prefix`).
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_URI")]
    pub log_archive_uri: Option<String>,

    /// Optional custom S3 endpoint URL for log archiving (MinIO, R2, LocalStack).
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_ENDPOINT")]
    pub log_archive_s3_endpoint: Option<String>,

    /// AWS region for S3 log archive SigV4 signing.
    #[arg(
        long,
        default_value = "us-east-1",
        env = "SCHEDAR_LOG_ARCHIVE_S3_REGION"
    )]
    pub log_archive_s3_region: String,

    /// Access key ID for S3 log archive.
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_ACCESS_KEY")]
    pub log_archive_s3_access_key: Option<String>,

    /// Secret access key for S3 log archive.
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_SECRET_KEY")]
    pub log_archive_s3_secret_key: Option<String>,

    /// Minimum age in seconds after attempt completion before archiving logs.
    #[arg(long, default_value_t = 3600, env = "SCHEDAR_LOG_ARCHIVE_AFTER_SECS")]
    pub log_archive_after_secs: u64,

    /// Days to retain terminal executions, alert deliveries, and audit logs (`0` disables GC).
    #[arg(long, default_value_t = 0, env = "SCHEDAR_RETENTION_DAYS")]
    pub retention_days: u32,

    #[command(flatten)]
    pub oidc: OidcArgs,
}

#[derive(Debug, Args)]
pub struct ServerArgs {
    /// Database connection URL (`sqlite:...` or `postgres://...`).
    #[arg(
        long,
        default_value = DEFAULT_DATABASE_URL,
        env = "SCHEDAR_DATABASE_URL"
    )]
    pub database_url: String,

    /// HTTP REST/UI listen address.
    #[arg(long, default_value = DEFAULT_HTTP_ADDR, env = "SCHEDAR_HTTP_ADDR")]
    pub http_addr: String,

    /// gRPC worker service listen address.
    #[arg(long, default_value = DEFAULT_GRPC_ADDR, env = "SCHEDAR_GRPC_ADDR")]
    pub grpc_addr: String,

    /// Optional advertised gRPC address stored in `scheduler_nodes`.
    #[arg(long, env = "SCHEDAR_ADVERTISE_ADDR")]
    pub advertise_addr: Option<String>,

    /// Optional explicit scheduler node ID.
    #[arg(long, env = "SCHEDAR_SCHEDULER_ID")]
    pub scheduler_id: Option<String>,

    /// Optional shared bearer token required for worker gRPC authentication.
    #[arg(long, env = "SCHEDAR_WORKER_TOKEN")]
    pub worker_token: Option<String>,

    /// Optional 32-byte master key (64-char hex or base64) for AES-256-GCM secret encryption.
    #[arg(long, env = "SCHEDAR_SECRET_MASTER_KEY")]
    pub secret_master_key: Option<String>,

    /// Optional bootstrap admin bearer token for control-plane REST API authentication.
    #[arg(long, env = "SCHEDAR_ADMIN_TOKEN")]
    pub admin_token: Option<String>,

    /// Enforce authentication and RBAC on control-plane REST API routes.
    #[arg(long, env = "SCHEDAR_AUTH_ENABLED")]
    pub auth_enabled: bool,

    /// Optional PEM certificate path enabling TLS on the gRPC worker endpoint.
    #[arg(long, env = "SCHEDAR_GRPC_TLS_CERT")]
    pub grpc_tls_cert: Option<String>,

    /// Optional PEM private key path enabling TLS on the gRPC worker endpoint.
    #[arg(long, env = "SCHEDAR_GRPC_TLS_KEY")]
    pub grpc_tls_key: Option<String>,

    /// Optional PEM CA bundle path requiring worker client certificates (mTLS).
    #[arg(long, env = "SCHEDAR_GRPC_CLIENT_CA")]
    pub grpc_client_ca: Option<String>,

    /// Optional cold log archive URI (`file:///path` or `s3://bucket/prefix`).
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_URI")]
    pub log_archive_uri: Option<String>,

    /// Optional custom S3 endpoint URL for log archiving (MinIO, R2, LocalStack).
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_ENDPOINT")]
    pub log_archive_s3_endpoint: Option<String>,

    /// AWS region for S3 log archive SigV4 signing.
    #[arg(
        long,
        default_value = "us-east-1",
        env = "SCHEDAR_LOG_ARCHIVE_S3_REGION"
    )]
    pub log_archive_s3_region: String,

    /// Access key ID for S3 log archive.
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_ACCESS_KEY")]
    pub log_archive_s3_access_key: Option<String>,

    /// Secret access key for S3 log archive.
    #[arg(long, env = "SCHEDAR_LOG_ARCHIVE_S3_SECRET_KEY")]
    pub log_archive_s3_secret_key: Option<String>,

    /// Minimum age in seconds after attempt completion before archiving logs.
    #[arg(long, default_value_t = 3600, env = "SCHEDAR_LOG_ARCHIVE_AFTER_SECS")]
    pub log_archive_after_secs: u64,

    /// Days to retain terminal executions, alert deliveries, and audit logs (`0` disables GC).
    #[arg(long, default_value_t = 0, env = "SCHEDAR_RETENTION_DAYS")]
    pub retention_days: u32,

    #[command(flatten)]
    pub oidc: OidcArgs,
}

#[derive(Debug, Args)]
pub struct WorkerArgs {
    /// Scheduler gRPC endpoint URL.
    #[arg(long, default_value = DEFAULT_GRPC_URL, env = "SCHEDAR_SERVER")]
    pub server: String,

    /// Optional stable logical identifier for this worker (defaults to `worker-<hostname>`).
    #[arg(long, env = "SCHEDAR_WORKER_KEY")]
    pub worker_key: Option<String>,

    /// Routing group name.
    #[arg(long, default_value = "default", env = "SCHEDAR_WORKER_GROUP")]
    pub group: String,

    /// Comma-separated routing tags (e.g. `linux,gpu`).
    #[arg(long, env = "SCHEDAR_WORKER_TAGS")]
    pub tags: Option<String>,

    /// Maximum concurrent task slots.
    #[arg(long, default_value_t = 4, env = "SCHEDAR_MAX_SLOTS")]
    pub max_slots: u32,

    /// Optional bearer token for gRPC authentication.
    #[arg(long, env = "SCHEDAR_WORKER_TOKEN")]
    pub token: Option<String>,

    /// Optional PEM CA certificate bundle to verify the scheduler gRPC server certificate.
    #[arg(long, env = "SCHEDAR_TLS_CA")]
    pub tls_ca: Option<String>,

    /// Optional PEM client certificate path for mTLS.
    #[arg(long, env = "SCHEDAR_TLS_CERT")]
    pub tls_cert: Option<String>,

    /// Optional PEM client private key path for mTLS.
    #[arg(long, env = "SCHEDAR_TLS_KEY")]
    pub tls_key: Option<String>,

    /// Optional TLS server name (SNI) override.
    #[arg(long, env = "SCHEDAR_TLS_DOMAIN")]
    pub tls_domain: Option<String>,

    /// Comma-separated list of supported executors.
    #[arg(long, default_value = "shell,http", env = "SCHEDAR_WORKER_EXECUTORS")]
    pub executors: String,

    /// Graceful shutdown wait period in milliseconds for in-flight tasks.
    #[arg(long, default_value_t = 30_000, env = "SCHEDAR_SHUTDOWN_GRACE_MS")]
    pub shutdown_grace_ms: u64,
}

#[derive(Debug, Args)]
pub struct MigrateArgs {
    /// Database connection URL (`sqlite:...` or `postgres://...`).
    #[arg(
        long,
        default_value = DEFAULT_DATABASE_URL,
        env = "SCHEDAR_DATABASE_URL"
    )]
    pub database_url: String,
}

#[derive(Debug, Args)]
pub struct RotateKeyArgs {
    /// Database connection URL (`sqlite:...` or `postgres://...`).
    #[arg(
        long,
        default_value = DEFAULT_DATABASE_URL,
        env = "SCHEDAR_DATABASE_URL"
    )]
    pub database_url: String,

    /// Multi-version master key ring (e.g. `v2:<key2>,v1:<key1>`).
    #[arg(long, env = "SCHEDAR_SECRET_MASTER_KEY")]
    pub secret_master_key: Option<String>,

    /// Target master key version to re-encrypt secrets to (defaults to highest version in ring).
    #[arg(long)]
    pub target_version: Option<i32>,

    /// Maximum secrets scanned per batch.
    #[arg(long, default_value_t = 100)]
    pub batch_size: i64,

    /// Verify decrypt + re-encrypt in memory without writing changes to the database.
    #[arg(long)]
    pub dry_run: bool,
}

pub fn parse_tags(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub fn parse_executors(raw: &str) -> Result<Vec<ExecutorType>> {
    let mut executors = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let exec = ExecutorType::from_str(&part.to_ascii_lowercase())
            .with_context(|| format!("unsupported executor type `{part}`"))?;
        if !executors.contains(&exec) {
            executors.push(exec);
        }
    }
    if executors.is_empty() {
        bail!("at least one executor type must be specified");
    }
    Ok(executors)
}

pub fn normalize_optional_token(token: Option<String>) -> Option<String> {
    token.and_then(|t| {
        let trimmed = t.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_standalone_defaults_and_overrides() {
        let cli = Cli::try_parse_from(["schedar", "standalone"]).unwrap();
        assert_eq!(cli.global.log_level, "info");
        match cli.command {
            Commands::Standalone(args) => {
                assert_eq!(args.database_url, DEFAULT_DATABASE_URL);
                assert_eq!(args.http_addr, DEFAULT_HTTP_ADDR);
                assert_eq!(args.grpc_addr, DEFAULT_GRPC_ADDR);
                assert_eq!(args.scheduler_id, None);
                assert_eq!(args.worker_token, None);
                assert_eq!(args.worker_key, "local-worker");
                assert_eq!(args.worker_group, "default");
                assert_eq!(args.max_slots, 4);
            }
            other => panic!("expected standalone, got {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "schedar",
            "--log-level",
            "debug",
            "standalone",
            "--database-url",
            "sqlite::memory:",
            "--http-addr",
            "0.0.0.0:9090",
            "--grpc-addr",
            "0.0.0.0:50061",
            "--scheduler-id",
            "sched-1",
            "--worker-token",
            "secret",
            "--worker-key",
            "embedded-1",
            "--worker-group",
            "batch",
            "--max-slots",
            "8",
        ])
        .unwrap();
        assert_eq!(cli.global.log_level, "debug");
        match cli.command {
            Commands::Standalone(args) => {
                assert_eq!(args.database_url, "sqlite::memory:");
                assert_eq!(args.http_addr, "0.0.0.0:9090");
                assert_eq!(args.grpc_addr, "0.0.0.0:50061");
                assert_eq!(args.scheduler_id.as_deref(), Some("sched-1"));
                assert_eq!(args.worker_token.as_deref(), Some("secret"));
                assert_eq!(args.worker_key, "embedded-1");
                assert_eq!(args.worker_group, "batch");
                assert_eq!(args.max_slots, 8);
            }
            other => panic!("expected standalone, got {other:?}"),
        }
    }

    #[test]
    fn parse_server_subcommand() {
        let cli = Cli::try_parse_from([
            "schedar",
            "server",
            "--database-url",
            "postgres://user:pass@localhost:5432/schedar",
            "--http-addr",
            "0.0.0.0:8080",
            "--grpc-addr",
            "0.0.0.0:50051",
            "--advertise-addr",
            "10.0.0.10:50051",
            "--scheduler-id",
            "ctrl-1",
            "--worker-token",
            "tok",
        ])
        .unwrap();
        match cli.command {
            Commands::Server(args) => {
                assert_eq!(
                    args.database_url,
                    "postgres://user:pass@localhost:5432/schedar"
                );
                assert_eq!(args.advertise_addr.as_deref(), Some("10.0.0.10:50051"));
                assert_eq!(args.scheduler_id.as_deref(), Some("ctrl-1"));
                assert_eq!(args.worker_token.as_deref(), Some("tok"));
            }
            other => panic!("expected server, got {other:?}"),
        }
    }

    #[test]
    fn parse_worker_subcommand() {
        let cli = Cli::try_parse_from([
            "schedar",
            "worker",
            "--server",
            "http://schedar:50051",
            "--worker-key",
            "w-01",
            "--group",
            "gpu",
            "--tags",
            "linux,a100",
            "--max-slots",
            "16",
            "--token",
            "abc",
            "--executors",
            "shell,http",
            "--shutdown-grace-ms",
            "15000",
        ])
        .unwrap();
        match cli.command {
            Commands::Worker(args) => {
                assert_eq!(args.server, "http://schedar:50051");
                assert_eq!(args.worker_key.as_deref(), Some("w-01"));
                assert_eq!(args.group, "gpu");
                assert_eq!(parse_tags(args.tags.as_deref()), vec!["linux", "a100"]);
                assert_eq!(args.max_slots, 16);
                assert_eq!(args.token.as_deref(), Some("abc"));
                assert_eq!(
                    parse_executors(&args.executors).unwrap(),
                    vec![ExecutorType::Shell, ExecutorType::Http]
                );
                assert_eq!(args.shutdown_grace_ms, 15_000);
            }
            other => panic!("expected worker, got {other:?}"),
        }
    }

    #[test]
    fn parse_migrate_subcommand() {
        let cli = Cli::try_parse_from(["schedar", "migrate"]).unwrap();
        match cli.command {
            Commands::Migrate(args) => {
                assert_eq!(args.database_url, DEFAULT_DATABASE_URL);
            }
            other => panic!("expected migrate, got {other:?}"),
        }
    }

    #[test]
    fn parse_executors_deduplicates_and_rejects_invalid() {
        assert_eq!(
            parse_executors("Shell, http, shell").unwrap(),
            vec![ExecutorType::Shell, ExecutorType::Http]
        );
        assert!(parse_executors("").is_err());
        assert!(parse_executors("unknown").is_err());
    }
}
