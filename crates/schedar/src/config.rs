//! YAML/TOML runtime configuration loader and CLI precedence merger (`--config`).
//!
//! Effective precedence (highest to lowest):
//! 1. Explicit CLI flag (`ValueSource::CommandLine`)
//! 2. Explicit environment variable (`ValueSource::EnvVariable`)
//! 3. Value from `--config` / `SCHEDAR_CONFIG` (with `${VAR}` / `${VAR:-default}` interpolation)
//! 4. Built-in `clap` default

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context as _, Result};
use clap::parser::ValueSource;
use clap::ArgMatches;
use schedar_core::substitute_env_vars;
use serde::Deserialize;

use crate::cli::{
    Cli, Commands, GlobalArgs, MigrateArgs, OidcArgs, RotateKeyArgs, ServerArgs, ServerBinCli,
    ServerBinCommands, StandaloneArgs, WorkerArgs, WorkerBinCli,
};

/// Supported runtime configuration file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    Yaml,
    Toml,
}

impl ConfigFormat {
    pub fn from_path(path: &Path) -> Result<Self> {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase);
        match ext.as_deref() {
            Some("yml" | "yaml") => Ok(Self::Yaml),
            Some("toml") => Ok(Self::Toml),
            Some(other) => bail!(
                "unsupported config file extension `.{other}` for `{}` (expected .yml, .yaml, or .toml)",
                path.display()
            ),
            None => bail!(
                "cannot infer config file format for `{}` (expected .yml, .yaml, or .toml)",
                path.display()
            ),
        }
    }
}

/// Top-level runtime configuration file schema.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub log_level: Option<String>,
    pub telemetry: TelemetryFileConfig,
    pub database: DatabaseFileConfig,
    pub server: ServerFileConfig,
    pub worker: WorkerFileConfig,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TelemetryFileConfig {
    pub otlp_endpoint: Option<String>,
    pub otlp_service_name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DatabaseFileConfig {
    pub url: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerFileConfig {
    pub http_addr: Option<String>,
    pub grpc_addr: Option<String>,
    pub advertise_addr: Option<String>,
    pub scheduler_id: Option<String>,
    pub worker_token: Option<String>,
    pub retention_days: Option<u32>,
    pub auth: AuthFileConfig,
    pub grpc_tls: GrpcTlsFileConfig,
    pub log_archive: LogArchiveFileConfig,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthFileConfig {
    pub enabled: Option<bool>,
    pub admin_token: Option<String>,
    pub secret_master_key: Option<String>,
    pub oidc: OidcFileConfig,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OidcFileConfig {
    pub issuer: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub redirect_url: Option<String>,
    pub scopes: Option<String>,
    pub audience: Option<String>,
    pub provider_name: Option<String>,
    pub auth_url: Option<String>,
    pub token_url: Option<String>,
    pub userinfo_url: Option<String>,
    pub jwks_url: Option<String>,
    pub username_claim: Option<String>,
    pub role_claim: Option<String>,
    pub role_map: Option<RoleMapValue>,
    pub default_role: Option<String>,
    pub namespace_claim: Option<String>,
    pub namespace_map: Option<NamespaceMapValue>,
    pub default_namespaces: Option<StringOrList>,
    pub session_secret: Option<String>,
    pub session_ttl_secs: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GrpcTlsFileConfig {
    pub cert: Option<String>,
    pub key: Option<String>,
    pub client_ca: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogArchiveFileConfig {
    pub uri: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_region: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub after_secs: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerFileConfig {
    pub server: Option<String>,
    pub key: Option<String>,
    pub group: Option<String>,
    pub tags: Option<StringOrList>,
    pub max_slots: Option<u32>,
    pub token: Option<String>,
    pub executors: Option<StringOrList>,
    pub shutdown_grace_ms: Option<u64>,
    pub tls: WorkerTlsFileConfig,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerTlsFileConfig {
    pub ca: Option<String>,
    pub cert: Option<String>,
    pub key: Option<String>,
    pub domain: Option<String>,
}

/// Accepts either a delimited string or a YAML/TOML sequence of strings.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum StringOrList {
    Raw(String),
    List(Vec<String>),
}

impl StringOrList {
    fn to_joined(&self, sep: char) -> Option<String> {
        let joined = match self {
            Self::Raw(raw) => raw
                .split([',', '|'])
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(&sep.to_string()),
            Self::List(items) => items
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(&sep.to_string()),
        };
        if joined.is_empty() {
            None
        } else {
            Some(joined)
        }
    }

    pub fn to_comma_joined(&self) -> Option<String> {
        self.to_joined(',')
    }

    pub fn to_pipe_joined(&self) -> Option<String> {
        self.to_joined('|')
    }
}

/// Accepts either `"claim=role,..."` or a structured mapping `{ claim: role }`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum RoleMapValue {
    Raw(String),
    Map(BTreeMap<String, String>),
}

impl RoleMapValue {
    pub fn to_canonical_string(&self) -> Option<String> {
        match self {
            Self::Raw(raw) => non_empty(Some(raw)),
            Self::Map(map) => {
                let entries: Vec<String> = map
                    .iter()
                    .filter_map(|(k, v)| {
                        let k = k.trim();
                        let v = v.trim();
                        if k.is_empty() || v.is_empty() {
                            None
                        } else {
                            Some(format!("{k}={v}"))
                        }
                    })
                    .collect();
                if entries.is_empty() {
                    None
                } else {
                    Some(entries.join(","))
                }
            }
        }
    }
}

/// Accepts either `"claim=ns1|ns2,..."` or a structured mapping `{ claim: [ns1, ns2] }`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum NamespaceMapValue {
    Raw(String),
    Map(BTreeMap<String, StringOrList>),
}

impl NamespaceMapValue {
    pub fn to_canonical_string(&self) -> Option<String> {
        match self {
            Self::Raw(raw) => non_empty(Some(raw)),
            Self::Map(map) => {
                let entries: Vec<String> = map
                    .iter()
                    .filter_map(|(k, v)| {
                        let k = k.trim();
                        let ns = v.to_pipe_joined()?;
                        if k.is_empty() {
                            None
                        } else {
                            Some(format!("{k}={ns}"))
                        }
                    })
                    .collect();
                if entries.is_empty() {
                    None
                } else {
                    Some(entries.join(","))
                }
            }
        }
    }
}

/// Loads `--config` / `SCHEDAR_CONFIG` (when set) and merges it into `cli`
/// without overriding explicit CLI flags or environment variables.
pub fn apply_config(cli: Cli, matches: &ArgMatches) -> Result<Cli> {
    let Some(path) = cli.global.config.clone() else {
        return Ok(cli);
    };
    let file_cfg = load_config_file(&path)?;
    Ok(apply_file_config(cli, matches, &file_cfg))
}

/// Loads `--config` / `SCHEDAR_CONFIG` (when set) and merges it into `ServerBinCli`.
pub fn apply_server_bin_config(cli: ServerBinCli, matches: &ArgMatches) -> Result<ServerBinCli> {
    let Some(path) = cli.global.config.clone() else {
        return Ok(cli);
    };
    let file_cfg = load_config_file(&path)?;
    Ok(apply_server_bin_file_config(cli, matches, &file_cfg))
}

/// Loads `--config` / `SCHEDAR_CONFIG` (when set) and merges it into `WorkerBinCli`.
pub fn apply_worker_bin_config(cli: WorkerBinCli, matches: &ArgMatches) -> Result<WorkerBinCli> {
    let Some(path) = cli.global.config.clone() else {
        return Ok(cli);
    };
    let file_cfg = load_config_file(&path)?;
    Ok(apply_worker_bin_file_config(cli, matches, &file_cfg))
}

/// Reads and parses a YAML or TOML configuration file using process env vars for interpolation.
pub fn load_config_file(path: &Path) -> Result<FileConfig> {
    let format = ConfigFormat::from_path(path)?;
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read config file `{}`", path.display()))?;
    parse_config_str(&raw, format, |key| std::env::var(key).ok())
        .with_context(|| format!("failed to parse config file `{}`", path.display()))
}

/// Expands `${VAR}` / `${VAR:-default}` / `$$` placeholders and deserializes `FileConfig`.
pub fn parse_config_str<F>(raw: &str, format: ConfigFormat, env_lookup: F) -> Result<FileConfig>
where
    F: Fn(&str) -> Option<String>,
{
    let expanded = substitute_env_vars(raw, env_lookup)
        .map_err(|e| anyhow::anyhow!("environment variable interpolation failed: {e}"))?;
    match format {
        ConfigFormat::Yaml => {
            serde_yml::from_str::<FileConfig>(&expanded).context("invalid YAML configuration")
        }
        ConfigFormat::Toml => {
            toml::from_str::<FileConfig>(&expanded).context("invalid TOML configuration")
        }
    }
}

/// Merges a parsed [`FileConfig`] into `cli`, preserving any values explicitly
/// provided via CLI flags or environment variables.
pub fn apply_file_config(mut cli: Cli, matches: &ArgMatches, cfg: &FileConfig) -> Cli {
    let sub_matches = matches.subcommand().map(|(_, m)| m);
    apply_global(&mut cli.global, matches, sub_matches, cfg);

    let Some(sub) = sub_matches else {
        return cli;
    };

    match &mut cli.command {
        Commands::Standalone(args) => apply_standalone_args(sub, cfg, args),
        Commands::Server(args) => apply_server_args(sub, cfg, args),
        Commands::Worker(args) => apply_worker_args(sub, cfg, args),
        Commands::Migrate(args) => apply_migrate_args(sub, cfg, args),
        Commands::RotateKey(args) => apply_rotate_key_args(sub, cfg, args),
    }

    cli
}

/// Merges a parsed [`FileConfig`] into `ServerBinCli`.
pub fn apply_server_bin_file_config(
    mut cli: ServerBinCli,
    matches: &ArgMatches,
    cfg: &FileConfig,
) -> ServerBinCli {
    let sub_matches = matches.subcommand().map(|(_, m)| m);
    apply_global(&mut cli.global, matches, sub_matches, cfg);

    match (&mut cli.command, sub_matches) {
        (None, _) => apply_server_args(matches, cfg, &mut cli.server),
        (Some(ServerBinCommands::Migrate(args)), Some(sub)) => apply_migrate_args(sub, cfg, args),
        (Some(ServerBinCommands::RotateKey(args)), Some(sub)) => {
            apply_rotate_key_args(sub, cfg, args)
        }
        _ => {}
    }

    cli
}

/// Merges a parsed [`FileConfig`] into `WorkerBinCli`.
pub fn apply_worker_bin_file_config(
    mut cli: WorkerBinCli,
    matches: &ArgMatches,
    cfg: &FileConfig,
) -> WorkerBinCli {
    apply_global(&mut cli.global, matches, None, cfg);
    apply_worker_args(matches, cfg, &mut cli.worker);
    cli
}

fn apply_global(
    global: &mut GlobalArgs,
    root: &ArgMatches,
    sub: Option<&ArgMatches>,
    cfg: &FileConfig,
) {
    if !is_global_explicit(root, sub, "log_level") {
        if let Some(v) = non_empty(cfg.log_level.as_ref()) {
            global.log_level = v;
        }
    }
    if !is_global_explicit(root, sub, "otlp_endpoint") {
        if let Some(v) = non_empty(cfg.telemetry.otlp_endpoint.as_ref()) {
            global.otlp_endpoint = Some(v);
        }
    }
    if !is_global_explicit(root, sub, "otlp_service_name") {
        if let Some(v) = non_empty(cfg.telemetry.otlp_service_name.as_ref()) {
            global.otlp_service_name = v;
        }
    }
}

fn apply_standalone_args(sub: &ArgMatches, cfg: &FileConfig, args: &mut StandaloneArgs) {
    apply_str(
        sub,
        "database_url",
        cfg.database.url.as_ref(),
        &mut args.database_url,
    );
    apply_str(
        sub,
        "http_addr",
        cfg.server.http_addr.as_ref(),
        &mut args.http_addr,
    );
    apply_str(
        sub,
        "grpc_addr",
        cfg.server.grpc_addr.as_ref(),
        &mut args.grpc_addr,
    );
    apply_opt_str(
        sub,
        "scheduler_id",
        cfg.server.scheduler_id.as_ref(),
        &mut args.scheduler_id,
    );
    apply_opt_str(
        sub,
        "worker_token",
        cfg.server.worker_token.as_ref(),
        &mut args.worker_token,
    );
    apply_opt_str(
        sub,
        "secret_master_key",
        cfg.server.auth.secret_master_key.as_ref(),
        &mut args.secret_master_key,
    );
    apply_opt_str(
        sub,
        "admin_token",
        cfg.server.auth.admin_token.as_ref(),
        &mut args.admin_token,
    );
    apply_bool(
        sub,
        "auth_enabled",
        cfg.server.auth.enabled,
        &mut args.auth_enabled,
    );
    apply_str(
        sub,
        "worker_key",
        cfg.worker.key.as_ref(),
        &mut args.worker_key,
    );
    apply_str(
        sub,
        "worker_group",
        cfg.worker.group.as_ref(),
        &mut args.worker_group,
    );
    apply_copy(sub, "max_slots", cfg.worker.max_slots, &mut args.max_slots);
    apply_opt_str(
        sub,
        "log_archive_uri",
        cfg.server.log_archive.uri.as_ref(),
        &mut args.log_archive_uri,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_endpoint",
        cfg.server.log_archive.s3_endpoint.as_ref(),
        &mut args.log_archive_s3_endpoint,
    );
    apply_str(
        sub,
        "log_archive_s3_region",
        cfg.server.log_archive.s3_region.as_ref(),
        &mut args.log_archive_s3_region,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_access_key",
        cfg.server.log_archive.s3_access_key.as_ref(),
        &mut args.log_archive_s3_access_key,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_secret_key",
        cfg.server.log_archive.s3_secret_key.as_ref(),
        &mut args.log_archive_s3_secret_key,
    );
    apply_copy(
        sub,
        "log_archive_after_secs",
        cfg.server.log_archive.after_secs,
        &mut args.log_archive_after_secs,
    );
    apply_copy(
        sub,
        "retention_days",
        cfg.server.retention_days,
        &mut args.retention_days,
    );
    apply_oidc(sub, &cfg.server.auth.oidc, &mut args.oidc);
}

fn apply_server_args(sub: &ArgMatches, cfg: &FileConfig, args: &mut ServerArgs) {
    apply_str(
        sub,
        "database_url",
        cfg.database.url.as_ref(),
        &mut args.database_url,
    );
    apply_str(
        sub,
        "http_addr",
        cfg.server.http_addr.as_ref(),
        &mut args.http_addr,
    );
    apply_str(
        sub,
        "grpc_addr",
        cfg.server.grpc_addr.as_ref(),
        &mut args.grpc_addr,
    );
    apply_opt_str(
        sub,
        "advertise_addr",
        cfg.server.advertise_addr.as_ref(),
        &mut args.advertise_addr,
    );
    apply_opt_str(
        sub,
        "scheduler_id",
        cfg.server.scheduler_id.as_ref(),
        &mut args.scheduler_id,
    );
    apply_opt_str(
        sub,
        "worker_token",
        cfg.server.worker_token.as_ref(),
        &mut args.worker_token,
    );
    apply_opt_str(
        sub,
        "secret_master_key",
        cfg.server.auth.secret_master_key.as_ref(),
        &mut args.secret_master_key,
    );
    apply_opt_str(
        sub,
        "admin_token",
        cfg.server.auth.admin_token.as_ref(),
        &mut args.admin_token,
    );
    apply_bool(
        sub,
        "auth_enabled",
        cfg.server.auth.enabled,
        &mut args.auth_enabled,
    );
    apply_opt_str(
        sub,
        "grpc_tls_cert",
        cfg.server.grpc_tls.cert.as_ref(),
        &mut args.grpc_tls_cert,
    );
    apply_opt_str(
        sub,
        "grpc_tls_key",
        cfg.server.grpc_tls.key.as_ref(),
        &mut args.grpc_tls_key,
    );
    apply_opt_str(
        sub,
        "grpc_client_ca",
        cfg.server.grpc_tls.client_ca.as_ref(),
        &mut args.grpc_client_ca,
    );
    apply_opt_str(
        sub,
        "log_archive_uri",
        cfg.server.log_archive.uri.as_ref(),
        &mut args.log_archive_uri,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_endpoint",
        cfg.server.log_archive.s3_endpoint.as_ref(),
        &mut args.log_archive_s3_endpoint,
    );
    apply_str(
        sub,
        "log_archive_s3_region",
        cfg.server.log_archive.s3_region.as_ref(),
        &mut args.log_archive_s3_region,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_access_key",
        cfg.server.log_archive.s3_access_key.as_ref(),
        &mut args.log_archive_s3_access_key,
    );
    apply_opt_str(
        sub,
        "log_archive_s3_secret_key",
        cfg.server.log_archive.s3_secret_key.as_ref(),
        &mut args.log_archive_s3_secret_key,
    );
    apply_copy(
        sub,
        "log_archive_after_secs",
        cfg.server.log_archive.after_secs,
        &mut args.log_archive_after_secs,
    );
    apply_copy(
        sub,
        "retention_days",
        cfg.server.retention_days,
        &mut args.retention_days,
    );
    apply_oidc(sub, &cfg.server.auth.oidc, &mut args.oidc);
}

fn apply_worker_args(sub: &ArgMatches, cfg: &FileConfig, args: &mut WorkerArgs) {
    apply_str(sub, "server", cfg.worker.server.as_ref(), &mut args.server);
    apply_opt_str(
        sub,
        "worker_key",
        cfg.worker.key.as_ref(),
        &mut args.worker_key,
    );
    apply_str(sub, "group", cfg.worker.group.as_ref(), &mut args.group);
    if !is_explicit(sub, "tags") {
        if let Some(joined) = cfg
            .worker
            .tags
            .as_ref()
            .and_then(StringOrList::to_comma_joined)
        {
            args.tags = Some(joined);
        }
    }
    apply_copy(sub, "max_slots", cfg.worker.max_slots, &mut args.max_slots);
    // Fall back to `server.worker_token` so one unified config file works for both roles.
    let worker_token = cfg
        .worker
        .token
        .as_ref()
        .filter(|s| !s.trim().is_empty())
        .or(cfg.server.worker_token.as_ref());
    apply_opt_str(sub, "token", worker_token, &mut args.token);
    apply_opt_str(sub, "tls_ca", cfg.worker.tls.ca.as_ref(), &mut args.tls_ca);
    apply_opt_str(
        sub,
        "tls_cert",
        cfg.worker.tls.cert.as_ref(),
        &mut args.tls_cert,
    );
    apply_opt_str(
        sub,
        "tls_key",
        cfg.worker.tls.key.as_ref(),
        &mut args.tls_key,
    );
    apply_opt_str(
        sub,
        "tls_domain",
        cfg.worker.tls.domain.as_ref(),
        &mut args.tls_domain,
    );
    if !is_explicit(sub, "executors") {
        if let Some(joined) = cfg
            .worker
            .executors
            .as_ref()
            .and_then(StringOrList::to_comma_joined)
        {
            args.executors = joined;
        }
    }
    apply_copy(
        sub,
        "shutdown_grace_ms",
        cfg.worker.shutdown_grace_ms,
        &mut args.shutdown_grace_ms,
    );
}

fn apply_migrate_args(sub: &ArgMatches, cfg: &FileConfig, args: &mut MigrateArgs) {
    apply_str(
        sub,
        "database_url",
        cfg.database.url.as_ref(),
        &mut args.database_url,
    );
}

fn apply_rotate_key_args(sub: &ArgMatches, cfg: &FileConfig, args: &mut RotateKeyArgs) {
    apply_str(
        sub,
        "database_url",
        cfg.database.url.as_ref(),
        &mut args.database_url,
    );
    apply_opt_str(
        sub,
        "secret_master_key",
        cfg.server.auth.secret_master_key.as_ref(),
        &mut args.secret_master_key,
    );
}

fn apply_oidc(sub: &ArgMatches, cfg: &OidcFileConfig, target: &mut OidcArgs) {
    apply_opt_str(
        sub,
        "oidc_issuer",
        cfg.issuer.as_ref(),
        &mut target.oidc_issuer,
    );
    apply_opt_str(
        sub,
        "oidc_client_id",
        cfg.client_id.as_ref(),
        &mut target.oidc_client_id,
    );
    apply_opt_str(
        sub,
        "oidc_client_secret",
        cfg.client_secret.as_ref(),
        &mut target.oidc_client_secret,
    );
    apply_opt_str(
        sub,
        "oidc_redirect_url",
        cfg.redirect_url.as_ref(),
        &mut target.oidc_redirect_url,
    );
    apply_str(
        sub,
        "oidc_scopes",
        cfg.scopes.as_ref(),
        &mut target.oidc_scopes,
    );
    apply_opt_str(
        sub,
        "oidc_audience",
        cfg.audience.as_ref(),
        &mut target.oidc_audience,
    );
    apply_str(
        sub,
        "oidc_provider_name",
        cfg.provider_name.as_ref(),
        &mut target.oidc_provider_name,
    );
    apply_opt_str(
        sub,
        "oidc_auth_url",
        cfg.auth_url.as_ref(),
        &mut target.oidc_auth_url,
    );
    apply_opt_str(
        sub,
        "oidc_token_url",
        cfg.token_url.as_ref(),
        &mut target.oidc_token_url,
    );
    apply_opt_str(
        sub,
        "oidc_userinfo_url",
        cfg.userinfo_url.as_ref(),
        &mut target.oidc_userinfo_url,
    );
    apply_opt_str(
        sub,
        "oidc_jwks_url",
        cfg.jwks_url.as_ref(),
        &mut target.oidc_jwks_url,
    );
    apply_str(
        sub,
        "oidc_username_claim",
        cfg.username_claim.as_ref(),
        &mut target.oidc_username_claim,
    );
    apply_str(
        sub,
        "oidc_role_claim",
        cfg.role_claim.as_ref(),
        &mut target.oidc_role_claim,
    );
    if !is_explicit(sub, "oidc_role_map") {
        if let Some(v) = cfg
            .role_map
            .as_ref()
            .and_then(RoleMapValue::to_canonical_string)
        {
            target.oidc_role_map = Some(v);
        }
    }
    apply_opt_str(
        sub,
        "oidc_default_role",
        cfg.default_role.as_ref(),
        &mut target.oidc_default_role,
    );
    apply_str(
        sub,
        "oidc_namespace_claim",
        cfg.namespace_claim.as_ref(),
        &mut target.oidc_namespace_claim,
    );
    if !is_explicit(sub, "oidc_namespace_map") {
        if let Some(v) = cfg
            .namespace_map
            .as_ref()
            .and_then(NamespaceMapValue::to_canonical_string)
        {
            target.oidc_namespace_map = Some(v);
        }
    }
    if !is_explicit(sub, "oidc_default_namespaces") {
        if let Some(v) = cfg
            .default_namespaces
            .as_ref()
            .and_then(StringOrList::to_comma_joined)
        {
            target.oidc_default_namespaces = Some(v);
        }
    }
    apply_opt_str(
        sub,
        "oidc_session_secret",
        cfg.session_secret.as_ref(),
        &mut target.oidc_session_secret,
    );
    apply_copy(
        sub,
        "oidc_session_ttl_secs",
        cfg.session_ttl_secs,
        &mut target.oidc_session_ttl_secs,
    );
}

fn is_explicit(matches: &ArgMatches, id: &str) -> bool {
    matches!(
        matches.value_source(id),
        Some(ValueSource::CommandLine | ValueSource::EnvVariable)
    )
}

fn is_global_explicit(root: &ArgMatches, sub: Option<&ArgMatches>, id: &str) -> bool {
    is_explicit(root, id) || sub.is_some_and(|m| is_explicit(m, id))
}

fn non_empty(value: Option<&String>) -> Option<String> {
    value.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn apply_str(matches: &ArgMatches, id: &str, value: Option<&String>, target: &mut String) {
    if !is_explicit(matches, id) {
        if let Some(v) = non_empty(value) {
            *target = v;
        }
    }
}

fn apply_opt_str(
    matches: &ArgMatches,
    id: &str,
    value: Option<&String>,
    target: &mut Option<String>,
) {
    if !is_explicit(matches, id) {
        if let Some(v) = non_empty(value) {
            *target = Some(v);
        }
    }
}

fn apply_bool(matches: &ArgMatches, id: &str, value: Option<bool>, target: &mut bool) {
    if !is_explicit(matches, id) {
        if let Some(v) = value {
            *target = v;
        }
    }
}

fn apply_copy<T: Copy>(matches: &ArgMatches, id: &str, value: Option<T>, target: &mut T) {
    if !is_explicit(matches, id) {
        if let Some(v) = value {
            *target = v;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{DEFAULT_DATABASE_URL, DEFAULT_GRPC_ADDR, DEFAULT_HTTP_ADDR};

    #[test]
    fn yaml_env_interpolation_and_structured_values() {
        let raw = r#"
log_level: debug
telemetry:
  otlp_endpoint: "http://otel:4318"
  otlp_service_name: schedar-prod
database:
  url: "postgres://${DB_USER:-schedar}:${DB_PASS}@db:5432/schedar"
server:
  http_addr: 0.0.0.0:18080
  grpc_addr: 0.0.0.0:50061
  worker_token: "${WORKER_TOKEN}"
  retention_days: 14
  auth:
    enabled: true
    admin_token: "adm-$$secret"
    secret_master_key: "${EMPTY_KEY:-}"
    oidc:
      issuer: https://idp.example.com
      client_id: schedar
      role_map:
        sre: admin
        devs: operator
      namespace_map:
        platform: "*"
        analytics:
          - data
          - bi
      default_namespaces:
        - default
        - shared
      session_ttl_secs: 7200
  grpc_tls:
    cert: /etc/schedar/server.crt
    key: /etc/schedar/server.key
    client_ca: /etc/schedar/ca.crt
  log_archive:
    uri: s3://logs/schedar
    s3_region: ap-east-1
    after_secs: 900
worker:
  server: http://nginx:50051
  key: worker-cfg
  group: batch
  tags:
    - linux
    - gpu
  max_slots: 12
  executors:
    - shell
    - http
    - grpc
  shutdown_grace_ms: 45000
  tls:
    ca: /etc/schedar/ca.crt
    domain: schedar.internal
"#;
        let cfg = parse_config_str(raw, ConfigFormat::Yaml, |k| match k {
            "DB_PASS" => Some("s3cr3t".to_string()),
            "WORKER_TOKEN" => Some("wt-123".to_string()),
            "EMPTY_KEY" => Some("".to_string()),
            _ => None,
        })
        .unwrap();

        let (cli, matches) = Cli::try_parse_with_matches(["schedar", "server"]).unwrap();
        let merged = apply_file_config(cli, &matches, &cfg);
        assert_eq!(merged.global.log_level, "debug");
        assert_eq!(
            merged.global.otlp_endpoint.as_deref(),
            Some("http://otel:4318")
        );
        assert_eq!(merged.global.otlp_service_name, "schedar-prod");
        match merged.command {
            Commands::Server(s) => {
                assert_eq!(s.database_url, "postgres://schedar:s3cr3t@db:5432/schedar");
                assert_eq!(s.http_addr, "0.0.0.0:18080");
                assert_eq!(s.grpc_addr, "0.0.0.0:50061");
                assert_eq!(s.worker_token.as_deref(), Some("wt-123"));
                assert_eq!(s.retention_days, 14);
                assert!(s.auth_enabled);
                assert_eq!(s.admin_token.as_deref(), Some("adm-$secret"));
                assert_eq!(s.secret_master_key, None);
                assert_eq!(s.grpc_tls_cert.as_deref(), Some("/etc/schedar/server.crt"));
                assert_eq!(s.grpc_tls_key.as_deref(), Some("/etc/schedar/server.key"));
                assert_eq!(s.grpc_client_ca.as_deref(), Some("/etc/schedar/ca.crt"));
                assert_eq!(s.log_archive_uri.as_deref(), Some("s3://logs/schedar"));
                assert_eq!(s.log_archive_s3_region, "ap-east-1");
                assert_eq!(s.log_archive_after_secs, 900);
                assert_eq!(
                    s.oidc.oidc_issuer.as_deref(),
                    Some("https://idp.example.com")
                );
                assert_eq!(s.oidc.oidc_client_id.as_deref(), Some("schedar"));
                assert_eq!(
                    s.oidc.oidc_role_map.as_deref(),
                    Some("devs=operator,sre=admin")
                );
                assert_eq!(
                    s.oidc.oidc_namespace_map.as_deref(),
                    Some("analytics=data|bi,platform=*")
                );
                assert_eq!(
                    s.oidc.oidc_default_namespaces.as_deref(),
                    Some("default,shared")
                );
                assert_eq!(s.oidc.oidc_session_ttl_secs, 7200);
            }
            other => panic!("expected server, got {other:?}"),
        }

        // Worker inherits server.worker_token when worker.token is unset.
        let (w_cli, w_matches) = Cli::try_parse_with_matches(["schedar", "worker"]).unwrap();
        let w_merged = apply_file_config(w_cli, &w_matches, &cfg);
        match w_merged.command {
            Commands::Worker(w) => {
                assert_eq!(w.server, "http://nginx:50051");
                assert_eq!(w.worker_key.as_deref(), Some("worker-cfg"));
                assert_eq!(w.group, "batch");
                assert_eq!(w.tags.as_deref(), Some("linux,gpu"));
                assert_eq!(w.max_slots, 12);
                assert_eq!(w.token.as_deref(), Some("wt-123"));
                assert_eq!(w.executors, "shell,http,grpc");
                assert_eq!(w.shutdown_grace_ms, 45000);
                assert_eq!(w.tls_ca.as_deref(), Some("/etc/schedar/ca.crt"));
                assert_eq!(w.tls_domain.as_deref(), Some("schedar.internal"));
            }
            other => panic!("expected worker, got {other:?}"),
        }
    }

    #[test]
    fn toml_config_merges_server_and_worker() {
        let raw = r#"
log_level = "warn"

[database]
url = "postgres://u:p@pg:5432/schedar"

[server]
http_addr = "0.0.0.0:9000"
worker_token = "tok-toml"

[server.auth.oidc]
role_map = "ops=admin,read=viewer"
namespace_map = "team=a|b"
default_namespaces = "team-a, team-b"

[worker]
server = "http://ctrl:50051"
token = "worker-specific-tok"
tags = "arm64, fast"
executors = "shell, http"
max_slots = 6
"#;
        let cfg = parse_config_str(raw, ConfigFormat::Toml, |_| None).unwrap();

        let (cli, matches) = Cli::try_parse_with_matches(["schedar", "server"]).unwrap();
        let merged = apply_file_config(cli, &matches, &cfg);
        assert_eq!(merged.global.log_level, "warn");
        match merged.command {
            Commands::Server(s) => {
                assert_eq!(s.database_url, "postgres://u:p@pg:5432/schedar");
                assert_eq!(s.http_addr, "0.0.0.0:9000");
                assert_eq!(s.grpc_addr, DEFAULT_GRPC_ADDR);
                assert_eq!(
                    s.oidc.oidc_role_map.as_deref(),
                    Some("ops=admin,read=viewer")
                );
                assert_eq!(s.oidc.oidc_namespace_map.as_deref(), Some("team=a|b"));
                assert_eq!(
                    s.oidc.oidc_default_namespaces.as_deref(),
                    Some("team-a,team-b")
                );
            }
            other => panic!("expected server, got {other:?}"),
        }

        let (w_cli, w_matches) = Cli::try_parse_with_matches(["schedar", "worker"]).unwrap();
        let w_merged = apply_file_config(w_cli, &w_matches, &cfg);
        match w_merged.command {
            Commands::Worker(w) => {
                assert_eq!(w.token.as_deref(), Some("worker-specific-tok"));
                assert_eq!(w.tags.as_deref(), Some("arm64,fast"));
                assert_eq!(w.executors, "shell,http");
                assert_eq!(w.max_slots, 6);
            }
            other => panic!("expected worker, got {other:?}"),
        }
    }

    #[test]
    fn cli_flags_override_config_including_explicit_defaults_and_globals() {
        let raw = r#"
log_level: debug
telemetry:
  otlp_service_name: from-file
database:
  url: postgres://from-file/db
server:
  http_addr: 0.0.0.0:18080
  grpc_addr: 0.0.0.0:50099
  retention_days: 30
  auth:
    enabled: true
"#;
        let cfg = parse_config_str(raw, ConfigFormat::Yaml, |_| None).unwrap();

        // Global flags placed after subcommand and explicit clap default value must win over file.
        let (cli, matches) = Cli::try_parse_with_matches([
            "schedar",
            "server",
            "--log-level",
            "error",
            "--otlp-service-name",
            "schedar",
            "--http-addr",
            DEFAULT_HTTP_ADDR,
            "--database-url",
            DEFAULT_DATABASE_URL,
            "--retention-days",
            "0",
        ])
        .unwrap();
        let merged = apply_file_config(cli, &matches, &cfg);
        assert_eq!(merged.global.log_level, "error");
        assert_eq!(merged.global.otlp_service_name, "schedar");
        match merged.command {
            Commands::Server(s) => {
                assert_eq!(s.http_addr, DEFAULT_HTTP_ADDR);
                assert_eq!(s.database_url, DEFAULT_DATABASE_URL);
                assert_eq!(s.grpc_addr, "0.0.0.0:50099");
                assert_eq!(s.retention_days, 0);
                assert!(s.auth_enabled);
            }
            other => panic!("expected server, got {other:?}"),
        }
    }

    #[test]
    fn standalone_migrate_and_rotate_key_merge_from_config() {
        let raw = r#"
database:
  url: postgres://cfg/schedar
server:
  http_addr: 0.0.0.0:8181
  auth:
    secret_master_key: "v1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
worker:
  key: embedded-cfg
  group: local-g
  max_slots: 10
"#;
        let cfg = parse_config_str(raw, ConfigFormat::Yaml, |_| None).unwrap();

        let (st_cli, st_m) = Cli::try_parse_with_matches(["schedar", "standalone"]).unwrap();
        match apply_file_config(st_cli, &st_m, &cfg).command {
            Commands::Standalone(s) => {
                assert_eq!(s.database_url, "postgres://cfg/schedar");
                assert_eq!(s.http_addr, "0.0.0.0:8181");
                assert_eq!(s.worker_key, "embedded-cfg");
                assert_eq!(s.worker_group, "local-g");
                assert_eq!(s.max_slots, 10);
            }
            other => panic!("expected standalone, got {other:?}"),
        }

        let (mg_cli, mg_m) = Cli::try_parse_with_matches(["schedar", "migrate"]).unwrap();
        match apply_file_config(mg_cli, &mg_m, &cfg).command {
            Commands::Migrate(m) => assert_eq!(m.database_url, "postgres://cfg/schedar"),
            other => panic!("expected migrate, got {other:?}"),
        }

        let (rk_cli, rk_m) = Cli::try_parse_with_matches(["schedar", "rotate-key"]).unwrap();
        match apply_file_config(rk_cli, &rk_m, &cfg).command {
            Commands::RotateKey(r) => {
                assert_eq!(r.database_url, "postgres://cfg/schedar");
                assert_eq!(
                    r.secret_master_key.as_deref(),
                    Some("v1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
                );
            }
            other => panic!("expected rotate-key, got {other:?}"),
        }
    }

    #[test]
    fn rejects_unknown_fields_and_unsupported_extensions() {
        let err = parse_config_str("bogus_key: 123\n", ConfigFormat::Yaml, |_| None).unwrap_err();
        assert!(err.to_string().contains("invalid YAML"), "got: {err:#}");

        let err = ConfigFormat::from_path(Path::new("schedar.json")).unwrap_err();
        assert!(err
            .to_string()
            .contains("unsupported config file extension"));

        let err = ConfigFormat::from_path(Path::new("schedar")).unwrap_err();
        assert!(err.to_string().contains("cannot infer config file format"));
    }

    #[test]
    fn deploy_compose_configs_parse_cleanly() {
        let schedar_yml = include_str!("../../../deploy/compose/schedar.yml");
        let cfg = parse_config_str(schedar_yml, ConfigFormat::Yaml, |k| match k {
            "POSTGRES_USER" => Some("schedar".into()),
            "POSTGRES_PASSWORD" => Some("change-me".into()),
            "POSTGRES_DB" => Some("schedar".into()),
            "WORKER_TOKEN" => Some("wt-demo".into()),
            "ADMIN_TOKEN" => Some("".into()),
            "SECRET_MASTER_KEY" => Some("".into()),
            _ => None,
        })
        .unwrap();

        let (mg_cli, mg_m) = Cli::try_parse_with_matches(["schedar", "migrate"]).unwrap();
        match apply_file_config(mg_cli, &mg_m, &cfg).command {
            Commands::Migrate(m) => {
                assert_eq!(
                    m.database_url,
                    "postgres://schedar:change-me@postgres:5432/schedar"
                );
            }
            other => panic!("expected migrate, got {other:?}"),
        }

        let (s_cli, s_m) = Cli::try_parse_with_matches([
            "schedar",
            "server",
            "--scheduler-id",
            "ctrl-01",
            "--advertise-addr",
            "server-1:50051",
        ])
        .unwrap();
        match apply_file_config(s_cli, &s_m, &cfg).command {
            Commands::Server(s) => {
                assert_eq!(s.scheduler_id.as_deref(), Some("ctrl-01"));
                assert_eq!(s.advertise_addr.as_deref(), Some("server-1:50051"));
                assert_eq!(s.http_addr, "0.0.0.0:8080");
                assert_eq!(s.grpc_addr, "0.0.0.0:50051");
                assert_eq!(s.worker_token.as_deref(), Some("wt-demo"));
                assert_eq!(s.retention_days, 30);
                assert!(!s.auth_enabled);
                assert_eq!(s.admin_token, None);
                assert_eq!(s.secret_master_key, None);
            }
            other => panic!("expected server, got {other:?}"),
        }

        let (w_cli, w_m) =
            Cli::try_parse_with_matches(["schedar", "worker", "--worker-key", "worker-01"])
                .unwrap();
        match apply_file_config(w_cli, &w_m, &cfg).command {
            Commands::Worker(w) => {
                assert_eq!(w.worker_key.as_deref(), Some("worker-01"));
                assert_eq!(w.server, "http://server:50051");
                assert_eq!(w.token.as_deref(), Some("wt-demo"));
                assert_eq!(w.max_slots, 8);
                assert_eq!(w.executors, "shell,http,grpc");
            }
            other => panic!("expected worker, got {other:?}"),
        }

        // Validate PostgreSQL Compose YAML syntax.
        let compose_raw = include_str!("../../../deploy/compose/docker-compose.yml");
        let _: serde_yml::Value = serde_yml::from_str(compose_raw).unwrap();

        // Validate SQLite config and Compose YAML syntax.
        let sqlite_yml = include_str!("../../../deploy/compose/schedar.sqlite.yml");
        let sqlite_cfg = parse_config_str(sqlite_yml, ConfigFormat::Yaml, |k| match k {
            "WORKER_TOKEN" => Some("wt-sqlite".into()),
            "ADMIN_TOKEN" => Some("".into()),
            "SECRET_MASTER_KEY" => Some("".into()),
            _ => None,
        })
        .unwrap();

        let (ss_cli, ss_m) = Cli::try_parse_with_matches(["schedar", "server"]).unwrap();
        match apply_file_config(ss_cli, &ss_m, &sqlite_cfg).command {
            Commands::Server(s) => {
                assert_eq!(
                    s.database_url,
                    "sqlite:///var/lib/schedar/schedar.db?mode=rwc"
                );
                assert_eq!(s.scheduler_id.as_deref(), Some("ctrl-01"));
                assert_eq!(s.advertise_addr.as_deref(), Some("server:50051"));
                assert_eq!(s.worker_token.as_deref(), Some("wt-sqlite"));
                assert_eq!(s.retention_days, 30);
                assert!(!s.auth_enabled);
            }
            other => panic!("expected server, got {other:?}"),
        }

        let (sw_cli, sw_m) =
            Cli::try_parse_with_matches(["schedar", "worker", "--worker-key", "worker-01"])
                .unwrap();
        match apply_file_config(sw_cli, &sw_m, &sqlite_cfg).command {
            Commands::Worker(w) => {
                assert_eq!(w.server, "http://server:50051");
                assert_eq!(w.token.as_deref(), Some("wt-sqlite"));
                assert_eq!(w.max_slots, 8);
                assert_eq!(w.executors, "shell,http,grpc");
            }
            other => panic!("expected worker, got {other:?}"),
        }

        let sqlite_compose_raw = include_str!("../../../deploy/compose/docker-compose.sqlite.yml");
        let _: serde_yml::Value = serde_yml::from_str(sqlite_compose_raw).unwrap();

        // Also validate dedicated `schedar-server` and `schedar-worker` CLIs against Compose configs.
        let (sb_cli, sb_m) = ServerBinCli::try_parse_with_matches([
            "schedar-server",
            "--config",
            "/etc/schedar/schedar.yml",
            "--scheduler-id",
            "ctrl-01",
            "--advertise-addr",
            "server:50051",
        ])
        .unwrap();
        let sb_merged = apply_server_bin_file_config(sb_cli, &sb_m, &cfg);
        assert!(sb_merged.command.is_none());
        assert_eq!(sb_merged.server.scheduler_id.as_deref(), Some("ctrl-01"));
        assert_eq!(
            sb_merged.server.advertise_addr.as_deref(),
            Some("server:50051")
        );
        assert_eq!(sb_merged.server.worker_token.as_deref(), Some("wt-demo"));

        let (mg_before, mg_before_m) = ServerBinCli::try_parse_with_matches([
            "schedar-server",
            "--config",
            "/etc/schedar/schedar.yml",
            "migrate",
        ])
        .unwrap();
        match apply_server_bin_file_config(mg_before, &mg_before_m, &cfg).command {
            Some(ServerBinCommands::Migrate(m)) => {
                assert_eq!(
                    m.database_url,
                    "postgres://schedar:change-me@postgres:5432/schedar"
                );
            }
            other => panic!("expected migrate, got {other:?}"),
        }

        let (mg_after, mg_after_m) = ServerBinCli::try_parse_with_matches([
            "schedar-server",
            "migrate",
            "--config",
            "/etc/schedar/schedar.yml",
        ])
        .unwrap();
        match apply_server_bin_file_config(mg_after, &mg_after_m, &cfg).command {
            Some(ServerBinCommands::Migrate(m)) => {
                assert_eq!(
                    m.database_url,
                    "postgres://schedar:change-me@postgres:5432/schedar"
                );
            }
            other => panic!("expected migrate, got {other:?}"),
        }

        let (rk_bin, rk_bin_m) = ServerBinCli::try_parse_with_matches([
            "schedar-server",
            "--config",
            "/etc/schedar/schedar.yml",
            "rotate-key",
            "--dry-run",
        ])
        .unwrap();
        match apply_server_bin_file_config(rk_bin, &rk_bin_m, &sqlite_cfg).command {
            Some(ServerBinCommands::RotateKey(r)) => {
                assert_eq!(
                    r.database_url,
                    "sqlite:///var/lib/schedar/schedar.db?mode=rwc"
                );
                assert!(r.dry_run);
            }
            other => panic!("expected rotate-key, got {other:?}"),
        }

        let (wb_cli, wb_m) = WorkerBinCli::try_parse_with_matches([
            "schedar-worker",
            "--config",
            "/etc/schedar/schedar.yml",
            "--worker-key",
            "worker-01",
            "--max-slots",
            "16",
        ])
        .unwrap();
        let wb_merged = apply_worker_bin_file_config(wb_cli, &wb_m, &cfg);
        assert_eq!(wb_merged.worker.worker_key.as_deref(), Some("worker-01"));
        assert_eq!(wb_merged.worker.max_slots, 16);
        assert_eq!(wb_merged.worker.server, "http://server:50051");
        assert_eq!(wb_merged.worker.token.as_deref(), Some("wt-demo"));
    }
}
