//! Declarative GitOps manifest schema, YAML/TOML/JSON codec, env interpolation, and diff engine.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::constants::{DEFAULT_NAMESPACE, DEFAULT_WORKER_GROUP};
use crate::dag::{DagDefinition, DagEdgeCondition};
use crate::error::CoreError;
use crate::models::{
    AlertChannelKind, AlertEventKind, ConcurrencyPolicy, DispatchMode, ExecutorType, MisfirePolicy,
    ScheduleKind, TargetKind, WorkflowTriggerStatus,
};

/// Canonical declarative manifest API version.
pub const MANIFEST_API_VERSION: &str = "schedar.dev/v1";

/// Placeholder emitted by the API for redacted alert/webhook secrets.
pub const REDACTED_SECRET_PLACEHOLDER: &str = "***";

/// Supported serialization formats for declarative manifests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestFormat {
    Yaml,
    Toml,
    Json,
}

impl ManifestFormat {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Yaml => "yaml",
            Self::Toml => "toml",
            Self::Json => "json",
        }
    }

    pub const fn file_extension(&self) -> &'static str {
        match self {
            Self::Yaml => "yaml",
            Self::Toml => "toml",
            Self::Json => "json",
        }
    }

    /// Infers manifest format from a file path extension.
    pub fn from_path(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        match ext.as_str() {
            "yaml" | "yml" => Some(Self::Yaml),
            "toml" => Some(Self::Toml),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

impl fmt::Display for ManifestFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ManifestFormat {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "yaml" | "yml" => Ok(Self::Yaml),
            "toml" => Ok(Self::Toml),
            "json" => Ok(Self::Json),
            other => Err(CoreError::InvalidEnumValue {
                kind: "ManifestFormat",
                value: other.to_string(),
            }),
        }
    }
}

/// Declarative resource kinds managed by Schedar GitOps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ResourceKind {
    Namespace,
    Job,
    Workflow,
    AlertChannel,
    WebhookTrigger,
    WorkflowTrigger,
}

impl ResourceKind {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Namespace => "Namespace",
            Self::Job => "Job",
            Self::Workflow => "Workflow",
            Self::AlertChannel => "AlertChannel",
            Self::WebhookTrigger => "WebhookTrigger",
            Self::WorkflowTrigger => "WorkflowTrigger",
        }
    }

    /// Apply order rank (dependencies created before dependents).
    pub const fn apply_order(&self) -> u8 {
        match self {
            Self::Namespace => 0,
            Self::Job => 1,
            Self::Workflow => 2,
            Self::AlertChannel => 3,
            Self::WebhookTrigger => 4,
            Self::WorkflowTrigger => 5,
        }
    }

    /// Export subdirectory name used by `--split`.
    pub const fn export_dir(&self) -> &'static str {
        match self {
            Self::Namespace => "namespaces",
            Self::Job => "jobs",
            Self::Workflow => "workflows",
            Self::AlertChannel => "alerts",
            Self::WebhookTrigger => "triggers",
            Self::WorkflowTrigger => "triggers",
        }
    }
}

impl fmt::Display for ResourceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ResourceKind {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "namespace" | "namespaces" | "ns" => Ok(Self::Namespace),
            "job" | "jobs" => Ok(Self::Job),
            "workflow" | "workflows" | "wf" => Ok(Self::Workflow),
            "alertchannel" | "alert_channel" | "alert_channels" | "alert" | "alerts" => {
                Ok(Self::AlertChannel)
            }
            "webhooktrigger" | "webhook_trigger" | "webhook_triggers" | "webhook" => {
                Ok(Self::WebhookTrigger)
            }
            "workflowtrigger" | "workflow_trigger" | "workflow_triggers" => {
                Ok(Self::WorkflowTrigger)
            }
            other => Err(CoreError::InvalidEnumValue {
                kind: "ResourceKind",
                value: other.to_string(),
            }),
        }
    }
}

/// Stable unique identity for a declarative resource within a cluster.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ResourceKey {
    pub kind: ResourceKind,
    pub namespace: String,
    pub name: String,
}

/// Metadata identifying a declarative resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceMetadata {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

/// Portable name-based reference to a Job or Workflow inside the same namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetRef {
    pub kind: TargetKind,
    pub name: String,
}

fn default_true() -> bool {
    true
}

fn default_timezone() -> String {
    "UTC".to_string()
}

fn default_misfire_policy() -> MisfirePolicy {
    MisfirePolicy::FireOnce
}

fn default_misfire_grace_ms() -> i32 {
    60_000
}

fn default_max_misfire_catchup() -> i32 {
    100
}

fn default_concurrency_policy() -> ConcurrencyPolicy {
    ConcurrencyPolicy::Allow
}

fn default_empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_dispatch_mode() -> DispatchMode {
    DispatchMode::Normal
}

fn default_shard_total() -> i32 {
    1
}

fn default_worker_group() -> String {
    DEFAULT_WORKER_GROUP.to_string()
}

fn default_timeout_ms() -> i64 {
    300_000
}

fn default_max_attempts() -> i32 {
    1
}

fn default_retry_backoff_ms() -> i64 {
    10_000
}

fn default_retry_backoff_factor() -> f64 {
    2.0
}

fn default_retry_max_backoff_ms() -> i64 {
    300_000
}

fn default_schedule_kind_none() -> ScheduleKind {
    ScheduleKind::None
}

fn default_alert_retries() -> i32 {
    3
}

fn default_trigger_on_status() -> WorkflowTriggerStatus {
    WorkflowTriggerStatus::Succeeded
}

/// Declarative spec for a `Namespace` resource.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceSpec {
    #[serde(default)]
    pub description: String,
}

/// Declarative spec for a `Job` resource (runtime/server-managed fields omitted).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,

    pub schedule_kind: ScheduleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron_expr: Option<String>,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<DateTime<Utc>>,
    #[serde(default = "default_misfire_policy")]
    pub misfire_policy: MisfirePolicy,
    #[serde(default = "default_misfire_grace_ms")]
    pub misfire_grace_ms: i32,
    #[serde(default = "default_max_misfire_catchup")]
    pub max_misfire_catchup: i32,
    #[serde(default = "default_concurrency_policy")]
    pub concurrency_policy: ConcurrencyPolicy,

    pub executor_type: ExecutorType,
    #[serde(default = "default_empty_object")]
    pub executor_config: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub default_params: serde_json::Value,
    #[serde(default)]
    pub secret_refs: Vec<String>,
    #[serde(default = "default_dispatch_mode")]
    pub dispatch_mode: DispatchMode,
    #[serde(default = "default_shard_total")]
    pub shard_total: i32,
    #[serde(default = "default_worker_group")]
    pub target_group: String,
    #[serde(default)]
    pub target_tags: Vec<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: i64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: i32,
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: i64,
    #[serde(default = "default_retry_backoff_factor")]
    pub retry_backoff_factor: f64,
    #[serde(default = "default_retry_max_backoff_ms")]
    pub retry_max_backoff_ms: i64,
}

/// Declarative spec for a `Workflow` resource.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowSpec {
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,

    #[serde(default = "default_schedule_kind_none")]
    pub schedule_kind: ScheduleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron_expr: Option<String>,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<DateTime<Utc>>,
    #[serde(default = "default_misfire_policy")]
    pub misfire_policy: MisfirePolicy,
    #[serde(default = "default_misfire_grace_ms")]
    pub misfire_grace_ms: i32,
    #[serde(default = "default_max_misfire_catchup")]
    pub max_misfire_catchup: i32,
    #[serde(default = "default_concurrency_policy")]
    pub concurrency_policy: ConcurrencyPolicy,

    pub dag: DagDefinition,
}

/// Declarative spec for an `AlertChannel` resource.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertChannelSpec {
    pub kind: AlertChannelKind,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub events: Vec<AlertEventKind>,
    #[serde(alias = "config_json")]
    pub config: serde_json::Value,
    #[serde(default = "default_alert_retries")]
    pub max_retries: i32,
}

/// Declarative spec for an inbound `WebhookTrigger` resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookTriggerSpec {
    pub target: TargetRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signing_secret: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Declarative spec for a cross-workflow `WorkflowTrigger` resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTriggerSpec {
    pub source: TargetRef,
    #[serde(default = "default_trigger_on_status")]
    pub on_status: WorkflowTriggerStatus,
    pub target_workflow: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Unified declarative resource enum for Schedar manifests.
#[derive(Debug, Clone, PartialEq)]
pub enum ManifestResource {
    Namespace {
        metadata: ResourceMetadata,
        spec: NamespaceSpec,
    },
    Job {
        metadata: ResourceMetadata,
        spec: Box<JobSpec>,
    },
    Workflow {
        metadata: ResourceMetadata,
        spec: Box<WorkflowSpec>,
    },
    AlertChannel {
        metadata: ResourceMetadata,
        spec: AlertChannelSpec,
    },
    WebhookTrigger {
        metadata: ResourceMetadata,
        spec: WebhookTriggerSpec,
    },
    WorkflowTrigger {
        metadata: ResourceMetadata,
        spec: WorkflowTriggerSpec,
    },
}

impl ManifestResource {
    pub const fn kind(&self) -> ResourceKind {
        match self {
            Self::Namespace { .. } => ResourceKind::Namespace,
            Self::Job { .. } => ResourceKind::Job,
            Self::Workflow { .. } => ResourceKind::Workflow,
            Self::AlertChannel { .. } => ResourceKind::AlertChannel,
            Self::WebhookTrigger { .. } => ResourceKind::WebhookTrigger,
            Self::WorkflowTrigger { .. } => ResourceKind::WorkflowTrigger,
        }
    }

    pub fn metadata(&self) -> &ResourceMetadata {
        match self {
            Self::Namespace { metadata, .. }
            | Self::Job { metadata, .. }
            | Self::Workflow { metadata, .. }
            | Self::AlertChannel { metadata, .. }
            | Self::WebhookTrigger { metadata, .. }
            | Self::WorkflowTrigger { metadata, .. } => metadata,
        }
    }

    pub fn metadata_mut(&mut self) -> &mut ResourceMetadata {
        match self {
            Self::Namespace { metadata, .. }
            | Self::Job { metadata, .. }
            | Self::Workflow { metadata, .. }
            | Self::AlertChannel { metadata, .. }
            | Self::WebhookTrigger { metadata, .. }
            | Self::WorkflowTrigger { metadata, .. } => metadata,
        }
    }

    pub fn name(&self) -> &str {
        self.metadata().name.trim()
    }

    /// Effective namespace for this resource (`self.name()` for `Namespace` resources).
    pub fn namespace(&self) -> &str {
        match self {
            Self::Namespace { metadata, .. } => metadata.name.trim(),
            _ => self
                .metadata()
                .namespace
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_NAMESPACE),
        }
    }

    pub fn set_namespace(&mut self, ns: Option<String>) {
        if !matches!(self, Self::Namespace { .. }) {
            self.metadata_mut().namespace = ns;
        }
    }

    pub fn resource_key(&self) -> ResourceKey {
        ResourceKey {
            kind: self.kind(),
            namespace: self.namespace().to_string(),
            name: self.name().to_string(),
        }
    }
}

/// Wire envelope for single-resource YAML/JSON/TOML documents.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResourceEnvelope {
    #[serde(rename = "apiVersion", alias = "api_version")]
    api_version: String,
    kind: String,
    #[serde(default)]
    metadata: Option<ResourceMetadata>,
    #[serde(default)]
    spec: Option<serde_json::Value>,
    #[serde(default)]
    items: Option<Vec<serde_json::Value>>,
}

/// Ergonomic TOML bundle format using `[[jobs]]`, `[[workflows]]`, etc.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TomlBundle {
    #[serde(rename = "api_version", alias = "apiVersion")]
    api_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    namespaces: Vec<TomlNamespaceEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    jobs: Vec<TomlJobEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    workflows: Vec<TomlWorkflowEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    alert_channels: Vec<TomlAlertChannelEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    webhook_triggers: Vec<TomlWebhookTriggerEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    workflow_triggers: Vec<TomlWorkflowTriggerEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlNamespaceEntry {
    name: String,
    #[serde(flatten)]
    spec: NamespaceSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlJobEntry {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(flatten)]
    spec: JobSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlWorkflowEntry {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(flatten)]
    spec: WorkflowSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlAlertChannelEntry {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(flatten)]
    spec: AlertChannelSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlWebhookTriggerEntry {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(flatten)]
    spec: WebhookTriggerSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TomlWorkflowTriggerEntry {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(flatten)]
    spec: WorkflowTriggerSpec,
}

fn validate_api_version(version: &str) -> Result<(), CoreError> {
    if version.trim() != MANIFEST_API_VERSION {
        return Err(CoreError::InvalidArgument(format!(
            "unsupported manifest apiVersion `{version}` (expected `{MANIFEST_API_VERSION}`)"
        )));
    }
    Ok(())
}

fn decode_envelope_value(value: serde_json::Value) -> Result<Vec<ManifestResource>, CoreError> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let env: ResourceEnvelope = serde_json::from_value(value)
        .map_err(|e| CoreError::InvalidArgument(format!("invalid manifest envelope: {e}")))?;
    validate_api_version(&env.api_version)?;

    if env.kind.eq_ignore_ascii_case("bundle") || env.kind.eq_ignore_ascii_case("list") {
        let items = env.items.unwrap_or_default();
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.extend(decode_envelope_value(item)?);
        }
        return Ok(out);
    }

    let kind = ResourceKind::from_str(&env.kind)?;
    let metadata = env.metadata.ok_or_else(|| {
        CoreError::InvalidArgument(format!("manifest `{kind}` requires `metadata`"))
    })?;
    if metadata.name.trim().is_empty() {
        return Err(CoreError::InvalidArgument(format!(
            "manifest `{kind}` requires non-empty `metadata.name`"
        )));
    }
    let spec_val = env.spec.unwrap_or_else(|| serde_json::json!({}));

    let resource = match kind {
        ResourceKind::Namespace => {
            let spec: NamespaceSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!(
                    "invalid Namespace `{}` spec: {e}",
                    metadata.name
                ))
            })?;
            ManifestResource::Namespace { metadata, spec }
        }
        ResourceKind::Job => {
            let spec: JobSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!("invalid Job `{}` spec: {e}", metadata.name))
            })?;
            ManifestResource::Job {
                metadata,
                spec: Box::new(spec),
            }
        }
        ResourceKind::Workflow => {
            let spec: WorkflowSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!(
                    "invalid Workflow `{}` spec: {e}",
                    metadata.name
                ))
            })?;
            ManifestResource::Workflow {
                metadata,
                spec: Box::new(spec),
            }
        }
        ResourceKind::AlertChannel => {
            let spec: AlertChannelSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!(
                    "invalid AlertChannel `{}` spec: {e}",
                    metadata.name
                ))
            })?;
            ManifestResource::AlertChannel { metadata, spec }
        }
        ResourceKind::WebhookTrigger => {
            let spec: WebhookTriggerSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!(
                    "invalid WebhookTrigger `{}` spec: {e}",
                    metadata.name
                ))
            })?;
            ManifestResource::WebhookTrigger { metadata, spec }
        }
        ResourceKind::WorkflowTrigger => {
            let spec: WorkflowTriggerSpec = serde_json::from_value(spec_val).map_err(|e| {
                CoreError::InvalidArgument(format!(
                    "invalid WorkflowTrigger `{}` spec: {e}",
                    metadata.name
                ))
            })?;
            ManifestResource::WorkflowTrigger { metadata, spec }
        }
    };

    Ok(vec![resource])
}

fn json_err(err: serde_json::Error) -> CoreError {
    CoreError::InvalidArgument(format!("manifest serialization error: {err}"))
}

fn resource_to_envelope_value(res: &ManifestResource) -> Result<serde_json::Value, CoreError> {
    let (kind, metadata, spec_val) = match res {
        ManifestResource::Namespace { metadata, spec } => (
            ResourceKind::Namespace,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
        ManifestResource::Job { metadata, spec } => (
            ResourceKind::Job,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
        ManifestResource::Workflow { metadata, spec } => (
            ResourceKind::Workflow,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
        ManifestResource::AlertChannel { metadata, spec } => (
            ResourceKind::AlertChannel,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
        ManifestResource::WebhookTrigger { metadata, spec } => (
            ResourceKind::WebhookTrigger,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
        ManifestResource::WorkflowTrigger { metadata, spec } => (
            ResourceKind::WorkflowTrigger,
            metadata,
            serde_json::to_value(spec).map_err(json_err)?,
        ),
    };
    let mut map = serde_json::Map::new();
    map.insert(
        "apiVersion".to_string(),
        serde_json::Value::String(MANIFEST_API_VERSION.to_string()),
    );
    map.insert(
        "kind".to_string(),
        serde_json::Value::String(kind.as_str().to_string()),
    );
    map.insert(
        "metadata".to_string(),
        serde_json::to_value(metadata).map_err(json_err)?,
    );
    map.insert("spec".to_string(), spec_val);
    Ok(serde_json::Value::Object(map))
}

/// Parses one or more declarative resources from YAML, TOML, or JSON text.
pub fn parse_manifests(
    input: &str,
    format: ManifestFormat,
) -> Result<Vec<ManifestResource>, CoreError> {
    match format {
        ManifestFormat::Yaml => {
            let mut out = Vec::new();
            for doc in serde_yml::Deserializer::from_str(input) {
                let value = serde_json::Value::deserialize(doc).map_err(|e| {
                    CoreError::InvalidArgument(format!("failed to parse YAML manifest: {e}"))
                })?;
                out.extend(decode_envelope_value(value)?);
            }
            Ok(out)
        }
        ManifestFormat::Json => {
            let trimmed = input.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            let value: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
                CoreError::InvalidArgument(format!("failed to parse JSON manifest: {e}"))
            })?;
            match value {
                serde_json::Value::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        out.extend(decode_envelope_value(item)?);
                    }
                    Ok(out)
                }
                other => decode_envelope_value(other),
            }
        }
        ManifestFormat::Toml => {
            let trimmed = input.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            let raw: toml::Value = toml::from_str(trimmed).map_err(|e| {
                CoreError::InvalidArgument(format!("failed to parse TOML manifest: {e}"))
            })?;
            let json_val = serde_json::to_value(raw).map_err(|e| {
                CoreError::InvalidArgument(format!("failed to convert TOML manifest: {e}"))
            })?;
            if json_val.get("kind").is_some() {
                return decode_envelope_value(json_val);
            }
            let bundle: TomlBundle = serde_json::from_value(json_val).map_err(|e| {
                CoreError::InvalidArgument(format!("invalid TOML manifest bundle: {e}"))
            })?;
            validate_api_version(&bundle.api_version)?;

            let default_ns = bundle
                .namespace
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut out = Vec::new();
            for entry in bundle.namespaces {
                out.push(ManifestResource::Namespace {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: None,
                    },
                    spec: entry.spec,
                });
            }
            for entry in bundle.jobs {
                out.push(ManifestResource::Job {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: entry
                            .namespace
                            .or_else(|| default_ns.map(ToOwned::to_owned)),
                    },
                    spec: Box::new(entry.spec),
                });
            }
            for entry in bundle.workflows {
                out.push(ManifestResource::Workflow {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: entry
                            .namespace
                            .or_else(|| default_ns.map(ToOwned::to_owned)),
                    },
                    spec: Box::new(entry.spec),
                });
            }
            for entry in bundle.alert_channels {
                out.push(ManifestResource::AlertChannel {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: entry
                            .namespace
                            .or_else(|| default_ns.map(ToOwned::to_owned)),
                    },
                    spec: entry.spec,
                });
            }
            for entry in bundle.webhook_triggers {
                out.push(ManifestResource::WebhookTrigger {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: entry
                            .namespace
                            .or_else(|| default_ns.map(ToOwned::to_owned)),
                    },
                    spec: entry.spec,
                });
            }
            for entry in bundle.workflow_triggers {
                out.push(ManifestResource::WorkflowTrigger {
                    metadata: ResourceMetadata {
                        name: entry.name,
                        namespace: entry
                            .namespace
                            .or_else(|| default_ns.map(ToOwned::to_owned)),
                    },
                    spec: entry.spec,
                });
            }
            Ok(out)
        }
    }
}

/// Recursively strips JSON `null` values because TOML has no `null` representation.
pub fn strip_json_nulls(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                if !v.is_null() {
                    out.insert(k, strip_json_nulls(v));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => serde_json::Value::Array(
            items
                .into_iter()
                .filter(|v| !v.is_null())
                .map(strip_json_nulls)
                .collect(),
        ),
        other => other,
    }
}

/// Serializes declarative resources into YAML (multi-doc), TOML (bundle), or JSON.
pub fn serialize_manifests(
    resources: &[ManifestResource],
    format: ManifestFormat,
) -> Result<String, CoreError> {
    match format {
        ManifestFormat::Yaml => {
            let mut docs = Vec::with_capacity(resources.len());
            for res in resources {
                let env_val = resource_to_envelope_value(res)?;
                let yaml = serde_yml::to_string(&env_val).map_err(|e| {
                    CoreError::InvalidArgument(format!("failed to serialize YAML manifest: {e}"))
                })?;
                docs.push(yaml.trim_end().to_string());
            }
            if docs.is_empty() {
                Ok(String::new())
            } else {
                Ok(format!("{}\n", docs.join("\n---\n")))
            }
        }
        ManifestFormat::Json => {
            if resources.len() == 1 {
                let val = resource_to_envelope_value(&resources[0])?;
                let mut out = serde_json::to_string_pretty(&val).map_err(json_err)?;
                out.push('\n');
                Ok(out)
            } else {
                let mut items = Vec::with_capacity(resources.len());
                for res in resources {
                    items.push(resource_to_envelope_value(res)?);
                }
                let bundle = serde_json::json!({
                    "apiVersion": MANIFEST_API_VERSION,
                    "kind": "Bundle",
                    "items": items,
                });
                let mut out = serde_json::to_string_pretty(&bundle).map_err(json_err)?;
                out.push('\n');
                Ok(out)
            }
        }
        ManifestFormat::Toml => {
            let mut bundle = TomlBundle {
                api_version: MANIFEST_API_VERSION.to_string(),
                ..Default::default()
            };
            for res in resources {
                match res {
                    ManifestResource::Namespace { metadata, spec } => {
                        bundle.namespaces.push(TomlNamespaceEntry {
                            name: metadata.name.clone(),
                            spec: spec.clone(),
                        });
                    }
                    ManifestResource::Job { metadata, spec } => {
                        bundle.jobs.push(TomlJobEntry {
                            name: metadata.name.clone(),
                            namespace: metadata.namespace.clone(),
                            spec: (**spec).clone(),
                        });
                    }
                    ManifestResource::Workflow { metadata, spec } => {
                        bundle.workflows.push(TomlWorkflowEntry {
                            name: metadata.name.clone(),
                            namespace: metadata.namespace.clone(),
                            spec: (**spec).clone(),
                        });
                    }
                    ManifestResource::AlertChannel { metadata, spec } => {
                        bundle.alert_channels.push(TomlAlertChannelEntry {
                            name: metadata.name.clone(),
                            namespace: metadata.namespace.clone(),
                            spec: spec.clone(),
                        });
                    }
                    ManifestResource::WebhookTrigger { metadata, spec } => {
                        bundle.webhook_triggers.push(TomlWebhookTriggerEntry {
                            name: metadata.name.clone(),
                            namespace: metadata.namespace.clone(),
                            spec: spec.clone(),
                        });
                    }
                    ManifestResource::WorkflowTrigger { metadata, spec } => {
                        bundle.workflow_triggers.push(TomlWorkflowTriggerEntry {
                            name: metadata.name.clone(),
                            namespace: metadata.namespace.clone(),
                            spec: spec.clone(),
                        });
                    }
                }
            }
            let json_val = strip_json_nulls(serde_json::to_value(&bundle).map_err(json_err)?);
            let toml_val = toml::Value::try_from(json_val).map_err(|e| {
                CoreError::InvalidArgument(format!("failed to convert manifest to TOML: {e}"))
            })?;
            let out = toml::to_string_pretty(&toml_val).map_err(|e| {
                CoreError::InvalidArgument(format!("failed to serialize TOML manifest: {e}"))
            })?;
            Ok(out)
        }
    }
}

/// Expands `${VAR}` and `${VAR:-default}` references without touching `{{ ... }}` templates.
/// Use `$$` to emit a literal `$`.
pub fn substitute_env_vars<F>(input: &str, lookup: F) -> Result<String, CoreError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut out = String::with_capacity(input.len());
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        if chars[i] == '$' && i + 1 < chars.len() {
            if chars[i + 1] == '$' {
                out.push('$');
                i += 2;
                continue;
            }
            if chars[i + 1] == '{' {
                let start = i + 2;
                let mut end = start;
                let mut depth = 1usize;
                while end < chars.len() && depth > 0 {
                    if chars[end] == '{' {
                        depth += 1;
                    } else if chars[end] == '}' {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    end += 1;
                }
                if depth != 0 {
                    return Err(CoreError::InvalidArgument(
                        "unclosed `${...}` environment variable placeholder".into(),
                    ));
                }
                let expr: String = chars[start..end].iter().collect();
                let (var_name, default_val) = match expr.split_once(":-") {
                    Some((k, d)) => (k.trim(), Some(d)),
                    None => (expr.trim(), None),
                };
                if var_name.is_empty()
                    || !var_name
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_')
                {
                    return Err(CoreError::InvalidArgument(format!(
                        "invalid environment variable name in `${{{expr}}}`"
                    )));
                }
                match lookup(var_name) {
                    Some(v) if !v.is_empty() => out.push_str(&v),
                    Some(_) if default_val.is_some() => out.push_str(default_val.unwrap_or("")),
                    Some(v) => out.push_str(&v),
                    None => {
                        if let Some(def) = default_val {
                            out.push_str(def);
                        } else {
                            return Err(CoreError::InvalidArgument(format!(
                                "environment variable `{var_name}` referenced in manifest is not set"
                            )));
                        }
                    }
                }
                i = end + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }

    Ok(out)
}

/// Single field-level difference between live state and desired manifest state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldChange {
    pub path: String,
    pub before: Option<serde_json::Value>,
    pub after: Option<serde_json::Value>,
}

/// Planned reconciliation action for a single resource.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PlanAction {
    Create,
    Update { changes: Vec<FieldChange> },
    Delete,
    Unchanged,
}

/// Single entry inside a `ReconcilePlan`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub kind: ResourceKind,
    pub namespace: String,
    pub name: String,
    pub action: PlanAction,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// Aggregate counts across a `ReconcilePlan`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanSummary {
    pub create: usize,
    pub update: usize,
    pub delete: usize,
    pub unchanged: usize,
}

/// Complete declarative diff/plan result.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReconcilePlan {
    pub entries: Vec<PlanEntry>,
    pub summary: PlanSummary,
}

impl ReconcilePlan {
    pub fn from_entries(entries: Vec<PlanEntry>) -> Self {
        let mut summary = PlanSummary::default();
        for entry in &entries {
            match entry.action {
                PlanAction::Create => summary.create += 1,
                PlanAction::Update { .. } => summary.update += 1,
                PlanAction::Delete => summary.delete += 1,
                PlanAction::Unchanged => summary.unchanged += 1,
            }
        }
        Self { entries, summary }
    }

    pub fn has_changes(&self) -> bool {
        self.summary.create > 0 || self.summary.update > 0 || self.summary.delete > 0
    }
}

fn canonicalize_json(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k, canonicalize_json(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(canonicalize_json).collect())
        }
        other => other,
    }
}

fn normalize_opt_string(opt: Option<String>) -> Option<String> {
    opt.and_then(|s| {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn normalize_timezone(tz: &str) -> String {
    let trimmed = tz.trim();
    if trimmed.is_empty() {
        "UTC".to_string()
    } else {
        trimmed.to_string()
    }
}

fn edge_condition_rank(c: DagEdgeCondition) -> u8 {
    match c {
        DagEdgeCondition::OnSuccess => 0,
        DagEdgeCondition::OnFailure => 1,
        DagEdgeCondition::Always => 2,
    }
}

fn canonicalize_dag(mut dag: DagDefinition, keep_ui: bool) -> DagDefinition {
    dag.nodes.sort_by(|a, b| a.key.cmp(&b.key));
    for node in &mut dag.nodes {
        node.secret_refs.sort();
        node.secret_refs.dedup();
        node.target_tags.sort();
        node.target_tags.dedup();
        node.executor_config = canonicalize_json(node.executor_config.clone());
        node.params_json = canonicalize_json(node.params_json.clone());
    }
    dag.edges.sort_by(|a, b| {
        (&a.from, &a.to, edge_condition_rank(a.condition), &a.expr).cmp(&(
            &b.from,
            &b.to,
            edge_condition_rank(b.condition),
            &b.expr,
        ))
    });
    if !keep_ui {
        dag.ui = None;
    }
    dag
}

fn collect_json_diffs(
    prefix: &str,
    before: &serde_json::Value,
    after: &serde_json::Value,
    out: &mut Vec<FieldChange>,
) {
    if before == after {
        return;
    }
    match (before, after) {
        (serde_json::Value::Object(bm), serde_json::Value::Object(am)) => {
            let mut keys: Vec<&String> = bm.keys().chain(am.keys()).collect();
            keys.sort();
            keys.dedup();
            for key in keys {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                match (bm.get(key), am.get(key)) {
                    (Some(bv), Some(av)) => collect_json_diffs(&path, bv, av, out),
                    (Some(bv), None) => out.push(FieldChange {
                        path,
                        before: Some(bv.clone()),
                        after: None,
                    }),
                    (None, Some(av)) => out.push(FieldChange {
                        path,
                        before: None,
                        after: Some(av.clone()),
                    }),
                    (None, None) => {}
                }
            }
        }
        _ => out.push(FieldChange {
            path: prefix.to_string(),
            before: Some(before.clone()),
            after: Some(after.clone()),
        }),
    }
}

/// Computes canonical, secret-safe field diffs between a live resource and a desired manifest.
///
/// For `WebhookTrigger`, pass `live_has_signing_secret` from the server metadata so diffs never
/// leak plaintext secrets while still flagging secret additions or rotations.
pub fn diff_resource(
    live: &ManifestResource,
    desired: &ManifestResource,
    live_has_signing_secret: bool,
) -> (Vec<FieldChange>, Vec<String>) {
    let mut changes = Vec::new();
    let mut notes = Vec::new();

    match (live, desired) {
        (
            ManifestResource::Namespace { spec: live_s, .. },
            ManifestResource::Namespace { spec: des_s, .. },
        ) => {
            if live_s.description != des_s.description {
                changes.push(FieldChange {
                    path: "description".into(),
                    before: Some(serde_json::json!(live_s.description)),
                    after: Some(serde_json::json!(des_s.description)),
                });
            }
        }
        (ManifestResource::Job { spec: live_s, .. }, ManifestResource::Job { spec: des_s, .. }) => {
            let mut l = (**live_s).clone();
            let mut d = (**des_s).clone();
            l.cron_expr = normalize_opt_string(l.cron_expr);
            d.cron_expr = normalize_opt_string(d.cron_expr);
            l.timezone = normalize_timezone(&l.timezone);
            d.timezone = normalize_timezone(&d.timezone);
            l.secret_refs.sort();
            d.secret_refs.sort();
            l.target_tags.sort();
            d.target_tags.sort();
            l.executor_config = canonicalize_json(l.executor_config);
            d.executor_config = canonicalize_json(d.executor_config);
            l.default_params = canonicalize_json(l.default_params);
            d.default_params = canonicalize_json(d.default_params);

            if let (Ok(lv), Ok(dv)) = (serde_json::to_value(l), serde_json::to_value(d)) {
                collect_json_diffs("", &lv, &dv, &mut changes);
            }
        }
        (
            ManifestResource::Workflow { spec: live_s, .. },
            ManifestResource::Workflow { spec: des_s, .. },
        ) => {
            let keep_ui = des_s.dag.ui.is_some();
            let mut l = (**live_s).clone();
            let mut d = (**des_s).clone();
            l.cron_expr = normalize_opt_string(l.cron_expr);
            d.cron_expr = normalize_opt_string(d.cron_expr);
            l.timezone = normalize_timezone(&l.timezone);
            d.timezone = normalize_timezone(&d.timezone);
            l.dag = canonicalize_dag(l.dag, keep_ui);
            d.dag = canonicalize_dag(d.dag, keep_ui);

            if let (Ok(lv), Ok(dv)) = (serde_json::to_value(l), serde_json::to_value(d)) {
                collect_json_diffs("", &lv, &dv, &mut changes);
            }
        }
        (
            ManifestResource::AlertChannel { spec: live_s, .. },
            ManifestResource::AlertChannel { spec: des_s, .. },
        ) => {
            let mut l = live_s.clone();
            let mut d = des_s.clone();
            l.events.sort_by_key(|e| e.as_str());
            d.events.sort_by_key(|e| e.as_str());
            l.config = canonicalize_json(l.config);
            d.config = canonicalize_json(d.config);

            // Handle write-only `config.secret` without leaking plaintext or causing false drift.
            let desired_secret = d
                .config
                .get("secret")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .map(ToOwned::to_owned);
            let live_has_secret = l
                .config
                .get("secret")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty());

            if let Some(obj) = d.config.as_object_mut() {
                obj.remove("secret");
            }
            if let Some(obj) = l.config.as_object_mut() {
                obj.remove("secret");
            }

            if let (Ok(lv), Ok(dv)) = (serde_json::to_value(l), serde_json::to_value(d)) {
                collect_json_diffs("", &lv, &dv, &mut changes);
            }

            match desired_secret.as_deref() {
                None | Some("") | Some(REDACTED_SECRET_PLACEHOLDER) => {
                    // Omit or "***" preserves the existing server-side secret -> zero drift.
                }
                Some(_) if !live_has_secret => {
                    changes.push(FieldChange {
                        path: "config.secret".into(),
                        before: None,
                        after: Some(serde_json::json!("<redacted>")),
                    });
                }
                Some(_) => {
                    changes.push(FieldChange {
                        path: "config.secret".into(),
                        before: Some(serde_json::json!("<redacted>")),
                        after: Some(serde_json::json!("<updated>")),
                    });
                    notes.push("config.secret is write-only and will be updated on apply".into());
                }
            }
        }
        (
            ManifestResource::WebhookTrigger { spec: live_s, .. },
            ManifestResource::WebhookTrigger { spec: des_s, .. },
        ) => {
            if live_s.target != des_s.target {
                changes.push(FieldChange {
                    path: "target".into(),
                    before: serde_json::to_value(&live_s.target).ok(),
                    after: serde_json::to_value(&des_s.target).ok(),
                });
            }
            if live_s.enabled != des_s.enabled {
                changes.push(FieldChange {
                    path: "enabled".into(),
                    before: Some(serde_json::json!(live_s.enabled)),
                    after: Some(serde_json::json!(des_s.enabled)),
                });
            }
            match des_s.signing_secret.as_deref().map(str::trim) {
                None | Some("") | Some(REDACTED_SECRET_PLACEHOLDER) => {
                    // Preserve server-side signing secret -> zero drift.
                }
                Some(_) if !live_has_signing_secret => {
                    changes.push(FieldChange {
                        path: "signing_secret".into(),
                        before: None,
                        after: Some(serde_json::json!("<redacted>")),
                    });
                }
                Some(_) => {
                    changes.push(FieldChange {
                        path: "signing_secret".into(),
                        before: Some(serde_json::json!("<redacted>")),
                        after: Some(serde_json::json!("<updated>")),
                    });
                    notes.push("signing_secret is write-only and will be updated on apply".into());
                }
            }
        }
        (
            ManifestResource::WorkflowTrigger { spec: live_s, .. },
            ManifestResource::WorkflowTrigger { spec: des_s, .. },
        ) => {
            if let (Ok(lv), Ok(dv)) = (serde_json::to_value(live_s), serde_json::to_value(des_s)) {
                collect_json_diffs("", &lv, &dv, &mut changes);
            }
        }
        _ => {
            changes.push(FieldChange {
                path: "kind".into(),
                before: Some(serde_json::json!(live.kind().as_str())),
                after: Some(serde_json::json!(desired.kind().as_str())),
            });
        }
    }

    (changes, notes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{DagEdge, DagNode, DagNodePosition, DagUiLayout};

    fn sample_resources() -> Vec<ManifestResource> {
        vec![
            ManifestResource::Job {
                metadata: ResourceMetadata {
                    name: "daily-etl".into(),
                    namespace: Some("data".into()),
                },
                spec: Box::new(JobSpec {
                    description: "Nightly ETL".into(),
                    enabled: true,
                    schedule_kind: ScheduleKind::Cron,
                    cron_expr: Some("0 2 * * *".into()),
                    timezone: "UTC".into(),
                    run_at: None,
                    misfire_policy: MisfirePolicy::FireOnce,
                    misfire_grace_ms: 60_000,
                    max_misfire_catchup: 100,
                    concurrency_policy: ConcurrencyPolicy::Forbid,
                    executor_type: ExecutorType::Shell,
                    executor_config: serde_json::json!({
                        "cmd": "echo hello {{params.env}}",
                        "optional_null": null
                    }),
                    default_params: serde_json::json!({"env": "prod"}),
                    secret_refs: vec!["DB_PASS".into()],
                    dispatch_mode: DispatchMode::Normal,
                    shard_total: 1,
                    target_group: "default".into(),
                    target_tags: vec!["etl".into()],
                    priority: 0,
                    timeout_ms: 300_000,
                    max_attempts: 2,
                    retry_backoff_ms: 10_000,
                    retry_backoff_factor: 2.0,
                    retry_max_backoff_ms: 300_000,
                }),
            },
            ManifestResource::Workflow {
                metadata: ResourceMetadata {
                    name: "order-pipeline".into(),
                    namespace: Some("data".into()),
                },
                spec: Box::new(WorkflowSpec {
                    description: "Process orders".into(),
                    enabled: true,
                    schedule_kind: ScheduleKind::None,
                    cron_expr: None,
                    timezone: "UTC".into(),
                    run_at: None,
                    misfire_policy: MisfirePolicy::FireOnce,
                    misfire_grace_ms: 60_000,
                    max_misfire_catchup: 100,
                    concurrency_policy: ConcurrencyPolicy::Allow,
                    dag: DagDefinition {
                        schema_version: 1,
                        nodes: vec![
                            DagNode {
                                key: "extract".into(),
                                label: Some("Extract".into()),
                                executor_type: ExecutorType::Shell,
                                executor_config: serde_json::json!({"cmd": "echo extract"}),
                                params_json: serde_json::json!({}),
                                secret_refs: vec![],
                                mode: crate::dag::DagNodeMode::Normal,
                                shard_total: 1,
                                map_config: None,
                                target_group: "default".into(),
                                target_tags: vec![],
                                priority: 0,
                                timeout_ms: 300_000,
                                max_attempts: 1,
                                retry_backoff_ms: 10_000,
                                retry_backoff_factor: 2.0,
                                retry_max_backoff_ms: 300_000,
                            },
                            DagNode {
                                key: "load".into(),
                                label: None,
                                executor_type: ExecutorType::Shell,
                                executor_config: serde_json::json!({"cmd": "echo load"}),
                                params_json: serde_json::json!({}),
                                secret_refs: vec![],
                                mode: crate::dag::DagNodeMode::Normal,
                                shard_total: 1,
                                map_config: None,
                                target_group: "default".into(),
                                target_tags: vec![],
                                priority: 0,
                                timeout_ms: 300_000,
                                max_attempts: 1,
                                retry_backoff_ms: 10_000,
                                retry_backoff_factor: 2.0,
                                retry_max_backoff_ms: 300_000,
                            },
                        ],
                        edges: vec![DagEdge {
                            from: "extract".into(),
                            to: "load".into(),
                            condition: DagEdgeCondition::OnSuccess,
                            expr: None,
                        }],
                        ui: None,
                    },
                }),
            },
            ManifestResource::AlertChannel {
                metadata: ResourceMetadata {
                    name: "oncall-feishu".into(),
                    namespace: Some("data".into()),
                },
                spec: AlertChannelSpec {
                    kind: AlertChannelKind::Feishu,
                    enabled: true,
                    events: vec![AlertEventKind::ExecutionFailed],
                    config: serde_json::json!({ "url": "https://example.com/hook" }),
                    max_retries: 3,
                },
            },
            ManifestResource::WebhookTrigger {
                metadata: ResourceMetadata {
                    name: "github-push".into(),
                    namespace: Some("data".into()),
                },
                spec: WebhookTriggerSpec {
                    target: TargetRef {
                        kind: TargetKind::Workflow,
                        name: "order-pipeline".into(),
                    },
                    signing_secret: None,
                    enabled: true,
                },
            },
            ManifestResource::WorkflowTrigger {
                metadata: ResourceMetadata {
                    name: "after-etl".into(),
                    namespace: Some("data".into()),
                },
                spec: WorkflowTriggerSpec {
                    source: TargetRef {
                        kind: TargetKind::Job,
                        name: "daily-etl".into(),
                    },
                    on_status: WorkflowTriggerStatus::Succeeded,
                    target_workflow: "order-pipeline".into(),
                    enabled: true,
                },
            },
        ]
    }

    #[test]
    fn yaml_and_json_roundtrip() {
        let items = sample_resources();
        let yaml = serialize_manifests(&items, ManifestFormat::Yaml).unwrap();
        let parsed = parse_manifests(&yaml, ManifestFormat::Yaml).unwrap();
        assert_eq!(parsed.len(), items.len());
        assert_eq!(parsed, items);

        let json = serialize_manifests(&items, ManifestFormat::Json).unwrap();
        let parsed_json = parse_manifests(&json, ManifestFormat::Json).unwrap();
        assert_eq!(parsed_json, items);
    }

    #[test]
    fn toml_bundle_strips_nulls_and_roundtrips() {
        let items = sample_resources();
        let toml_text = serialize_manifests(&items, ManifestFormat::Toml).unwrap();
        let parsed = parse_manifests(&toml_text, ManifestFormat::Toml).unwrap();
        assert_eq!(parsed.len(), items.len());

        // Null inside executor_config was stripped for TOML compatibility.
        let ManifestResource::Job { spec, .. } = &parsed[0] else {
            panic!("expected job");
        };
        assert_eq!(
            spec.executor_config,
            serde_json::json!({ "cmd": "echo hello {{params.env}}" })
        );
    }

    #[test]
    fn toml_single_document_parses() {
        let input = r#"
api_version = "schedar.dev/v1"
kind = "Job"

[metadata]
name = "single-job"
namespace = "ops"

[spec]
schedule_kind = "none"
executor_type = "shell"
executor_config = { cmd = "date" }
"#;
        let parsed = parse_manifests(input, ManifestFormat::Toml).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].kind(), ResourceKind::Job);
        assert_eq!(parsed[0].namespace(), "ops");
        assert_eq!(parsed[0].name(), "single-job");
    }

    #[test]
    fn env_var_substitution_preserves_workflow_templates() {
        let input = "secret: ${MY_SECRET}\nurl: ${BASE_URL:-https://default.local}\ncmd: echo {{params.env}} $$HOME";
        let rendered = substitute_env_vars(input, |key| match key {
            "MY_SECRET" => Some("s3cr3t".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(
            rendered,
            "secret: s3cr3t\nurl: https://default.local\ncmd: echo {{params.env}} $HOME"
        );

        let err = substitute_env_vars("secret: ${MISSING_VAR}", |_| None).unwrap_err();
        assert!(err.to_string().contains("MISSING_VAR"));
    }

    #[test]
    fn diff_ignores_ui_layout_and_redacted_secrets() {
        let mut live_items = sample_resources();
        let desired_items = sample_resources();

        // Add UI layout to live workflow.
        if let ManifestResource::Workflow { spec, .. } = &mut live_items[1] {
            let mut positions = BTreeMap::new();
            positions.insert("extract".into(), DagNodePosition { x: 10.0, y: 20.0 });
            spec.dag.ui = Some(DagUiLayout {
                positions,
                viewport: None,
            });
        }
        let (wf_changes, _) = diff_resource(&live_items[1], &desired_items[1], false);
        assert!(
            wf_changes.is_empty(),
            "expected ui layout ignored: {wf_changes:?}"
        );

        // Live alert channel has redacted secret "***"; desired omits secret -> 0 drift.
        if let ManifestResource::AlertChannel { spec, .. } = &mut live_items[2] {
            spec.config = serde_json::json!({
                "url": "https://example.com/hook",
                "secret": "***"
            });
        }
        let (alert_changes, _) = diff_resource(&live_items[2], &desired_items[2], false);
        assert!(
            alert_changes.is_empty(),
            "expected redacted secret ignored: {alert_changes:?}"
        );

        // Providing a new alert secret shows redacted diff, never plaintext.
        let mut updated_alert = desired_items[2].clone();
        if let ManifestResource::AlertChannel { spec, .. } = &mut updated_alert {
            spec.config = serde_json::json!({
                "url": "https://example.com/hook",
                "secret": "top-secret-value"
            });
        }
        let (alert_changes, _) = diff_resource(&live_items[2], &updated_alert, false);
        assert_eq!(alert_changes.len(), 1);
        assert_eq!(alert_changes[0].path, "config.secret");
        let serialized = serde_json::to_string(&alert_changes).unwrap();
        assert!(!serialized.contains("top-secret-value"));

        // Webhook signing secret redacted in diff and ignored when omitted.
        let (wh_no_diff, _) = diff_resource(&live_items[3], &desired_items[3], true);
        assert!(wh_no_diff.is_empty());
        let mut updated_wh = desired_items[3].clone();
        if let ManifestResource::WebhookTrigger { spec, .. } = &mut updated_wh {
            spec.signing_secret = Some("whsec_super_secret".into());
        }
        let (wh_diff, _) = diff_resource(&live_items[3], &updated_wh, true);
        assert_eq!(wh_diff.len(), 1);
        assert_eq!(wh_diff[0].path, "signing_secret");
        let wh_json = serde_json::to_string(&wh_diff).unwrap();
        assert!(!wh_json.contains("whsec_super_secret"));
    }

    #[test]
    fn rejects_unsupported_api_version() {
        let yaml = "apiVersion: schedar.dev/v99\nkind: Namespace\nmetadata:\n  name: test\n";
        let err = parse_manifests(yaml, ManifestFormat::Yaml).unwrap_err();
        assert!(err.to_string().contains("v99"));
    }

    #[test]
    fn example_yaml_and_toml_manifests_parse_identically() {
        let yaml_raw = include_str!("../../../examples/gitops/sample-stack.yaml");
        let toml_raw = include_str!("../../../examples/gitops/sample-stack.toml");
        let yaml_sub = substitute_env_vars(yaml_raw, |_| None).unwrap();
        let toml_sub = substitute_env_vars(toml_raw, |_| None).unwrap();
        let yaml_items = parse_manifests(&yaml_sub, ManifestFormat::Yaml).unwrap();
        let toml_items = parse_manifests(&toml_sub, ManifestFormat::Toml).unwrap();
        assert_eq!(yaml_items.len(), 6);
        assert_eq!(yaml_items, toml_items);
    }
}
