//! Declarative GitOps loader, validator, planner/differ, applier, and exporter.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use schedar_core::{
    compute_initial_next_fire_at, diff_resource, parse_manifests, redact_alert_channel_config,
    serialize_manifests, substitute_env_vars, validate_dag, AlertChannel, DagDefinition, Job,
    ManifestFormat, ManifestResource, Namespace, NamespaceSpec, PlanAction, PlanEntry,
    ReconcilePlan, ResourceKey, ResourceKind, ResourceMetadata, TargetKind, TargetRef,
    WebhookTrigger, WebhookTriggerSpec, Workflow, WorkflowSpec, WorkflowTrigger,
    WorkflowTriggerSpec, DEFAULT_NAMESPACE, REDACTED_SECRET_PLACEHOLDER,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::client::{CreateWebhookTriggerDto, SchedarClient, WorkflowDetailDto};

/// Sentinel error returned by `schedarctl diff --exit-code` when drift is detected (exit code `2`).
#[derive(Debug, Clone)]
pub struct DriftDetectedError;

impl std::fmt::Display for DriftDetectedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("configuration drift detected")
    }
}

impl std::error::Error for DriftDetectedError {}

/// Abstract REST API surface used by GitOps reconciliation (implemented by `SchedarClient`
/// and by in-process router adapters in integration tests).
#[async_trait]
pub trait GitOpsApi: Send + Sync {
    async fn list_namespaces(&self) -> Result<Vec<Namespace>>;
    async fn create_namespace(&self, name: &str, description: &str) -> Result<Namespace>;

    async fn list_jobs(&self, namespace: &str) -> Result<Vec<Job>>;
    async fn create_job(&self, payload: serde_json::Value) -> Result<Job>;
    async fn update_job(&self, id: Uuid, payload: serde_json::Value) -> Result<Job>;
    async fn delete_job(&self, id: Uuid) -> Result<()>;

    async fn list_workflows(&self, namespace: &str) -> Result<Vec<Workflow>>;
    async fn get_workflow(&self, id: Uuid) -> Result<WorkflowDetailDto>;
    async fn create_workflow(&self, payload: serde_json::Value) -> Result<WorkflowDetailDto>;
    async fn update_workflow(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowDetailDto>;
    async fn delete_workflow(&self, id: Uuid) -> Result<()>;

    async fn list_alert_channels(&self, namespace: &str) -> Result<Vec<AlertChannel>>;
    async fn create_alert_channel(&self, payload: serde_json::Value) -> Result<AlertChannel>;
    async fn update_alert_channel(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<AlertChannel>;
    async fn delete_alert_channel(&self, id: Uuid) -> Result<()>;

    async fn list_webhook_triggers(&self, namespace: &str) -> Result<Vec<WebhookTrigger>>;
    async fn create_webhook_trigger(
        &self,
        payload: serde_json::Value,
    ) -> Result<CreateWebhookTriggerDto>;
    async fn update_webhook_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WebhookTrigger>;
    async fn delete_webhook_trigger(&self, id: Uuid) -> Result<()>;

    async fn list_workflow_triggers(&self, namespace: &str) -> Result<Vec<WorkflowTrigger>>;
    async fn create_workflow_trigger(&self, payload: serde_json::Value) -> Result<WorkflowTrigger>;
    async fn update_workflow_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowTrigger>;
    async fn delete_workflow_trigger(&self, id: Uuid) -> Result<()>;
}

#[async_trait]
impl GitOpsApi for SchedarClient {
    async fn list_namespaces(&self) -> Result<Vec<Namespace>> {
        self.list_namespaces().await
    }

    async fn create_namespace(&self, name: &str, description: &str) -> Result<Namespace> {
        self.create_namespace(name, description).await
    }

    async fn list_jobs(&self, namespace: &str) -> Result<Vec<Job>> {
        self.list_jobs(namespace).await
    }

    async fn create_job(&self, payload: serde_json::Value) -> Result<Job> {
        self.create_job(payload).await
    }

    async fn update_job(&self, id: Uuid, payload: serde_json::Value) -> Result<Job> {
        self.update_job(id, payload).await
    }

    async fn delete_job(&self, id: Uuid) -> Result<()> {
        self.delete_job(id).await
    }

    async fn list_workflows(&self, namespace: &str) -> Result<Vec<Workflow>> {
        self.list_workflows(namespace).await
    }

    async fn get_workflow(&self, id: Uuid) -> Result<WorkflowDetailDto> {
        self.get_workflow(id).await
    }

    async fn create_workflow(&self, payload: serde_json::Value) -> Result<WorkflowDetailDto> {
        self.create_workflow(payload).await
    }

    async fn update_workflow(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowDetailDto> {
        self.update_workflow(id, payload).await
    }

    async fn delete_workflow(&self, id: Uuid) -> Result<()> {
        self.delete_workflow(id).await
    }

    async fn list_alert_channels(&self, namespace: &str) -> Result<Vec<AlertChannel>> {
        self.list_alert_channels(namespace).await
    }

    async fn create_alert_channel(&self, payload: serde_json::Value) -> Result<AlertChannel> {
        let ns = payload
            .get("namespace")
            .and_then(|v| v.as_str())
            .unwrap_or(DEFAULT_NAMESPACE);
        let name = payload.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let kind = payload.get("kind").and_then(|v| v.as_str()).unwrap_or("");
        let events: Vec<String> = payload
            .get("events")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let config_json = payload
            .get("config_json")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let max_retries = payload
            .get("max_retries")
            .and_then(|v| v.as_i64())
            .unwrap_or(3) as i32;
        let created = self
            .create_alert_channel(ns, name, kind, &events, config_json, max_retries)
            .await?;
        if payload.get("enabled").and_then(|v| v.as_bool()) == Some(false) {
            return self
                .update_alert_channel(created.id, serde_json::json!({ "enabled": false }))
                .await;
        }
        Ok(created)
    }

    async fn update_alert_channel(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<AlertChannel> {
        self.update_alert_channel(id, payload).await
    }

    async fn delete_alert_channel(&self, id: Uuid) -> Result<()> {
        self.delete_alert_channel(id).await
    }

    async fn list_webhook_triggers(&self, namespace: &str) -> Result<Vec<WebhookTrigger>> {
        self.list_webhook_triggers(namespace).await
    }

    async fn create_webhook_trigger(
        &self,
        payload: serde_json::Value,
    ) -> Result<CreateWebhookTriggerDto> {
        self.create_webhook_trigger(payload).await
    }

    async fn update_webhook_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WebhookTrigger> {
        self.update_webhook_trigger(id, payload).await
    }

    async fn delete_webhook_trigger(&self, id: Uuid) -> Result<()> {
        self.delete_webhook_trigger(id).await
    }

    async fn list_workflow_triggers(&self, namespace: &str) -> Result<Vec<WorkflowTrigger>> {
        self.list_workflow_triggers(namespace).await
    }

    async fn create_workflow_trigger(&self, payload: serde_json::Value) -> Result<WorkflowTrigger> {
        self.create_workflow_trigger(payload).await
    }

    async fn update_workflow_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowTrigger> {
        self.update_workflow_trigger(id, payload).await
    }

    async fn delete_workflow_trigger(&self, id: Uuid) -> Result<()> {
        self.delete_workflow_trigger(id).await
    }
}

/// Options controlling manifest loading from files, directories, or stdin.
#[derive(Debug, Clone)]
pub struct LoadOptions {
    pub paths: Vec<PathBuf>,
    pub recursive: bool,
    pub namespace_override: Option<String>,
    pub env_subst: bool,
    pub format_override: Option<ManifestFormat>,
}

/// Options controlling GitOps diff / plan / apply.
#[derive(Debug, Clone, Default)]
pub struct PlanOptions {
    pub prune: bool,
    pub target_namespaces: Vec<String>,
}

/// Options controlling GitOps export.
#[derive(Debug, Clone)]
pub struct ExportOptions {
    pub namespace: String,
    pub kinds: BTreeSet<ResourceKind>,
    pub format: ManifestFormat,
}

/// One-time webhook invoke token emitted when creating a new `WebhookTrigger`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreatedWebhookToken {
    pub namespace: String,
    pub name: String,
    pub id: Uuid,
    pub token: String,
}

/// Final result returned by `apply_manifests`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplyReport {
    pub dry_run: bool,
    pub plan: ReconcilePlan,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_webhook_tokens: Vec<CreatedWebhookToken>,
}

/// Result returned by `export_manifests`.
#[derive(Debug, Clone)]
pub struct ExportResult {
    pub resources: Vec<ManifestResource>,
    pub warnings: Vec<String>,
}

/// Loads declarative manifests from file paths, directories, or stdin (`-`).
pub fn load_manifests(opts: &LoadOptions) -> Result<Vec<ManifestResource>> {
    if opts.paths.is_empty() {
        bail!("at least one -f/--file path is required");
    }

    let mut resources = Vec::new();
    for path in &opts.paths {
        if path.as_os_str() == "-" {
            let mut raw = String::new();
            std::io::stdin()
                .read_to_string(&mut raw)
                .context("failed to read manifests from stdin")?;
            let fmt = opts.format_override.unwrap_or(ManifestFormat::Yaml);
            let rendered = if opts.env_subst {
                substitute_env_vars(&raw, |k| std::env::var(k).ok())
                    .context("stdin environment variable substitution failed")?
            } else {
                raw
            };
            let parsed =
                parse_manifests(&rendered, fmt).context("failed to parse manifests from stdin")?;
            resources.extend(parsed);
        } else if path.is_dir() {
            let mut files = Vec::new();
            collect_manifest_files(path, opts.recursive, &mut files)?;
            files.sort();
            for file in files {
                resources.extend(load_single_file(&file, opts)?);
            }
        } else {
            resources.extend(load_single_file(path, opts)?);
        }
    }

    let ns_override = opts
        .namespace_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    for res in &mut resources {
        if matches!(res, ManifestResource::Namespace { .. }) {
            continue;
        }
        let declared_ns = res
            .metadata()
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (ns_override, declared_ns) {
            (Some(target_ns), Some(explicit_ns)) if explicit_ns != target_ns => {
                bail!(
                    "{} `{}` declares namespace `{}` which conflicts with --namespace `{}`",
                    res.kind(),
                    res.name(),
                    explicit_ns,
                    target_ns
                );
            }
            (Some(target_ns), _) => {
                res.set_namespace(Some(target_ns.to_string()));
            }
            (None, None) => {
                res.set_namespace(Some(DEFAULT_NAMESPACE.to_string()));
            }
            (None, Some(explicit_ns)) => {
                res.set_namespace(Some(explicit_ns.to_string()));
            }
        }
    }

    Ok(resources)
}

fn collect_manifest_files(dir: &Path, recursive: bool, out: &mut Vec<PathBuf>) -> Result<()> {
    let entries = std::fs::read_dir(dir)
        .with_context(|| format!("failed to read directory {}", dir.display()))?;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            if recursive {
                collect_manifest_files(&path, true, out)?;
            }
        } else if ManifestFormat::from_path(&path).is_some() {
            out.push(path);
        }
    }
    Ok(())
}

fn load_single_file(path: &Path, opts: &LoadOptions) -> Result<Vec<ManifestResource>> {
    let fmt = opts
        .format_override
        .or_else(|| ManifestFormat::from_path(path))
        .with_context(|| {
            format!(
                "cannot infer manifest format for `{}` (expected .yaml/.yml/.toml/.json or pass --format)",
                path.display()
            )
        })?;
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read manifest file {}", path.display()))?;
    let rendered = if opts.env_subst {
        substitute_env_vars(&raw, |k| std::env::var(k).ok()).with_context(|| {
            format!(
                "environment variable substitution failed in {}",
                path.display()
            )
        })?
    } else {
        raw
    };
    parse_manifests(&rendered, fmt)
        .with_context(|| format!("failed to parse manifest file {}", path.display()))
}

/// Parses comma-separated `--kinds` filter strings into a `BTreeSet<ResourceKind>`.
pub fn parse_kinds_filter(raw: &str) -> Result<BTreeSet<ResourceKind>> {
    let mut set = BTreeSet::new();
    for token in raw.split(',') {
        let t = token.trim();
        if t.is_empty() {
            continue;
        }
        match t.to_ascii_lowercase().as_str() {
            "triggers" | "trigger" => {
                set.insert(ResourceKind::WebhookTrigger);
                set.insert(ResourceKind::WorkflowTrigger);
            }
            "all" => {
                set.insert(ResourceKind::Namespace);
                set.insert(ResourceKind::Job);
                set.insert(ResourceKind::Workflow);
                set.insert(ResourceKind::AlertChannel);
                set.insert(ResourceKind::WebhookTrigger);
                set.insert(ResourceKind::WorkflowTrigger);
            }
            other => {
                let kind = ResourceKind::from_str(other)
                    .with_context(|| format!("unknown resource kind `{other}` in --kinds"))?;
                set.insert(kind);
            }
        }
    }
    if set.is_empty() {
        bail!("--kinds must specify at least one resource kind");
    }
    Ok(set)
}

#[derive(Default)]
struct NamespaceSnapshot {
    jobs_by_name: BTreeMap<String, Job>,
    jobs_by_id: BTreeMap<Uuid, String>,
    workflows_by_name: BTreeMap<String, WorkflowDetailDto>,
    workflows_by_id: BTreeMap<Uuid, String>,
    alerts_by_name: BTreeMap<String, AlertChannel>,
    webhook_triggers_by_name: BTreeMap<String, WebhookTrigger>,
    workflow_triggers_by_name: BTreeMap<String, WorkflowTrigger>,
}

struct RemoteState {
    namespaces_by_name: BTreeMap<String, Namespace>,
    per_ns: BTreeMap<String, NamespaceSnapshot>,
}

impl RemoteState {
    fn resolve_target_name(&self, ns: &str, kind: TargetKind, id: Uuid) -> Option<String> {
        let snap = self.per_ns.get(ns)?;
        match kind {
            TargetKind::Job => snap.jobs_by_id.get(&id).cloned(),
            TargetKind::Workflow => snap.workflows_by_id.get(&id).cloned(),
        }
    }

    fn has_target(&self, ns: &str, kind: TargetKind, name: &str) -> bool {
        let Some(snap) = self.per_ns.get(ns) else {
            return false;
        };
        match kind {
            TargetKind::Job => snap.jobs_by_name.contains_key(name),
            TargetKind::Workflow => snap.workflows_by_name.contains_key(name),
        }
    }
}

async fn fetch_remote_state(
    api: &dyn GitOpsApi,
    target_namespaces: &[String],
) -> Result<RemoteState> {
    let namespaces = api.list_namespaces().await?;
    let mut namespaces_by_name = BTreeMap::new();
    for ns in namespaces {
        namespaces_by_name.insert(ns.name.clone(), ns);
    }

    let mut per_ns = BTreeMap::new();
    for ns in target_namespaces {
        if !namespaces_by_name.contains_key(ns) {
            continue;
        }
        let mut snap = NamespaceSnapshot::default();
        for job in api.list_jobs(ns).await? {
            snap.jobs_by_id.insert(job.id, job.name.clone());
            snap.jobs_by_name.insert(job.name.clone(), job);
        }
        for wf in api.list_workflows(ns).await? {
            let detail = api.get_workflow(wf.id).await?;
            snap.workflows_by_id.insert(wf.id, wf.name.clone());
            snap.workflows_by_name.insert(wf.name.clone(), detail);
        }
        for ch in api.list_alert_channels(ns).await? {
            snap.alerts_by_name.insert(ch.name.clone(), ch);
        }
        for wh in api.list_webhook_triggers(ns).await? {
            snap.webhook_triggers_by_name.insert(wh.name.clone(), wh);
        }
        for wt in api.list_workflow_triggers(ns).await? {
            snap.workflow_triggers_by_name.insert(wt.name.clone(), wt);
        }
        per_ns.insert(ns.clone(), snap);
    }

    Ok(RemoteState {
        namespaces_by_name,
        per_ns,
    })
}

fn target_namespaces_for(resources: &[ManifestResource], extra: &[String]) -> Vec<String> {
    let mut set = BTreeSet::new();
    for ns in extra {
        let trimmed = ns.trim();
        if !trimmed.is_empty() {
            set.insert(trimmed.to_string());
        }
    }
    for res in resources {
        if !matches!(res, ManifestResource::Namespace { .. }) {
            set.insert(res.namespace().to_string());
        }
    }
    set.into_iter().collect()
}

/// Validates manifests locally and against remote target state before any writes occur.
fn validate_manifests(resources: &[ManifestResource], remote: &RemoteState) -> Result<()> {
    let mut seen_keys = BTreeSet::new();
    let mut declared_jobs = BTreeSet::new();
    let mut declared_workflows = BTreeSet::new();

    for res in resources {
        let key = res.resource_key();
        if !seen_keys.insert(key.clone()) {
            bail!(
                "duplicate resource `{}` `{}` in namespace `{}`",
                key.kind,
                key.name,
                key.namespace
            );
        }
        match res {
            ManifestResource::Job { spec, metadata } => {
                if spec.misfire_grace_ms < 0 {
                    bail!("Job `{}` misfire_grace_ms must be >= 0", metadata.name);
                }
                if spec.max_misfire_catchup < 1 {
                    bail!("Job `{}` max_misfire_catchup must be >= 1", metadata.name);
                }
                if spec.timeout_ms <= 0 {
                    bail!("Job `{}` timeout_ms must be > 0", metadata.name);
                }
                if spec.max_attempts < 1 {
                    bail!("Job `{}` max_attempts must be >= 1", metadata.name);
                }
                let _ = compute_initial_next_fire_at(
                    spec.schedule_kind,
                    spec.cron_expr.as_deref(),
                    &spec.timezone,
                    spec.run_at,
                    chrono::Utc::now(),
                )
                .with_context(|| format!("invalid schedule on Job `{}`", metadata.name))?;
                declared_jobs.insert((res.namespace().to_string(), metadata.name.clone()));
            }
            ManifestResource::Workflow { spec, metadata } => {
                if spec.misfire_grace_ms < 0 {
                    bail!("Workflow `{}` misfire_grace_ms must be >= 0", metadata.name);
                }
                if spec.max_misfire_catchup < 1 {
                    bail!(
                        "Workflow `{}` max_misfire_catchup must be >= 1",
                        metadata.name
                    );
                }
                validate_dag(&spec.dag)
                    .with_context(|| format!("invalid DAG on Workflow `{}`", metadata.name))?;
                let _ = compute_initial_next_fire_at(
                    spec.schedule_kind,
                    spec.cron_expr.as_deref(),
                    &spec.timezone,
                    spec.run_at,
                    chrono::Utc::now(),
                )
                .with_context(|| format!("invalid schedule on Workflow `{}`", metadata.name))?;
                declared_workflows.insert((res.namespace().to_string(), metadata.name.clone()));
            }
            ManifestResource::AlertChannel { spec, metadata } => {
                if spec.events.is_empty() {
                    bail!(
                        "AlertChannel `{}` requires at least one event",
                        metadata.name
                    );
                }
                if spec.max_retries < 1 {
                    bail!("AlertChannel `{}` max_retries must be >= 1", metadata.name);
                }
                let url = spec
                    .config
                    .get("url")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if !url.starts_with("http://") && !url.starts_with("https://") {
                    bail!(
                        "AlertChannel `{}` config.url must start with http:// or https://",
                        metadata.name
                    );
                }
            }
            ManifestResource::Namespace { .. }
            | ManifestResource::WebhookTrigger { .. }
            | ManifestResource::WorkflowTrigger { .. } => {}
        }
    }

    // Validate trigger target references exist in either the manifest batch or remote state.
    for res in resources {
        let ns = res.namespace();
        match res {
            ManifestResource::WebhookTrigger { metadata, spec } => {
                let exists_local = match spec.target.kind {
                    TargetKind::Job => {
                        declared_jobs.contains(&(ns.to_string(), spec.target.name.clone()))
                    }
                    TargetKind::Workflow => {
                        declared_workflows.contains(&(ns.to_string(), spec.target.name.clone()))
                    }
                };
                if !exists_local && !remote.has_target(ns, spec.target.kind, &spec.target.name) {
                    bail!(
                        "WebhookTrigger `{}` in namespace `{}` references missing {} `{}`",
                        metadata.name,
                        ns,
                        spec.target.kind,
                        spec.target.name
                    );
                }
            }
            ManifestResource::WorkflowTrigger { metadata, spec } => {
                let source_local = match spec.source.kind {
                    TargetKind::Job => {
                        declared_jobs.contains(&(ns.to_string(), spec.source.name.clone()))
                    }
                    TargetKind::Workflow => {
                        declared_workflows.contains(&(ns.to_string(), spec.source.name.clone()))
                    }
                };
                if !source_local && !remote.has_target(ns, spec.source.kind, &spec.source.name) {
                    bail!(
                        "WorkflowTrigger `{}` in namespace `{}` references missing source {} `{}`",
                        metadata.name,
                        ns,
                        spec.source.kind,
                        spec.source.name
                    );
                }
                let target_local =
                    declared_workflows.contains(&(ns.to_string(), spec.target_workflow.clone()));
                if !target_local
                    && !remote.has_target(ns, TargetKind::Workflow, &spec.target_workflow)
                {
                    bail!(
                        "WorkflowTrigger `{}` in namespace `{}` references missing target workflow `{}`",
                        metadata.name,
                        ns,
                        spec.target_workflow
                    );
                }
            }
            _ => {}
        }
    }

    Ok(())
}

fn job_to_manifest(ns: &str, job: &Job) -> ManifestResource {
    ManifestResource::Job {
        metadata: ResourceMetadata {
            name: job.name.clone(),
            namespace: Some(ns.to_string()),
        },
        spec: Box::new(schedar_core::JobSpec {
            description: job.description.clone(),
            enabled: job.enabled,
            schedule_kind: job.schedule_kind,
            cron_expr: job.cron_expr.clone(),
            timezone: job.timezone.clone(),
            run_at: job.run_at,
            misfire_policy: job.misfire_policy,
            misfire_grace_ms: job.misfire_grace_ms,
            max_misfire_catchup: job.max_misfire_catchup,
            concurrency_policy: job.concurrency_policy,
            executor_type: job.executor_type,
            executor_config: job.executor_config.clone(),
            default_params: job.default_params.clone(),
            secret_refs: job.secret_refs.clone(),
            dispatch_mode: job.dispatch_mode,
            shard_total: job.shard_total,
            target_group: job.target_group.clone(),
            target_tags: job.target_tags.clone(),
            priority: job.priority,
            timeout_ms: job.timeout_ms,
            max_attempts: job.max_attempts,
            retry_backoff_ms: job.retry_backoff_ms,
            retry_backoff_factor: job.retry_backoff_factor,
            retry_max_backoff_ms: job.retry_max_backoff_ms,
        }),
    }
}

fn workflow_to_manifest(ns: &str, detail: &WorkflowDetailDto) -> Result<ManifestResource> {
    let wf = &detail.workflow;
    let dag: DagDefinition = serde_json::from_value(detail.active_version.dag_json.clone())
        .with_context(|| format!("failed to decode active DAG for workflow `{}`", wf.name))?;
    Ok(ManifestResource::Workflow {
        metadata: ResourceMetadata {
            name: wf.name.clone(),
            namespace: Some(ns.to_string()),
        },
        spec: Box::new(WorkflowSpec {
            description: wf.description.clone(),
            enabled: wf.enabled,
            schedule_kind: wf.schedule_kind,
            cron_expr: wf.cron_expr.clone(),
            timezone: wf.timezone.clone(),
            run_at: wf.run_at,
            misfire_policy: wf.misfire_policy,
            misfire_grace_ms: wf.misfire_grace_ms,
            max_misfire_catchup: wf.max_misfire_catchup,
            concurrency_policy: wf.concurrency_policy,
            dag,
        }),
    })
}

fn alert_to_manifest(ns: &str, ch: &AlertChannel, strip_redacted_secret: bool) -> ManifestResource {
    let mut cfg = redact_alert_channel_config(&ch.config_json);
    if strip_redacted_secret {
        if let Some(obj) = cfg.as_object_mut() {
            if obj.get("secret").and_then(|v| v.as_str()) == Some(REDACTED_SECRET_PLACEHOLDER) {
                obj.remove("secret");
            }
        }
    }
    ManifestResource::AlertChannel {
        metadata: ResourceMetadata {
            name: ch.name.clone(),
            namespace: Some(ns.to_string()),
        },
        spec: schedar_core::AlertChannelSpec {
            kind: ch.kind,
            enabled: ch.enabled,
            events: ch.events.clone(),
            config: cfg,
            max_retries: ch.max_retries,
        },
    }
}

fn webhook_trigger_to_manifest(
    ns: &str,
    wh: &WebhookTrigger,
    remote: &RemoteState,
) -> Option<ManifestResource> {
    let target_name = remote.resolve_target_name(ns, wh.target_kind, wh.target_id)?;
    Some(ManifestResource::WebhookTrigger {
        metadata: ResourceMetadata {
            name: wh.name.clone(),
            namespace: Some(ns.to_string()),
        },
        spec: WebhookTriggerSpec {
            target: TargetRef {
                kind: wh.target_kind,
                name: target_name,
            },
            signing_secret: None,
            enabled: wh.enabled,
        },
    })
}

fn workflow_trigger_to_manifest(
    ns: &str,
    wt: &WorkflowTrigger,
    remote: &RemoteState,
) -> Option<ManifestResource> {
    let source_name = remote.resolve_target_name(ns, wt.source_kind, wt.source_id)?;
    let target_wf_name =
        remote.resolve_target_name(ns, TargetKind::Workflow, wt.target_workflow_id)?;
    Some(ManifestResource::WorkflowTrigger {
        metadata: ResourceMetadata {
            name: wt.name.clone(),
            namespace: Some(ns.to_string()),
        },
        spec: WorkflowTriggerSpec {
            source: TargetRef {
                kind: wt.source_kind,
                name: source_name,
            },
            on_status: wt.on_status,
            target_workflow: target_wf_name,
            enabled: wt.enabled,
        },
    })
}

fn build_plan_from_state(
    resources: &[ManifestResource],
    remote: &RemoteState,
    opts: &PlanOptions,
) -> Result<(ReconcilePlan, Vec<ManifestResource>)> {
    let mut ordered = resources.to_vec();
    ordered.sort_by(|a, b| {
        (a.kind().apply_order(), a.namespace(), a.name()).cmp(&(
            b.kind().apply_order(),
            b.namespace(),
            b.name(),
        ))
    });

    let mut entries = Vec::new();
    let mut desired_keys = BTreeSet::new();

    for desired in &ordered {
        let key = desired.resource_key();
        desired_keys.insert(key.clone());
        let ns = key.namespace.as_str();
        let name = key.name.as_str();

        let (live_opt, live_has_secret) = match desired {
            ManifestResource::Namespace { .. } => {
                let live =
                    remote
                        .namespaces_by_name
                        .get(name)
                        .map(|n| ManifestResource::Namespace {
                            metadata: ResourceMetadata {
                                name: n.name.clone(),
                                namespace: None,
                            },
                            spec: NamespaceSpec {
                                description: n.description.clone(),
                            },
                        });
                (live, false)
            }
            ManifestResource::Job { .. } => {
                let live = remote
                    .per_ns
                    .get(ns)
                    .and_then(|s| s.jobs_by_name.get(name))
                    .map(|j| job_to_manifest(ns, j));
                (live, false)
            }
            ManifestResource::Workflow { .. } => {
                let live = match remote
                    .per_ns
                    .get(ns)
                    .and_then(|s| s.workflows_by_name.get(name))
                {
                    Some(detail) => Some(workflow_to_manifest(ns, detail)?),
                    None => None,
                };
                (live, false)
            }
            ManifestResource::AlertChannel { .. } => {
                let live = remote
                    .per_ns
                    .get(ns)
                    .and_then(|s| s.alerts_by_name.get(name))
                    .map(|ch| alert_to_manifest(ns, ch, false));
                (live, false)
            }
            ManifestResource::WebhookTrigger { .. } => {
                let live_rec = remote
                    .per_ns
                    .get(ns)
                    .and_then(|s| s.webhook_triggers_by_name.get(name));
                match live_rec {
                    Some(wh) => {
                        let target_name = remote
                            .resolve_target_name(ns, wh.target_kind, wh.target_id)
                            .unwrap_or_else(|| wh.target_id.to_string());
                        let live = ManifestResource::WebhookTrigger {
                            metadata: ResourceMetadata {
                                name: wh.name.clone(),
                                namespace: Some(ns.to_string()),
                            },
                            spec: WebhookTriggerSpec {
                                target: TargetRef {
                                    kind: wh.target_kind,
                                    name: target_name,
                                },
                                signing_secret: None,
                                enabled: wh.enabled,
                            },
                        };
                        (Some(live), wh.has_signing_secret)
                    }
                    None => (None, false),
                }
            }
            ManifestResource::WorkflowTrigger { .. } => {
                let live_rec = remote
                    .per_ns
                    .get(ns)
                    .and_then(|s| s.workflow_triggers_by_name.get(name));
                match live_rec {
                    Some(wt) => {
                        let source_name = remote
                            .resolve_target_name(ns, wt.source_kind, wt.source_id)
                            .unwrap_or_else(|| wt.source_id.to_string());
                        let target_wf_name = remote
                            .resolve_target_name(ns, TargetKind::Workflow, wt.target_workflow_id)
                            .unwrap_or_else(|| wt.target_workflow_id.to_string());
                        let live = ManifestResource::WorkflowTrigger {
                            metadata: ResourceMetadata {
                                name: wt.name.clone(),
                                namespace: Some(ns.to_string()),
                            },
                            spec: WorkflowTriggerSpec {
                                source: TargetRef {
                                    kind: wt.source_kind,
                                    name: source_name,
                                },
                                on_status: wt.on_status,
                                target_workflow: target_wf_name,
                                enabled: wt.enabled,
                            },
                        };
                        (Some(live), false)
                    }
                    None => (None, false),
                }
            }
        };

        let entry = match live_opt {
            None => PlanEntry {
                kind: key.kind,
                namespace: key.namespace,
                name: key.name,
                action: PlanAction::Create,
                notes: Vec::new(),
            },
            Some(live) => {
                // Namespace updates aren't exposed via API yet; treat existing namespace as unchanged.
                if matches!(desired, ManifestResource::Namespace { .. }) {
                    PlanEntry {
                        kind: key.kind,
                        namespace: key.namespace,
                        name: key.name,
                        action: PlanAction::Unchanged,
                        notes: Vec::new(),
                    }
                } else {
                    let (changes, notes) = diff_resource(&live, desired, live_has_secret);
                    let action = if changes.is_empty() {
                        PlanAction::Unchanged
                    } else {
                        PlanAction::Update { changes }
                    };
                    PlanEntry {
                        kind: key.kind,
                        namespace: key.namespace,
                        name: key.name,
                        action,
                        notes,
                    }
                }
            }
        };
        entries.push(entry);
    }

    // Prune orphaned resources in target namespaces in reverse dependency order.
    // Namespaces and Secrets are never pruned automatically.
    if opts.prune {
        for (ns, snap) in &remote.per_ns {
            for wt in snap.workflow_triggers_by_name.values() {
                let k = ResourceKey {
                    kind: ResourceKind::WorkflowTrigger,
                    namespace: ns.clone(),
                    name: wt.name.clone(),
                };
                if !desired_keys.contains(&k) {
                    entries.push(PlanEntry {
                        kind: k.kind,
                        namespace: k.namespace,
                        name: k.name,
                        action: PlanAction::Delete,
                        notes: Vec::new(),
                    });
                }
            }
            for wh in snap.webhook_triggers_by_name.values() {
                let k = ResourceKey {
                    kind: ResourceKind::WebhookTrigger,
                    namespace: ns.clone(),
                    name: wh.name.clone(),
                };
                if !desired_keys.contains(&k) {
                    entries.push(PlanEntry {
                        kind: k.kind,
                        namespace: k.namespace,
                        name: k.name,
                        action: PlanAction::Delete,
                        notes: Vec::new(),
                    });
                }
            }
            for ch in snap.alerts_by_name.values() {
                let k = ResourceKey {
                    kind: ResourceKind::AlertChannel,
                    namespace: ns.clone(),
                    name: ch.name.clone(),
                };
                if !desired_keys.contains(&k) {
                    entries.push(PlanEntry {
                        kind: k.kind,
                        namespace: k.namespace,
                        name: k.name,
                        action: PlanAction::Delete,
                        notes: Vec::new(),
                    });
                }
            }
            for detail in snap.workflows_by_name.values() {
                let k = ResourceKey {
                    kind: ResourceKind::Workflow,
                    namespace: ns.clone(),
                    name: detail.workflow.name.clone(),
                };
                if !desired_keys.contains(&k) {
                    entries.push(PlanEntry {
                        kind: k.kind,
                        namespace: k.namespace,
                        name: k.name,
                        action: PlanAction::Delete,
                        notes: Vec::new(),
                    });
                }
            }
            for job in snap.jobs_by_name.values() {
                let k = ResourceKey {
                    kind: ResourceKind::Job,
                    namespace: ns.clone(),
                    name: job.name.clone(),
                };
                if !desired_keys.contains(&k) {
                    entries.push(PlanEntry {
                        kind: k.kind,
                        namespace: k.namespace,
                        name: k.name,
                        action: PlanAction::Delete,
                        notes: Vec::new(),
                    });
                }
            }
        }
    }

    Ok((ReconcilePlan::from_entries(entries), ordered))
}

/// Computes a read-only reconciliation plan (`GET` calls only — works with `viewer` role).
pub async fn plan_manifests(
    api: &dyn GitOpsApi,
    resources: &[ManifestResource],
    opts: &PlanOptions,
) -> Result<ReconcilePlan> {
    let target_ns = target_namespaces_for(resources, &opts.target_namespaces);
    let remote = fetch_remote_state(api, &target_ns).await?;
    validate_manifests(resources, &remote)?;
    let (plan, _) = build_plan_from_state(resources, &remote, opts)?;
    Ok(plan)
}

/// Reconciles the control plane against `resources` in dependency order (and reverse-order prune).
pub async fn apply_manifests(
    api: &dyn GitOpsApi,
    resources: &[ManifestResource],
    opts: &PlanOptions,
    dry_run: bool,
) -> Result<ApplyReport> {
    let target_ns = target_namespaces_for(resources, &opts.target_namespaces);
    let mut remote = fetch_remote_state(api, &target_ns).await?;
    validate_manifests(resources, &remote)?;
    let (plan, ordered) = build_plan_from_state(resources, &remote, opts)?;

    if dry_run {
        return Ok(ApplyReport {
            dry_run: true,
            plan,
            created_webhook_tokens: Vec::new(),
        });
    }

    let action_map: BTreeMap<ResourceKey, PlanAction> = plan
        .entries
        .iter()
        .map(|e| {
            (
                ResourceKey {
                    kind: e.kind,
                    namespace: e.namespace.clone(),
                    name: e.name.clone(),
                },
                e.action.clone(),
            )
        })
        .collect();

    let mut created_webhook_tokens = Vec::new();

    for res in &ordered {
        let key = res.resource_key();
        let Some(action) = action_map.get(&key) else {
            continue;
        };
        if matches!(action, PlanAction::Unchanged) {
            continue;
        }
        let ns = key.namespace.as_str();
        let name = key.name.as_str();

        match res {
            ManifestResource::Namespace { spec, .. } => {
                if matches!(action, PlanAction::Create) {
                    let created = api.create_namespace(name, &spec.description).await?;
                    remote
                        .namespaces_by_name
                        .insert(created.name.clone(), created);
                    remote.per_ns.entry(name.to_string()).or_default();
                }
            }
            ManifestResource::Job { spec, .. } => {
                let mut payload = serde_json::to_value(spec.as_ref())?;
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("namespace".into(), serde_json::json!(ns));
                    obj.insert("name".into(), serde_json::json!(name));
                    // Ensure explicit null for clearing cron_expr/run_at on PUT.
                    if matches!(action, PlanAction::Update { .. }) {
                        if spec.cron_expr.is_none() {
                            obj.insert("cron_expr".into(), serde_json::Value::Null);
                        }
                        if spec.run_at.is_none() {
                            obj.insert("run_at".into(), serde_json::Value::Null);
                        }
                    }
                }
                let updated = match action {
                    PlanAction::Create => api.create_job(payload).await?,
                    PlanAction::Update { .. } => {
                        let id = remote
                            .per_ns
                            .get(ns)
                            .and_then(|s| s.jobs_by_name.get(name))
                            .map(|j| j.id)
                            .context("job disappeared during apply")?;
                        api.update_job(id, payload).await?
                    }
                    _ => continue,
                };
                let snap = remote.per_ns.entry(ns.to_string()).or_default();
                snap.jobs_by_id.insert(updated.id, updated.name.clone());
                snap.jobs_by_name.insert(updated.name.clone(), updated);
            }
            ManifestResource::Workflow { spec, .. } => {
                let mut payload = serde_json::to_value(spec.as_ref())?;
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("namespace".into(), serde_json::json!(ns));
                    obj.insert("name".into(), serde_json::json!(name));
                    if matches!(action, PlanAction::Update { .. }) {
                        if spec.cron_expr.is_none() {
                            obj.insert("cron_expr".into(), serde_json::Value::Null);
                        }
                        if spec.run_at.is_none() {
                            obj.insert("run_at".into(), serde_json::Value::Null);
                        }
                        // Preserve server-side UI layout when the manifest omits `dag.ui`.
                        if spec.dag.ui.is_none() {
                            if let Some(existing_ui) = remote
                                .per_ns
                                .get(ns)
                                .and_then(|s| s.workflows_by_name.get(name))
                                .and_then(|d| d.active_version.dag_json.get("ui"))
                                .filter(|v| !v.is_null())
                                .cloned()
                            {
                                if let Some(dag_obj) =
                                    obj.get_mut("dag").and_then(|v| v.as_object_mut())
                                {
                                    dag_obj.insert("ui".into(), existing_ui);
                                }
                            }
                        }
                    }
                }
                let updated = match action {
                    PlanAction::Create => api.create_workflow(payload).await?,
                    PlanAction::Update { .. } => {
                        let id = remote
                            .per_ns
                            .get(ns)
                            .and_then(|s| s.workflows_by_name.get(name))
                            .map(|w| w.workflow.id)
                            .context("workflow disappeared during apply")?;
                        api.update_workflow(id, payload).await?
                    }
                    _ => continue,
                };
                let snap = remote.per_ns.entry(ns.to_string()).or_default();
                snap.workflows_by_id
                    .insert(updated.workflow.id, updated.workflow.name.clone());
                snap.workflows_by_name
                    .insert(updated.workflow.name.clone(), updated);
            }
            ManifestResource::AlertChannel { spec, .. } => {
                let mut config_json = spec.config.clone();
                if matches!(action, PlanAction::Update { .. }) {
                    if let Some(obj) = config_json.as_object_mut() {
                        if matches!(
                            obj.get("secret").and_then(|v| v.as_str()).map(str::trim),
                            Some("") | Some(REDACTED_SECRET_PLACEHOLDER)
                        ) {
                            obj.remove("secret");
                        }
                    }
                }
                let payload = serde_json::json!({
                    "namespace": ns,
                    "name": name,
                    "kind": spec.kind,
                    "enabled": spec.enabled,
                    "events": spec.events,
                    "config_json": config_json,
                    "max_retries": spec.max_retries,
                });
                let updated = match action {
                    PlanAction::Create => api.create_alert_channel(payload).await?,
                    PlanAction::Update { .. } => {
                        let id = remote
                            .per_ns
                            .get(ns)
                            .and_then(|s| s.alerts_by_name.get(name))
                            .map(|c| c.id)
                            .context("alert channel disappeared during apply")?;
                        api.update_alert_channel(id, payload).await?
                    }
                    _ => continue,
                };
                let snap = remote.per_ns.entry(ns.to_string()).or_default();
                snap.alerts_by_name.insert(updated.name.clone(), updated);
            }
            ManifestResource::WebhookTrigger { spec, .. } => {
                let target_id =
                    resolve_target_uuid(&remote, ns, spec.target.kind, &spec.target.name)?;
                match action {
                    PlanAction::Create => {
                        let mut payload = serde_json::json!({
                            "namespace": ns,
                            "name": name,
                            "target_kind": spec.target.kind,
                            "target_id": target_id,
                            "enabled": spec.enabled,
                        });
                        if let Some(ref secret) = spec.signing_secret {
                            let trimmed = secret.trim();
                            if !trimmed.is_empty() && trimmed != REDACTED_SECRET_PLACEHOLDER {
                                payload["signing_secret"] = serde_json::json!(secret);
                            }
                        }
                        let created = api.create_webhook_trigger(payload).await?;
                        created_webhook_tokens.push(CreatedWebhookToken {
                            namespace: ns.to_string(),
                            name: created.trigger.name.clone(),
                            id: created.trigger.id,
                            token: created.token,
                        });
                        let snap = remote.per_ns.entry(ns.to_string()).or_default();
                        snap.webhook_triggers_by_name
                            .insert(created.trigger.name.clone(), created.trigger);
                    }
                    PlanAction::Update { .. } => {
                        let id = remote
                            .per_ns
                            .get(ns)
                            .and_then(|s| s.webhook_triggers_by_name.get(name))
                            .map(|t| t.id)
                            .context("webhook trigger disappeared during apply")?;
                        let mut payload = serde_json::json!({
                            "name": name,
                            "target_kind": spec.target.kind,
                            "target_id": target_id,
                            "enabled": spec.enabled,
                        });
                        if let Some(ref secret) = spec.signing_secret {
                            let trimmed = secret.trim();
                            if !trimmed.is_empty() && trimmed != REDACTED_SECRET_PLACEHOLDER {
                                payload["signing_secret"] = serde_json::json!(secret);
                            }
                        }
                        let updated = api.update_webhook_trigger(id, payload).await?;
                        let snap = remote.per_ns.entry(ns.to_string()).or_default();
                        snap.webhook_triggers_by_name
                            .insert(updated.name.clone(), updated);
                    }
                    _ => {}
                }
            }
            ManifestResource::WorkflowTrigger { spec, .. } => {
                let source_id =
                    resolve_target_uuid(&remote, ns, spec.source.kind, &spec.source.name)?;
                let target_wf_id =
                    resolve_target_uuid(&remote, ns, TargetKind::Workflow, &spec.target_workflow)?;
                let payload = serde_json::json!({
                    "namespace": ns,
                    "name": name,
                    "source_kind": spec.source.kind,
                    "source_id": source_id,
                    "on_status": spec.on_status,
                    "target_workflow_id": target_wf_id,
                    "enabled": spec.enabled,
                });
                let updated = match action {
                    PlanAction::Create => api.create_workflow_trigger(payload).await?,
                    PlanAction::Update { .. } => {
                        let id = remote
                            .per_ns
                            .get(ns)
                            .and_then(|s| s.workflow_triggers_by_name.get(name))
                            .map(|t| t.id)
                            .context("workflow trigger disappeared during apply")?;
                        api.update_workflow_trigger(id, payload).await?
                    }
                    _ => continue,
                };
                let snap = remote.per_ns.entry(ns.to_string()).or_default();
                snap.workflow_triggers_by_name
                    .insert(updated.name.clone(), updated);
            }
        }
    }

    // Prune deletions execute in the exact reverse-dependency order recorded by `build_plan_from_state`.
    for entry in &plan.entries {
        if !matches!(entry.action, PlanAction::Delete) {
            continue;
        }
        let Some(snap) = remote.per_ns.get(&entry.namespace) else {
            continue;
        };
        match entry.kind {
            ResourceKind::WorkflowTrigger => {
                if let Some(t) = snap.workflow_triggers_by_name.get(&entry.name) {
                    api.delete_workflow_trigger(t.id).await?;
                }
            }
            ResourceKind::WebhookTrigger => {
                if let Some(t) = snap.webhook_triggers_by_name.get(&entry.name) {
                    api.delete_webhook_trigger(t.id).await?;
                }
            }
            ResourceKind::AlertChannel => {
                if let Some(c) = snap.alerts_by_name.get(&entry.name) {
                    api.delete_alert_channel(c.id).await?;
                }
            }
            ResourceKind::Workflow => {
                if let Some(w) = snap.workflows_by_name.get(&entry.name) {
                    api.delete_workflow(w.workflow.id).await?;
                }
            }
            ResourceKind::Job => {
                if let Some(j) = snap.jobs_by_name.get(&entry.name) {
                    api.delete_job(j.id).await?;
                }
            }
            ResourceKind::Namespace => {}
        }
    }

    Ok(ApplyReport {
        dry_run: false,
        plan,
        created_webhook_tokens,
    })
}

fn resolve_target_uuid(
    remote: &RemoteState,
    ns: &str,
    kind: TargetKind,
    name: &str,
) -> Result<Uuid> {
    let snap = remote
        .per_ns
        .get(ns)
        .with_context(|| format!("namespace `{ns}` not found"))?;
    match kind {
        TargetKind::Job => snap
            .jobs_by_name
            .get(name)
            .map(|j| j.id)
            .with_context(|| format!("job `{name}` not found in namespace `{ns}`")),
        TargetKind::Workflow => snap
            .workflows_by_name
            .get(name)
            .map(|w| w.workflow.id)
            .with_context(|| format!("workflow `{name}` not found in namespace `{ns}`")),
    }
}

/// Exports live resources in a namespace into portable declarative manifests.
pub async fn export_manifests(api: &dyn GitOpsApi, opts: &ExportOptions) -> Result<ExportResult> {
    let ns = opts.namespace.trim();
    let target_ns = vec![ns.to_string()];
    let remote = fetch_remote_state(api, &target_ns).await?;

    let mut resources = Vec::new();
    let mut warnings = Vec::new();

    if opts.kinds.contains(&ResourceKind::Namespace) {
        if let Some(ns_rec) = remote.namespaces_by_name.get(ns) {
            resources.push(ManifestResource::Namespace {
                metadata: ResourceMetadata {
                    name: ns_rec.name.clone(),
                    namespace: None,
                },
                spec: NamespaceSpec {
                    description: ns_rec.description.clone(),
                },
            });
        }
    }

    if let Some(snap) = remote.per_ns.get(ns) {
        if opts.kinds.contains(&ResourceKind::Job) {
            for job in snap.jobs_by_name.values() {
                resources.push(job_to_manifest(ns, job));
            }
        }
        if opts.kinds.contains(&ResourceKind::Workflow) {
            for detail in snap.workflows_by_name.values() {
                resources.push(workflow_to_manifest(ns, detail)?);
            }
        }
        if opts.kinds.contains(&ResourceKind::AlertChannel) {
            for ch in snap.alerts_by_name.values() {
                resources.push(alert_to_manifest(ns, ch, true));
            }
        }
        if opts.kinds.contains(&ResourceKind::WebhookTrigger) {
            for wh in snap.webhook_triggers_by_name.values() {
                match webhook_trigger_to_manifest(ns, wh, &remote) {
                    Some(m) => resources.push(m),
                    None => warnings.push(format!(
                        "skipped WebhookTrigger `{}`: target {} `{}` not found in namespace `{ns}`",
                        wh.name, wh.target_kind, wh.target_id
                    )),
                }
            }
        }
        if opts.kinds.contains(&ResourceKind::WorkflowTrigger) {
            for wt in snap.workflow_triggers_by_name.values() {
                match workflow_trigger_to_manifest(ns, wt, &remote) {
                    Some(m) => resources.push(m),
                    None => warnings.push(format!(
                        "skipped WorkflowTrigger `{}`: referenced source/target UUID not found in namespace `{ns}`",
                        wt.name
                    )),
                }
            }
        }
    }

    Ok(ExportResult {
        resources,
        warnings,
    })
}

/// Writes exported manifests either as a single file/stdout or split by resource directory.
pub fn write_exported_manifests(
    result: &ExportResult,
    format: ManifestFormat,
    output: Option<&Path>,
    split: bool,
) -> Result<()> {
    if split {
        let dir = output.context("--split requires -o/--output <DIR>")?;
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create export directory {}", dir.display()))?;
        let ext = format.file_extension();
        for res in &result.resources {
            let sub = dir.join(res.kind().export_dir());
            std::fs::create_dir_all(&sub)?;
            let safe_name = sanitize_filename(res.name());
            let file_name = match res.kind() {
                ResourceKind::WebhookTrigger => format!("webhook-{safe_name}.{ext}"),
                ResourceKind::WorkflowTrigger => format!("workflow-{safe_name}.{ext}"),
                _ => format!("{safe_name}.{ext}"),
            };
            let content = serialize_manifests(std::slice::from_ref(res), format)?;
            std::fs::write(sub.join(file_name), content)?;
        }
        return Ok(());
    }

    let rendered = serialize_manifests(&result.resources, format)?;
    match output {
        Some(path) => {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(path, rendered)
                .with_context(|| format!("failed to write export file {}", path.display()))?;
        }
        None => {
            print!("{rendered}");
        }
    }
    Ok(())
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect()
}
