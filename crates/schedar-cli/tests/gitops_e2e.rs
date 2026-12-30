//! End-to-end GitOps round-trip tests against an in-process Axum router + SQLite store.

use std::sync::Arc;

use anyhow::{bail, Result};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use schedar_api::{build_router, AppState, AuthConfig, NoopBridge};
use schedar_cli::client::{CreateWebhookTriggerDto, ListEnvelope, WorkflowDetailDto};
use schedar_cli::gitops::{
    apply_manifests, export_manifests, parse_kinds_filter, plan_manifests, ExportOptions,
    GitOpsApi, PlanOptions,
};
use schedar_core::{
    generate_api_key, parse_manifests, serialize_manifests, AlertChannel, Job, ManifestFormat,
    Namespace, Role, WebhookTrigger, Workflow, WorkflowTrigger,
};
use schedar_storage::{
    AlertStore, CreateApiKey, CreateNamespace, NamespaceStore, SecretStore, SqliteStore,
};
use serde::de::DeserializeOwned;
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Clone)]
struct InProcessApi {
    router: Router,
    token: Option<String>,
}

impl InProcessApi {
    fn new(router: Router, token: Option<String>) -> Self {
        Self { router, token }
    }

    async fn send(
        &self,
        method: &str,
        uri: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<(StatusCode, String)> {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(ref tok) = self.token {
            builder = builder.header("authorization", format!("Bearer {tok}"));
        }
        let req_body = if let Some(val) = body {
            builder = builder.header("content-type", "application/json");
            Body::from(serde_json::to_vec(val)?)
        } else {
            Body::empty()
        };
        let req = builder.body(req_body)?;
        let resp = self.router.clone().oneshot(req).await?;
        let status = resp.status();
        let bytes = resp.into_body().collect().await?.to_bytes();
        Ok((status, String::from_utf8_lossy(&bytes).into_owned()))
    }

    async fn json<T: DeserializeOwned>(
        &self,
        method: &str,
        uri: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<T> {
        let (status, text) = self.send(method, uri, body).await?;
        if !status.is_success() {
            bail!("API error ({status}): {text}");
        }
        Ok(serde_json::from_str(&text)?)
    }

    async fn empty(&self, method: &str, uri: &str) -> Result<()> {
        let (status, text) = self.send(method, uri, None).await?;
        if !status.is_success() {
            bail!("API error ({status}): {text}");
        }
        Ok(())
    }
}

#[async_trait]
impl GitOpsApi for InProcessApi {
    async fn list_namespaces(&self) -> Result<Vec<Namespace>> {
        let env: ListEnvelope<Namespace> = self.json("GET", "/api/v1/namespaces", None).await?;
        Ok(env.items)
    }

    async fn create_namespace(&self, name: &str, description: &str) -> Result<Namespace> {
        let body = serde_json::json!({ "name": name, "description": description });
        self.json("POST", "/api/v1/namespaces", Some(&body)).await
    }

    async fn list_jobs(&self, namespace: &str) -> Result<Vec<Job>> {
        let env: ListEnvelope<Job> = self
            .json("GET", &format!("/api/v1/jobs?namespace={namespace}"), None)
            .await?;
        Ok(env.items)
    }

    async fn create_job(&self, payload: serde_json::Value) -> Result<Job> {
        self.json("POST", "/api/v1/jobs", Some(&payload)).await
    }

    async fn update_job(&self, id: Uuid, payload: serde_json::Value) -> Result<Job> {
        self.json("PUT", &format!("/api/v1/jobs/{id}"), Some(&payload))
            .await
    }

    async fn delete_job(&self, id: Uuid) -> Result<()> {
        self.empty("DELETE", &format!("/api/v1/jobs/{id}")).await
    }

    async fn list_workflows(&self, namespace: &str) -> Result<Vec<Workflow>> {
        let env: ListEnvelope<Workflow> = self
            .json(
                "GET",
                &format!("/api/v1/workflows?namespace={namespace}"),
                None,
            )
            .await?;
        Ok(env.items)
    }

    async fn get_workflow(&self, id: Uuid) -> Result<WorkflowDetailDto> {
        self.json("GET", &format!("/api/v1/workflows/{id}"), None)
            .await
    }

    async fn create_workflow(&self, payload: serde_json::Value) -> Result<WorkflowDetailDto> {
        self.json("POST", "/api/v1/workflows", Some(&payload)).await
    }

    async fn update_workflow(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowDetailDto> {
        self.json("PUT", &format!("/api/v1/workflows/{id}"), Some(&payload))
            .await
    }

    async fn delete_workflow(&self, id: Uuid) -> Result<()> {
        self.empty("DELETE", &format!("/api/v1/workflows/{id}"))
            .await
    }

    async fn list_alert_channels(&self, namespace: &str) -> Result<Vec<AlertChannel>> {
        let env: ListEnvelope<AlertChannel> = self
            .json(
                "GET",
                &format!("/api/v1/alerts/channels?namespace={namespace}"),
                None,
            )
            .await?;
        Ok(env.items)
    }

    async fn create_alert_channel(&self, payload: serde_json::Value) -> Result<AlertChannel> {
        self.json("POST", "/api/v1/alerts/channels", Some(&payload))
            .await
    }

    async fn update_alert_channel(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<AlertChannel> {
        self.json(
            "PUT",
            &format!("/api/v1/alerts/channels/{id}"),
            Some(&payload),
        )
        .await
    }

    async fn delete_alert_channel(&self, id: Uuid) -> Result<()> {
        self.empty("DELETE", &format!("/api/v1/alerts/channels/{id}"))
            .await
    }

    async fn list_webhook_triggers(&self, namespace: &str) -> Result<Vec<WebhookTrigger>> {
        let env: ListEnvelope<WebhookTrigger> = self
            .json(
                "GET",
                &format!("/api/v1/triggers/webhooks?namespace={namespace}"),
                None,
            )
            .await?;
        Ok(env.items)
    }

    async fn create_webhook_trigger(
        &self,
        payload: serde_json::Value,
    ) -> Result<CreateWebhookTriggerDto> {
        self.json("POST", "/api/v1/triggers/webhooks", Some(&payload))
            .await
    }

    async fn update_webhook_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WebhookTrigger> {
        self.json(
            "PUT",
            &format!("/api/v1/triggers/webhooks/{id}"),
            Some(&payload),
        )
        .await
    }

    async fn delete_webhook_trigger(&self, id: Uuid) -> Result<()> {
        self.empty("DELETE", &format!("/api/v1/triggers/webhooks/{id}"))
            .await
    }

    async fn list_workflow_triggers(&self, namespace: &str) -> Result<Vec<WorkflowTrigger>> {
        let env: ListEnvelope<WorkflowTrigger> = self
            .json(
                "GET",
                &format!("/api/v1/triggers/workflows?namespace={namespace}"),
                None,
            )
            .await?;
        Ok(env.items)
    }

    async fn create_workflow_trigger(&self, payload: serde_json::Value) -> Result<WorkflowTrigger> {
        self.json("POST", "/api/v1/triggers/workflows", Some(&payload))
            .await
    }

    async fn update_workflow_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowTrigger> {
        self.json(
            "PUT",
            &format!("/api/v1/triggers/workflows/{id}"),
            Some(&payload),
        )
        .await
    }

    async fn delete_workflow_trigger(&self, id: Uuid) -> Result<()> {
        self.empty("DELETE", &format!("/api/v1/triggers/workflows/{id}"))
            .await
    }
}

async fn setup_open_app() -> (SqliteStore, Router) {
    let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    let state = AppState::new(Arc::new(store.clone()), Arc::new(NoopBridge::new()));
    let router = build_router(state);
    (store, router)
}

const INITIAL_YAML: &str = r#"
apiVersion: schedar.dev/v1
kind: Namespace
metadata:
  name: analytics
spec:
  description: Analytics team namespace
---
apiVersion: schedar.dev/v1
kind: Job
metadata:
  name: daily-etl
  namespace: analytics
spec:
  description: Extract raw orders
  enabled: true
  schedule_kind: cron
  cron_expr: "0 2 * * *"
  timezone: UTC
  executor_type: shell
  executor_config:
    cmd: "echo extract"
---
apiVersion: schedar.dev/v1
kind: Workflow
metadata:
  name: order-pipeline
  namespace: analytics
spec:
  description: Order aggregation pipeline
  enabled: true
  schedule_kind: none
  dag:
    schema_version: 1
    nodes:
      - key: extract
        executor_type: shell
        executor_config:
          cmd: "echo extract"
      - key: transform
        executor_type: shell
        executor_config:
          cmd: "echo transform"
    edges:
      - from: extract
        to: transform
        condition: on_success
---
apiVersion: schedar.dev/v1
kind: AlertChannel
metadata:
  name: oncall-hook
  namespace: analytics
spec:
  kind: webhook
  enabled: true
  events:
    - execution_failed
    - retry_exhausted
  config:
    url: "https://alerts.example.com/hook"
    secret: "initial-alert-secret"
  max_retries: 3
---
apiVersion: schedar.dev/v1
kind: WebhookTrigger
metadata:
  name: github-deploy
  namespace: analytics
spec:
  target:
    kind: workflow
    name: order-pipeline
  enabled: true
---
apiVersion: schedar.dev/v1
kind: WorkflowTrigger
metadata:
  name: after-daily-etl
  namespace: analytics
spec:
  source:
    kind: job
    name: daily-etl
  on_status: succeeded
  target_workflow: order-pipeline
  enabled: true
"#;

#[tokio::test]
async fn gitops_apply_diff_export_update_and_prune_roundtrip() {
    let (store, router) = setup_open_app().await;
    let api = InProcessApi::new(router.clone(), None);
    let resources = parse_manifests(INITIAL_YAML, ManifestFormat::Yaml).unwrap();

    // 1. Initial apply creates all 6 resources in dependency order and returns one-time webhook token.
    let report = apply_manifests(&api, &resources, &PlanOptions::default(), false)
        .await
        .unwrap();
    assert!(!report.dry_run);
    assert_eq!(report.plan.summary.create, 6);
    assert_eq!(report.created_webhook_tokens.len(), 1);
    let webhook_token = report.created_webhook_tokens[0].token.clone();

    // 2. Immediate diff reports only the write-only `config.secret` rotation note (redacted),
    //    because the server never returns plaintext alert secrets to compare against.
    let plan = plan_manifests(&api, &resources, &PlanOptions::default())
        .await
        .unwrap();
    assert_eq!(plan.summary.create, 0);
    assert_eq!(plan.summary.delete, 0);
    assert_eq!(plan.summary.unchanged, 5);
    assert_eq!(plan.summary.update, 1);
    let plan_json = serde_json::to_string(&plan).unwrap();
    assert!(plan_json.contains("config.secret"));
    assert!(
        !plan_json.contains("initial-alert-secret"),
        "diff output must never leak plaintext secrets"
    );

    // 3. Export in YAML and TOML -> re-parse -> diff shows 0 drift for both formats.
    let export_opts = ExportOptions {
        namespace: "analytics".into(),
        kinds: parse_kinds_filter("jobs,workflows,alerts,triggers").unwrap(),
        format: ManifestFormat::Yaml,
    };
    let exported = export_manifests(&api, &export_opts).await.unwrap();
    assert!(exported.warnings.is_empty());
    assert_eq!(exported.resources.len(), 5);

    let yaml_out = serialize_manifests(&exported.resources, ManifestFormat::Yaml).unwrap();
    assert!(
        !yaml_out.contains("initial-alert-secret"),
        "exported YAML must never leak alert secret"
    );
    let parsed_yaml = parse_manifests(&yaml_out, ManifestFormat::Yaml).unwrap();
    let yaml_diff = plan_manifests(&api, &parsed_yaml, &PlanOptions::default())
        .await
        .unwrap();
    assert!(
        !yaml_diff.has_changes(),
        "expected 0 drift from exported YAML: {yaml_diff:?}"
    );

    let toml_out = serialize_manifests(&exported.resources, ManifestFormat::Toml).unwrap();
    let parsed_toml = parse_manifests(&toml_out, ManifestFormat::Toml).unwrap();
    let toml_diff = plan_manifests(&api, &parsed_toml, &PlanOptions::default())
        .await
        .unwrap();
    assert!(
        !toml_diff.has_changes(),
        "expected 0 drift from exported TOML: {toml_diff:?}"
    );

    // 4. Modify Job cron, Workflow DAG, AlertChannel events (omitting secret!), WebhookTrigger, WorkflowTrigger.
    let mut updated = parsed_yaml;
    for res in &mut updated {
        match res {
            schedar_core::ManifestResource::Job { spec, .. } => {
                spec.cron_expr = Some("0 4 * * *".into());
            }
            schedar_core::ManifestResource::Workflow { spec, .. } => {
                spec.dag.nodes[1].executor_config =
                    serde_json::json!({ "cmd": "echo transform-v2" });
            }
            schedar_core::ManifestResource::AlertChannel { spec, .. } => {
                spec.events
                    .push(schedar_core::AlertEventKind::ExecutionTimedOut);
                // secret intentionally omitted to verify server-side preservation
            }
            schedar_core::ManifestResource::WebhookTrigger { spec, .. } => {
                spec.target.kind = schedar_core::TargetKind::Job;
                spec.target.name = "daily-etl".into();
            }
            schedar_core::ManifestResource::WorkflowTrigger { spec, .. } => {
                spec.on_status = schedar_core::WorkflowTriggerStatus::Any;
            }
            _ => {}
        }
    }

    let drift = plan_manifests(&api, &updated, &PlanOptions::default())
        .await
        .unwrap();
    assert_eq!(
        drift.summary.update, 5,
        "expected all 5 resources updated: {drift:?}"
    );

    apply_manifests(&api, &updated, &PlanOptions::default(), false)
        .await
        .unwrap();

    // Verify Workflow active_version bumped to 2.
    let wfs = api.list_workflows("analytics").await.unwrap();
    assert_eq!(wfs[0].active_version, 2);

    // Verify AlertChannel secret was preserved in DB.
    let ns = store
        .get_namespace_by_name("analytics")
        .await
        .unwrap()
        .unwrap();
    let channels = store.list_alert_channels(Some(ns.id)).await.unwrap();
    assert_eq!(
        channels[0]
            .config_json
            .get("secret")
            .and_then(|v| v.as_str()),
        Some("initial-alert-secret")
    );

    // Verify original webhook token STILL invokes the updated target (now `daily-etl`).
    let (status, _) = api
        .send(
            "POST",
            &format!("/api/v1/triggers/webhook/{webhook_token}"),
            Some(&serde_json::json!({"ref": "refs/heads/main"})),
        )
        .await
        .unwrap();
    assert_eq!(status, StatusCode::ACCEPTED);

    // Verify 0 drift after update.
    let clean = plan_manifests(&api, &updated, &PlanOptions::default())
        .await
        .unwrap();
    assert!(
        !clean.has_changes(),
        "expected 0 drift after update: {clean:?}"
    );

    // 5. Remove triggers & alert channel and apply with --prune; namespace stays intact.
    let pruned_desired: Vec<_> = updated
        .into_iter()
        .filter(|r| {
            matches!(
                r,
                schedar_core::ManifestResource::Job { .. }
                    | schedar_core::ManifestResource::Workflow { .. }
            )
        })
        .collect();
    let prune_report = apply_manifests(
        &api,
        &pruned_desired,
        &PlanOptions {
            prune: true,
            target_namespaces: vec!["analytics".into()],
        },
        false,
    )
    .await
    .unwrap();
    assert_eq!(prune_report.plan.summary.delete, 3);
    assert!(api
        .list_webhook_triggers("analytics")
        .await
        .unwrap()
        .is_empty());
    assert!(api
        .list_workflow_triggers("analytics")
        .await
        .unwrap()
        .is_empty());
    assert!(api
        .list_alert_channels("analytics")
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .get_namespace_by_name("analytics")
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn gitops_preflight_rejects_dangling_reference_before_writes() {
    let (_store, router) = setup_open_app().await;
    let api = InProcessApi::new(router, None);

    let bad_yaml = r#"
apiVersion: schedar.dev/v1
kind: Job
metadata:
  name: valid-job
  namespace: default
spec:
  schedule_kind: none
  executor_type: shell
  executor_config:
    cmd: "echo hi"
---
apiVersion: schedar.dev/v1
kind: WebhookTrigger
metadata:
  name: broken-hook
  namespace: default
spec:
  target:
    kind: workflow
    name: does-not-exist
"#;
    let resources = parse_manifests(bad_yaml, ManifestFormat::Yaml).unwrap();
    let err = apply_manifests(&api, &resources, &PlanOptions::default(), false)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("does-not-exist"));
    // Preflight must block before creating `valid-job`.
    assert!(api.list_jobs("default").await.unwrap().is_empty());
}

#[tokio::test]
async fn gitops_respects_namespace_scoped_rbac() {
    let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    store
        .create_namespace(CreateNamespace {
            name: "team-a".into(),
            description: "".into(),
        })
        .await
        .unwrap();
    store
        .create_namespace(CreateNamespace {
            name: "team-b".into(),
            description: "".into(),
        })
        .await
        .unwrap();

    let (viewer_tok, viewer_prefix, viewer_hash) = generate_api_key().unwrap();
    store
        .create_api_key(CreateApiKey {
            name: "team-a-viewer".into(),
            key_prefix: viewer_prefix,
            key_hash: viewer_hash,
            role: Role::Viewer,
            namespaces: vec!["team-a".into()],
            created_by: "bootstrap".into(),
            expires_at: None,
        })
        .await
        .unwrap();

    let (admin_tok, admin_prefix, admin_hash) = generate_api_key().unwrap();
    store
        .create_api_key(CreateApiKey {
            name: "team-a-admin".into(),
            key_prefix: admin_prefix,
            key_hash: admin_hash,
            role: Role::Admin,
            namespaces: vec!["team-a".into()],
            created_by: "bootstrap".into(),
            expires_at: None,
        })
        .await
        .unwrap();

    let mut state = AppState::new(Arc::new(store), Arc::new(NoopBridge::new()));
    state.auth = AuthConfig::new(true, Some("bootstrap-super".into()));
    let router = build_router(state);

    let team_a_yaml = r#"
apiVersion: schedar.dev/v1
kind: Job
metadata:
  name: team-a-job
  namespace: team-a
spec:
  schedule_kind: none
  executor_type: shell
  executor_config:
    cmd: "echo team-a"
"#;
    let team_a_res = parse_manifests(team_a_yaml, ManifestFormat::Yaml).unwrap();

    // Viewer can diff, export, and dry-run, but cannot apply.
    let viewer_api = InProcessApi::new(router.clone(), Some(viewer_tok));
    let plan = plan_manifests(&viewer_api, &team_a_res, &PlanOptions::default())
        .await
        .unwrap();
    assert_eq!(plan.summary.create, 1);
    let dry = apply_manifests(&viewer_api, &team_a_res, &PlanOptions::default(), true)
        .await
        .unwrap();
    assert!(dry.dry_run);
    let err = apply_manifests(&viewer_api, &team_a_res, &PlanOptions::default(), false)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("403"),
        "expected 403 for viewer: {err}"
    );

    // Team-A admin can apply in team-a, but is forbidden in team-b.
    let admin_api = InProcessApi::new(router, Some(admin_tok));
    let applied = apply_manifests(&admin_api, &team_a_res, &PlanOptions::default(), false)
        .await
        .unwrap();
    assert_eq!(applied.plan.summary.create, 1);

    let mut team_b_res = team_a_res;
    team_b_res[0].set_namespace(Some("team-b".into()));
    let err_b = apply_manifests(&admin_api, &team_b_res, &PlanOptions::default(), false)
        .await
        .unwrap_err();
    assert!(
        err_b.to_string().contains("403"),
        "expected 403 for cross-namespace write: {err_b}"
    );
}
