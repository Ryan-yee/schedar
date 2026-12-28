//! Kubernetes `batch/v1` Job executor using the Kubernetes REST API.

use std::collections::HashMap;
use std::time::Duration;

use reqwest::Client;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::executors::{ExecutionResult, ExecutorContext};

const IN_CLUSTER_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const IN_CLUSTER_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";

/// Parsed JSON configuration for the `k8s_job` executor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct K8sJobConfig {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub image: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub service_account: Option<String>,
    #[serde(default)]
    pub image_pull_policy: Option<String>,
    #[serde(default)]
    pub backoff_limit: Option<i32>,
    #[serde(default = "default_ttl")]
    pub ttl_seconds_after_finished: Option<i32>,
    #[serde(default)]
    pub cleanup_on_finish: bool,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default)]
    pub api_server: Option<String>,
    #[serde(default)]
    pub bearer_token: Option<String>,
    #[serde(default)]
    pub ca_cert_path: Option<String>,
    #[serde(default)]
    pub insecure_skip_tls_verify: bool,
}

fn default_namespace() -> String {
    "default".to_string()
}

fn default_ttl() -> Option<i32> {
    Some(300)
}

fn default_poll_interval_ms() -> u64 {
    2_000
}

fn job_name_for_attempt(attempt_id: &str) -> String {
    let sanitized: String = attempt_id
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(40)
        .collect();
    format!("schedar-{sanitized}")
}

fn build_job_manifest(config: &K8sJobConfig, job_name: &str, ctx: &ExecutorContext) -> Value {
    let mut env_list = vec![
        serde_json::json!({ "name": "SCHEDAR_TASK_INSTANCE_ID", "value": ctx.task_instance_id }),
        serde_json::json!({ "name": "SCHEDAR_EXECUTION_ID", "value": ctx.execution_id }),
        serde_json::json!({ "name": "SCHEDAR_ATTEMPT_ID", "value": ctx.attempt_id }),
        serde_json::json!({ "name": "SCHEDAR_ATTEMPT_NO", "value": ctx.attempt_no.to_string() }),
        serde_json::json!({ "name": "SCHEDAR_IDEMPOTENCY_KEY", "value": ctx.idempotency_key }),
        serde_json::json!({ "name": "SCHEDAR_PARAMS_JSON", "value": ctx.params_json }),
        serde_json::json!({ "name": "SCHEDAR_TASK_ROLE", "value": ctx.task_role }),
        serde_json::json!({ "name": "SCHEDAR_SHARD_INDEX", "value": ctx.shard_index.to_string() }),
        serde_json::json!({ "name": "SCHEDAR_SHARD_TOTAL", "value": ctx.shard_total.to_string() }),
    ];
    if !ctx.traceparent.is_empty() {
        env_list
            .push(serde_json::json!({ "name": "SCHEDAR_TRACEPARENT", "value": ctx.traceparent }));
        env_list.push(serde_json::json!({ "name": "TRACEPARENT", "value": ctx.traceparent }));
    }
    for (k, v) in &config.env {
        env_list.push(serde_json::json!({ "name": k, "value": v }));
    }
    for (k, v) in &ctx.resolved_secrets {
        env_list.push(serde_json::json!({ "name": k, "value": v }));
    }

    let mut container = serde_json::json!({
        "name": "task",
        "image": config.image,
        "env": env_list,
    });
    if !config.command.is_empty() {
        container["command"] = serde_json::json!(config.command);
    }
    if !config.args.is_empty() {
        container["args"] = serde_json::json!(config.args);
    }
    if let Some(ref policy) = config.image_pull_policy {
        if !policy.trim().is_empty() {
            container["imagePullPolicy"] = Value::String(policy.trim().to_string());
        }
    }

    let mut pod_spec = serde_json::json!({
        "restartPolicy": "Never",
        "containers": [container],
    });
    if let Some(ref sa) = config.service_account {
        if !sa.trim().is_empty() {
            pod_spec["serviceAccountName"] = Value::String(sa.trim().to_string());
        }
    }

    let mut job_spec = serde_json::json!({
        "backoffLimit": config.backoff_limit.unwrap_or(0),
        "template": {
            "metadata": {
                "labels": {
                    "app.kubernetes.io/managed-by": "schedar",
                    "schedar.io/attempt-id": ctx.attempt_id,
                }
            },
            "spec": pod_spec,
        }
    });
    if let Some(ttl) = config.ttl_seconds_after_finished {
        job_spec["ttlSecondsAfterFinished"] = Value::from(ttl);
    }

    serde_json::json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "namespace": config.namespace,
            "labels": {
                "app.kubernetes.io/managed-by": "schedar",
                "schedar.io/execution-id": ctx.execution_id,
            }
        },
        "spec": job_spec,
    })
}

fn resolve_api_endpoint(config: &K8sJobConfig) -> Result<String, String> {
    if let Some(ref api) = config.api_server {
        let trimmed = api.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    let host = std::env::var("KUBERNETES_SERVICE_HOST").ok();
    let port = std::env::var("KUBERNETES_SERVICE_PORT").ok();
    match (host, port) {
        (Some(h), Some(p)) if !h.is_empty() && !p.is_empty() => Ok(format!("https://{h}:{p}")),
        _ => Err("k8s_job requires 'api_server' or in-cluster KUBERNETES_SERVICE_HOST/PORT".into()),
    }
}

fn resolve_bearer_token(config: &K8sJobConfig) -> Option<String> {
    if let Some(ref tok) = config.bearer_token {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    std::fs::read_to_string(IN_CLUSTER_TOKEN_PATH)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn build_k8s_client(config: &K8sJobConfig) -> Result<Client, String> {
    let mut builder = Client::builder().timeout(Duration::from_secs(30));
    if config.insecure_skip_tls_verify {
        builder = builder.danger_accept_invalid_certs(true);
    } else {
        let ca_path = config
            .ca_cert_path
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::path::Path::new(IN_CLUSTER_CA_PATH)
                    .exists()
                    .then_some(IN_CLUSTER_CA_PATH)
            });
        if let Some(path) = ca_path {
            let certs = CertificateDer::pem_file_iter(path)
                .map_err(|err| format!("failed to read k8s CA `{path}`: {err}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| format!("failed to parse k8s CA `{path}`: {err}"))?;
            for cert in certs {
                let req_cert = reqwest::Certificate::from_der(cert.as_ref())
                    .map_err(|err| format!("invalid k8s CA cert `{path}`: {err}"))?;
                builder = builder.add_root_certificate(req_cert);
            }
        }
    }
    builder
        .build()
        .map_err(|err| format!("failed to build k8s HTTP client: {err}"))
}

async fn delete_job(client: &Client, api_server: &str, ns: &str, name: &str, token: Option<&str>) {
    let url = format!(
        "{api_server}/apis/batch/v1/namespaces/{ns}/jobs/{name}?propagationPolicy=Background"
    );
    let mut req = client.delete(&url);
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    let _ = req.send().await;
}

async fn fetch_pod_logs(
    client: &Client,
    api_server: &str,
    ns: &str,
    job_name: &str,
    token: Option<&str>,
    ctx: &ExecutorContext,
) {
    let list_url =
        format!("{api_server}/api/v1/namespaces/{ns}/pods?labelSelector=job-name%3D{job_name}");
    let mut req = client.get(&list_url);
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    let Ok(resp) = req.send().await else {
        return;
    };
    if !resp.status().is_success() {
        return;
    }
    let Ok(body) = resp.json::<Value>().await else {
        return;
    };
    let Some(items) = body.get("items").and_then(Value::as_array) else {
        return;
    };
    for pod in items {
        let Some(pod_name) = pod.pointer("/metadata/name").and_then(Value::as_str) else {
            continue;
        };
        let log_url = format!("{api_server}/api/v1/namespaces/{ns}/pods/{pod_name}/log");
        let mut lreq = client.get(&log_url);
        if let Some(tok) = token {
            lreq = lreq.bearer_auth(tok);
        }
        if let Ok(lresp) = lreq.send().await {
            if lresp.status().is_success() {
                if let Ok(text) = lresp.text().await {
                    if !text.is_empty() {
                        ctx.log_handle
                            .write(schedar_proto::v1::LogStream::Stdout, text.as_bytes());
                        if !text.ends_with('\n') {
                            ctx.log_handle
                                .write(schedar_proto::v1::LogStream::Stdout, b"\n");
                        }
                    }
                }
            }
        }
    }
}

/// Executes a task as a Kubernetes `batch/v1` Job via REST API.
pub(crate) async fn execute(ctx: &ExecutorContext) -> ExecutionResult {
    let config: K8sJobConfig = match serde_json::from_str(&ctx.executor_config_json) {
        Ok(cfg) => cfg,
        Err(err) => {
            return ExecutionResult::failed(
                None,
                "INVALID_CONFIG",
                format!("invalid k8s_job executor_config_json: {err}"),
                String::new(),
            );
        }
    };

    if config.image.trim().is_empty() {
        return ExecutionResult::failed(
            None,
            "INVALID_CONFIG",
            "k8s_job config requires a non-empty 'image'",
            String::new(),
        );
    }

    let api_server = match resolve_api_endpoint(&config) {
        Ok(s) => s,
        Err(msg) => return ExecutionResult::failed(None, "INVALID_CONFIG", msg, String::new()),
    };
    let client = match build_k8s_client(&config) {
        Ok(c) => c,
        Err(msg) => return ExecutionResult::failed(None, "K8S_CLIENT_ERROR", msg, String::new()),
    };
    let token = resolve_bearer_token(&config);
    let ns = config.namespace.trim();
    let job_name = job_name_for_attempt(&ctx.attempt_id);
    let manifest = build_job_manifest(&config, &job_name, ctx);

    let create_url = format!("{api_server}/apis/batch/v1/namespaces/{ns}/jobs");
    let mut create_req = client.post(&create_url).json(&manifest);
    if let Some(ref tok) = token {
        create_req = create_req.bearer_auth(tok);
    }

    ctx.log_handle.write_system(&format!(
        "[schedar] creating k8s Job {ns}/{job_name} (image={})\n",
        config.image
    ));

    let create_resp = match create_req.send().await {
        Ok(r) => r,
        Err(err) => {
            let msg = ctx.log_handle.redact_str(&err.to_string());
            return ExecutionResult::failed(None, "K8S_CREATE_ERROR", msg, String::new());
        }
    };
    if !create_resp.status().is_success() {
        let code = i32::from(create_resp.status().as_u16());
        let body = create_resp.text().await.unwrap_or_default();
        let msg = ctx
            .log_handle
            .redact_str(&format!("failed to create k8s Job (HTTP {code}): {body}"));
        return ExecutionResult::failed(Some(code), "K8S_CREATE_FAILED", msg, String::new());
    }

    let poll_interval = Duration::from_millis(config.poll_interval_ms.max(100));
    let timeout_fut = async {
        if ctx.timeout_ms > 0 {
            tokio::time::sleep(Duration::from_millis(ctx.timeout_ms as u64)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(timeout_fut);

    let status_url = format!("{api_server}/apis/batch/v1/namespaces/{ns}/jobs/{job_name}");

    let final_result = loop {
        tokio::select! {
            _ = ctx.cancel_token.cancelled() => {
                ctx.log_handle.write_system(&format!("[schedar] canceling k8s Job {ns}/{job_name}\n"));
                delete_job(&client, &api_server, ns, &job_name, token.as_deref()).await;
                break ExecutionResult::canceled("k8s job canceled");
            }
            _ = &mut timeout_fut => {
                ctx.log_handle.write_system(&format!("[schedar] k8s Job {ns}/{job_name} timed out\n"));
                delete_job(&client, &api_server, ns, &job_name, token.as_deref()).await;
                break ExecutionResult::timed_out(format!("k8s job timed out after {}ms", ctx.timeout_ms));
            }
            _ = tokio::time::sleep(poll_interval) => {
                let mut greq = client.get(&status_url);
                if let Some(ref tok) = token {
                    greq = greq.bearer_auth(tok);
                }
                let Ok(resp) = greq.send().await else {
                    continue;
                };
                if !resp.status().is_success() {
                    continue;
                }
                let Ok(job_val) = resp.json::<Value>().await else {
                    continue;
                };
                let succeeded = job_val
                    .pointer("/status/succeeded")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let failed = job_val
                    .pointer("/status/failed")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);

                if succeeded >= 1 {
                    fetch_pod_logs(&client, &api_server, ns, &job_name, token.as_deref(), ctx).await;
                    let out = serde_json::json!({
                        "job_name": job_name,
                        "namespace": ns,
                        "succeeded": succeeded,
                    })
                    .to_string();
                    break ExecutionResult::succeeded(Some(0), out);
                }
                if failed >= 1 {
                    fetch_pod_logs(&client, &api_server, ns, &job_name, token.as_deref(), ctx).await;
                    let out = serde_json::json!({
                        "job_name": job_name,
                        "namespace": ns,
                        "failed": failed,
                    })
                    .to_string();
                    break ExecutionResult::failed(
                        Some(1),
                        "K8S_JOB_FAILED",
                        format!("k8s Job {ns}/{job_name} failed"),
                        out,
                    );
                }
            }
        }
    };

    if config.cleanup_on_finish {
        delete_job(&client, &api_server, ns, &job_name, token.as_deref()).await;
    }

    final_result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use axum::routing::{delete, get, post};
    use axum::{Json, Router};
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn make_ctx(config: Value) -> ExecutorContext {
        let (tx, _rx) = mpsc::channel(64);
        let log_handle = AttemptLogHandle::new(
            "k8s-att-123".to_string(),
            SecretRedactor::from_values(std::iter::empty()),
            LogBufferConfig::new(64 * 1024),
            tx,
        );
        ExecutorContext {
            task_instance_id: "ti-k8s".to_string(),
            execution_id: "ex-k8s".to_string(),
            attempt_id: "k8s-att-123".to_string(),
            attempt_no: 1,
            namespace: "default".to_string(),
            node_key: "k8s".to_string(),
            task_role: "normal".to_string(),
            shard_index: 0,
            shard_total: 1,
            idempotency_key: "ti-k8s:1".to_string(),
            params_json: "{}".to_string(),
            executor_config_json: config.to_string(),
            resolved_secrets: HashMap::new(),
            timeout_ms: 5_000,
            traceparent: String::new(),
            cancel_token: CancellationToken::new(),
            cancel_grace_period_ms: Arc::new(AtomicU32::new(1_000)),
            spawn_client: None,
            progress_reporter: None,
            log_handle,
        }
    }

    #[tokio::test]
    async fn k8s_job_create_poll_logs_and_cleanup() {
        let created = Arc::new(AtomicBool::new(false));
        let deleted = Arc::new(AtomicBool::new(false));
        let c1 = created.clone();
        let d1 = deleted.clone();

        let app = Router::new()
            .route(
                "/apis/batch/v1/namespaces/batch/jobs",
                post(move |Json(body): Json<Value>| {
                    assert_eq!(body["kind"], "Job");
                    c1.store(true, Ordering::SeqCst);
                    async { (axum::http::StatusCode::CREATED, Json(body)) }
                }),
            )
            .route(
                "/apis/batch/v1/namespaces/batch/jobs/:name",
                get(|| async { Json(serde_json::json!({ "status": { "succeeded": 1 } })) }),
            )
            .route(
                "/apis/batch/v1/namespaces/batch/jobs/:name",
                delete(move || {
                    d1.store(true, Ordering::SeqCst);
                    async { Json(serde_json::json!({ "status": "Success" })) }
                }),
            )
            .route(
                "/api/v1/namespaces/batch/pods",
                get(|| async {
                    Json(serde_json::json!({ "items": [{ "metadata": { "name": "pod-1" } }] }))
                }),
            )
            .route(
                "/api/v1/namespaces/batch/pods/pod-1/log",
                get(|| async { "hello from k8s pod\n" }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let ctx = make_ctx(serde_json::json!({
            "namespace": "batch",
            "image": "busybox:1.36",
            "command": ["echo", "hi"],
            "api_server": format!("http://{addr}"),
            "bearer_token": "tok",
            "poll_interval_ms": 100,
            "cleanup_on_finish": true
        }));

        let res = execute(&ctx).await;
        server.abort();
        assert_eq!(
            res.status,
            schedar_proto::v1::TaskTerminalStatus::Succeeded,
            "{res:?}"
        );
        assert!(created.load(Ordering::SeqCst));
        assert!(deleted.load(Ordering::SeqCst));
    }
}
