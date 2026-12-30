//! HTTP & SSE client for the Schedar Control Plane REST API.

use std::io::Write;

use anyhow::{bail, Context, Result};
use reqwest::{Client, Method, StatusCode};
use schedar_core::{
    AlertChannel, AlertDelivery, Backfill, Execution, Job, Namespace, SecretMetadata, TaskAttempt,
    TaskInstance, WebhookTrigger, Worker, Workflow, WorkflowTrigger, WorkflowVersion,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize)]
pub struct ListEnvelope<T> {
    pub items: Vec<T>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecutionDetailDto {
    pub execution: Execution,
    pub tasks: Vec<TaskInstance>,
    pub attempts: Vec<TaskAttempt>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CancelResponseDto {
    pub execution: Execution,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogChunkItem {
    pub seq: i64,
    pub stream: String,
    pub ts: String,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
struct LogDonePayload {
    status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestAlertResultDto {
    pub delivered: bool,
    pub http_status: Option<i32>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDetailDto {
    pub workflow: Workflow,
    pub active_version: WorkflowVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWebhookTriggerDto {
    pub trigger: WebhookTrigger,
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthMeDto {
    pub actor: String,
    pub role: String,
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub is_global: bool,
    pub auth_enabled: bool,
    pub secrets_enabled: bool,
    #[serde(default)]
    pub oidc_enabled: bool,
    #[serde(default)]
    pub oidc_provider_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcConfigDto {
    pub enabled: bool,
    pub provider_name: Option<String>,
    pub issuer: Option<String>,
    pub login_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcExchangeDto {
    pub token: String,
    pub actor: String,
    pub role: String,
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub expires_at: String,
}

#[derive(Debug, Clone)]
pub struct SchedarClient {
    base_url: String,
    http: Client,
    token: Option<String>,
}

impl SchedarClient {
    pub fn new(server: impl Into<String>) -> Result<Self> {
        let base_url = server.into().trim_end_matches('/').to_string();
        if base_url.is_empty() {
            bail!("server URL must not be empty");
        }
        let http = Client::builder()
            .build()
            .context("failed to build HTTP client")?;
        Ok(Self {
            base_url,
            http,
            token: None,
        })
    }

    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token = token.and_then(|t| {
            let trimmed = t.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        });
        self
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    async fn request_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<T> {
        let mut req = self.http.request(method, self.url(path));
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        if let Some(payload) = body {
            req = req.json(payload);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("request failed: {path}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            if let Ok(err_val) = serde_json::from_str::<serde_json::Value>(&text) {
                if let Some(msg) = err_val.get("error").and_then(|v| v.as_str()) {
                    bail!("API error ({status}): {msg}");
                }
            }
            bail!("API error ({status}): {text}");
        }
        serde_json::from_str(&text)
            .with_context(|| format!("failed to decode JSON response from {path}: {text}"))
    }

    async fn request_empty(&self, method: Method, path: &str) -> Result<()> {
        let mut req = self.http.request(method, self.url(path));
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("request failed: {path}"))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            bail!("API error ({status}): {text}");
        }
        Ok(())
    }

    pub async fn auth_me(&self) -> Result<AuthMeDto> {
        self.request_json(Method::GET, "/api/v1/auth/me", None)
            .await
    }

    pub async fn oidc_config(&self) -> Result<OidcConfigDto> {
        self.request_json(Method::GET, "/api/v1/auth/oidc/config", None)
            .await
    }

    pub async fn oidc_exchange(&self, id_token: &str) -> Result<OidcExchangeDto> {
        let body = serde_json::json!({ "id_token": id_token });
        self.request_json(Method::POST, "/api/v1/auth/oidc/exchange", Some(&body))
            .await
    }

    pub async fn list_namespaces(&self) -> Result<Vec<Namespace>> {
        let env: ListEnvelope<Namespace> = self
            .request_json(Method::GET, "/api/v1/namespaces", None)
            .await?;
        Ok(env.items)
    }

    pub async fn create_namespace(&self, name: &str, description: &str) -> Result<Namespace> {
        let body = serde_json::json!({ "name": name, "description": description });
        self.request_json(Method::POST, "/api/v1/namespaces", Some(&body))
            .await
    }

    pub async fn list_jobs(&self, namespace: &str) -> Result<Vec<Job>> {
        let path = format!("/api/v1/jobs?namespace={}", url_encode_minimal(namespace));
        let env: ListEnvelope<Job> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_job(&self, payload: serde_json::Value) -> Result<Job> {
        self.request_json(Method::POST, "/api/v1/jobs", Some(&payload))
            .await
    }

    pub async fn update_job(&self, job_id: Uuid, payload: serde_json::Value) -> Result<Job> {
        let path = format!("/api/v1/jobs/{job_id}");
        self.request_json(Method::PUT, &path, Some(&payload)).await
    }

    pub async fn delete_job(&self, job_id: Uuid) -> Result<()> {
        let path = format!("/api/v1/jobs/{job_id}");
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn trigger_job(&self, job_id: Uuid, params: serde_json::Value) -> Result<Execution> {
        let path = format!("/api/v1/jobs/{job_id}/trigger");
        let body = serde_json::json!({ "params": params });
        self.request_json(Method::POST, &path, Some(&body)).await
    }

    pub async fn list_workflows(&self, namespace: &str) -> Result<Vec<Workflow>> {
        let path = format!(
            "/api/v1/workflows?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<Workflow> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn get_workflow(&self, workflow_id: Uuid) -> Result<WorkflowDetailDto> {
        let path = format!("/api/v1/workflows/{workflow_id}");
        self.request_json(Method::GET, &path, None).await
    }

    pub async fn list_workflow_versions(&self, workflow_id: Uuid) -> Result<Vec<WorkflowVersion>> {
        let path = format!("/api/v1/workflows/{workflow_id}/versions");
        let env: ListEnvelope<WorkflowVersion> =
            self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_workflow(&self, payload: serde_json::Value) -> Result<WorkflowDetailDto> {
        self.request_json(Method::POST, "/api/v1/workflows", Some(&payload))
            .await
    }

    pub async fn update_workflow(
        &self,
        workflow_id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowDetailDto> {
        let path = format!("/api/v1/workflows/{workflow_id}");
        self.request_json(Method::PUT, &path, Some(&payload)).await
    }

    pub async fn trigger_workflow(
        &self,
        workflow_id: Uuid,
        params: serde_json::Value,
    ) -> Result<Execution> {
        let path = format!("/api/v1/workflows/{workflow_id}/trigger");
        let body = serde_json::json!({ "params": params });
        self.request_json(Method::POST, &path, Some(&body)).await
    }

    pub async fn delete_workflow(&self, workflow_id: Uuid) -> Result<()> {
        let path = format!("/api/v1/workflows/{workflow_id}");
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn list_executions(&self, namespace: &str, limit: i64) -> Result<Vec<Execution>> {
        let path = format!(
            "/api/v1/executions?namespace={}&limit={}",
            url_encode_minimal(namespace),
            limit
        );
        let env: ListEnvelope<Execution> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn get_execution(&self, execution_id: Uuid) -> Result<ExecutionDetailDto> {
        let path = format!("/api/v1/executions/{execution_id}");
        self.request_json(Method::GET, &path, None).await
    }

    pub async fn cancel_execution(&self, execution_id: Uuid) -> Result<Execution> {
        let path = format!("/api/v1/executions/{execution_id}/cancel");
        let resp: CancelResponseDto = self.request_json(Method::POST, &path, None).await?;
        Ok(resp.execution)
    }

    pub async fn rerun_execution(
        &self,
        execution_id: Uuid,
        mode: &str,
        nodes: &[String],
        params_override: Option<serde_json::Value>,
    ) -> Result<Execution> {
        let path = format!("/api/v1/executions/{execution_id}/rerun");
        let mut body = serde_json::json!({
            "mode": mode,
            "nodes": nodes,
        });
        if let Some(params) = params_override {
            body["params_override"] = params;
        }
        self.request_json(Method::POST, &path, Some(&body)).await
    }

    pub async fn list_backfills(&self, namespace: &str) -> Result<Vec<Backfill>> {
        let path = format!(
            "/api/v1/backfills?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<Backfill> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_backfill(&self, payload: serde_json::Value) -> Result<Backfill> {
        self.request_json(Method::POST, "/api/v1/backfills", Some(&payload))
            .await
    }

    pub async fn get_backfill(&self, id: Uuid) -> Result<Backfill> {
        let path = format!("/api/v1/backfills/{id}");
        self.request_json(Method::GET, &path, None).await
    }

    pub async fn cancel_backfill(&self, id: Uuid) -> Result<Backfill> {
        let path = format!("/api/v1/backfills/{id}/cancel");
        self.request_json(Method::POST, &path, None).await
    }

    pub async fn list_workers(&self) -> Result<Vec<Worker>> {
        let env: ListEnvelope<Worker> = self
            .request_json(Method::GET, "/api/v1/workers", None)
            .await?;
        Ok(env.items)
    }

    pub async fn drain_worker(&self, id: Uuid) -> Result<Worker> {
        let path = format!("/api/v1/workers/{id}/drain");
        self.request_json(Method::POST, &path, None).await
    }

    pub async fn resume_worker(&self, id: Uuid) -> Result<Worker> {
        let path = format!("/api/v1/workers/{id}/resume");
        self.request_json(Method::POST, &path, None).await
    }

    pub async fn list_secrets(&self, namespace: &str) -> Result<Vec<SecretMetadata>> {
        let path = format!(
            "/api/v1/secrets?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<SecretMetadata> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn upsert_secret(
        &self,
        namespace: &str,
        name: &str,
        value: &str,
        description: &str,
    ) -> Result<SecretMetadata> {
        let body = serde_json::json!({
            "namespace": namespace,
            "name": name,
            "value": value,
            "description": description,
        });
        self.request_json(Method::POST, "/api/v1/secrets", Some(&body))
            .await
    }

    pub async fn delete_secret(&self, namespace: &str, name: &str) -> Result<()> {
        let path = format!(
            "/api/v1/secrets/{}?namespace={}",
            url_encode_minimal(name),
            url_encode_minimal(namespace)
        );
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn list_alert_channels(&self, namespace: &str) -> Result<Vec<AlertChannel>> {
        let path = format!(
            "/api/v1/alerts/channels?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<AlertChannel> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_alert_channel(
        &self,
        namespace: &str,
        name: &str,
        kind: &str,
        events: &[String],
        config_json: serde_json::Value,
        max_retries: i32,
    ) -> Result<AlertChannel> {
        let body = serde_json::json!({
            "namespace": namespace,
            "name": name,
            "kind": kind,
            "enabled": true,
            "events": events,
            "config_json": config_json,
            "max_retries": max_retries,
        });
        self.request_json(Method::POST, "/api/v1/alerts/channels", Some(&body))
            .await
    }

    pub async fn delete_alert_channel(&self, id: Uuid) -> Result<()> {
        let path = format!("/api/v1/alerts/channels/{id}");
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn update_alert_channel(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<AlertChannel> {
        let path = format!("/api/v1/alerts/channels/{id}");
        self.request_json(Method::PUT, &path, Some(&payload)).await
    }

    pub async fn list_webhook_triggers(&self, namespace: &str) -> Result<Vec<WebhookTrigger>> {
        let path = format!(
            "/api/v1/triggers/webhooks?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<WebhookTrigger> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_webhook_trigger(
        &self,
        payload: serde_json::Value,
    ) -> Result<CreateWebhookTriggerDto> {
        self.request_json(Method::POST, "/api/v1/triggers/webhooks", Some(&payload))
            .await
    }

    pub async fn update_webhook_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WebhookTrigger> {
        let path = format!("/api/v1/triggers/webhooks/{id}");
        self.request_json(Method::PUT, &path, Some(&payload)).await
    }

    pub async fn delete_webhook_trigger(&self, id: Uuid) -> Result<()> {
        let path = format!("/api/v1/triggers/webhooks/{id}");
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn list_workflow_triggers(&self, namespace: &str) -> Result<Vec<WorkflowTrigger>> {
        let path = format!(
            "/api/v1/triggers/workflows?namespace={}",
            url_encode_minimal(namespace)
        );
        let env: ListEnvelope<WorkflowTrigger> =
            self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn create_workflow_trigger(
        &self,
        payload: serde_json::Value,
    ) -> Result<WorkflowTrigger> {
        self.request_json(Method::POST, "/api/v1/triggers/workflows", Some(&payload))
            .await
    }

    pub async fn update_workflow_trigger(
        &self,
        id: Uuid,
        payload: serde_json::Value,
    ) -> Result<WorkflowTrigger> {
        let path = format!("/api/v1/triggers/workflows/{id}");
        self.request_json(Method::PUT, &path, Some(&payload)).await
    }

    pub async fn delete_workflow_trigger(&self, id: Uuid) -> Result<()> {
        let path = format!("/api/v1/triggers/workflows/{id}");
        self.request_empty(Method::DELETE, &path).await
    }

    pub async fn test_alert_channel(&self, id: Uuid) -> Result<TestAlertResultDto> {
        let path = format!("/api/v1/alerts/channels/{id}/test");
        self.request_json(Method::POST, &path, None).await
    }

    pub async fn list_alert_deliveries(
        &self,
        namespace: &str,
        limit: i64,
    ) -> Result<Vec<AlertDelivery>> {
        let path = format!(
            "/api/v1/alerts/deliveries?namespace={}&limit={}",
            url_encode_minimal(namespace),
            limit
        );
        let env: ListEnvelope<AlertDelivery> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    pub async fn list_attempt_logs(
        &self,
        attempt_id: Uuid,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<LogChunkItem>> {
        self.list_attempt_logs_filtered(attempt_id, after_seq, limit, None, None)
            .await
    }

    pub async fn list_attempt_logs_filtered(
        &self,
        attempt_id: Uuid,
        after_seq: i64,
        limit: i64,
        query: Option<&str>,
        stream: Option<&str>,
    ) -> Result<Vec<LogChunkItem>> {
        let path = build_attempt_logs_path(attempt_id, after_seq, limit, query, stream);
        let env: ListEnvelope<LogChunkItem> = self.request_json(Method::GET, &path, None).await?;
        Ok(env.items)
    }

    /// Streams attempt logs over SSE (`GET /api/v1/attempts/:id/logs/stream`), invoking
    /// `on_chunk` for each `event: log` and returning the terminal status from `event: done`.
    pub async fn stream_attempt_logs<F>(
        &self,
        attempt_id: Uuid,
        after_seq: i64,
        mut on_chunk: F,
    ) -> Result<Option<String>>
    where
        F: FnMut(LogChunkItem),
    {
        let path = format!("/api/v1/attempts/{attempt_id}/logs/stream?after_seq={after_seq}");
        let mut req = self
            .http
            .get(self.url(&path))
            .header("Accept", "text/event-stream");
        if let Some(ref token) = self.token {
            req = req.bearer_auth(token);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("failed to connect SSE stream: {path}"))?;

        if resp.status() != StatusCode::OK {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            bail!("SSE stream error ({status}): {text}");
        }

        let mut resp = resp;
        let mut buffer = String::new();
        let mut current_event: Option<String> = None;
        let mut data_lines: Vec<String> = Vec::new();

        while let Some(bytes) = resp.chunk().await.context("error reading SSE stream")? {
            buffer.push_str(&String::from_utf8_lossy(&bytes));

            while let Some(nl_pos) = buffer.find('\n') {
                let mut line = buffer[..nl_pos].to_string();
                buffer.drain(..=nl_pos);
                if line.ends_with('\r') {
                    line.pop();
                }

                if line.is_empty() {
                    if !data_lines.is_empty() {
                        let event_name = current_event.take().unwrap_or_else(|| "message".into());
                        let data = data_lines.join("\n");
                        data_lines.clear();
                        match event_name.as_str() {
                            "log" => {
                                if let Ok(item) = serde_json::from_str::<LogChunkItem>(&data) {
                                    on_chunk(item);
                                }
                            }
                            "done" => {
                                let status = serde_json::from_str::<LogDonePayload>(&data)
                                    .ok()
                                    .map(|p| p.status);
                                return Ok(status);
                            }
                            _ => {}
                        }
                    } else {
                        current_event = None;
                    }
                    continue;
                }

                if line.starts_with(':') {
                    continue;
                }

                if let Some(val) = line.strip_prefix("event:") {
                    current_event = Some(val.trim().to_string());
                } else if let Some(val) = line.strip_prefix("data:") {
                    data_lines.push(val.trim_start().to_string());
                }
            }
        }

        Ok(None)
    }

    /// Convenience helper printing formatted log lines to a writer.
    pub fn write_log_chunk<W: Write>(writer: &mut W, item: &LogChunkItem) -> Result<()> {
        let needs_nl = !item.text.ends_with('\n');
        write!(writer, "[{}][{}] {}", item.seq, item.stream, item.text)?;
        if needs_nl {
            writeln!(writer)?;
        }
        writer.flush()?;
        Ok(())
    }
}

pub(crate) fn build_attempt_logs_path(
    attempt_id: Uuid,
    after_seq: i64,
    limit: i64,
    query: Option<&str>,
    stream: Option<&str>,
) -> String {
    let mut path =
        format!("/api/v1/attempts/{attempt_id}/logs?after_seq={after_seq}&limit={limit}");
    if let Some(q) = query.map(str::trim).filter(|s| !s.is_empty()) {
        path.push_str("&q=");
        path.push_str(&url_encode_minimal(q));
    }
    if let Some(s) = stream.map(str::trim).filter(|s| !s.is_empty()) {
        path.push_str("&stream=");
        path.push_str(&url_encode_minimal(s));
    }
    path
}

/// Minimal RFC 3986 query-value encoder to avoid adding an extra crate dependency.
pub(crate) fn url_encode_minimal(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push('%');
                out.push(hex_upper(byte >> 4));
                out.push(hex_upper(byte & 0x0f));
            }
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => '0',
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_encoding_handles_reserved_chars() {
        assert_eq!(url_encode_minimal("default"), "default");
        assert_eq!(url_encode_minimal("prod team/a&b"), "prod%20team%2Fa%26b");
    }

    #[test]
    fn rejects_empty_server_url() {
        assert!(SchedarClient::new("").is_err());
    }

    #[test]
    fn builds_filtered_logs_path() {
        let id = Uuid::nil();
        assert_eq!(
            build_attempt_logs_path(id, 5, 100, None, None),
            format!("/api/v1/attempts/{id}/logs?after_seq=5&limit=100")
        );
        assert_eq!(
            build_attempt_logs_path(id, 0, 50, Some("err timeout"), Some("stderr")),
            format!(
                "/api/v1/attempts/{id}/logs?after_seq=0&limit=50&q=err%20timeout&stream=stderr"
            )
        );
    }
}
