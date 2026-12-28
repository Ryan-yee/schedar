use std::collections::HashMap;
use std::error::Error as StdError;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::executors::{ExecutionResult, ExecutorContext};

const MAX_LOGGED_BODY_BYTES: usize = 64 * 1024;
const MAX_OUTPUT_BODY_BYTES: usize = 256 * 1024;

/// Parsed JSON configuration for the `http` executor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpConfig {
    /// HTTP method (`GET`, `POST`, `PUT`, `DELETE`, etc.). Defaults to `GET`.
    #[serde(default = "default_method")]
    pub method: String,
    /// Target URL.
    pub url: String,
    /// Optional request headers.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Optional request body (string sent raw; JSON values sent as JSON).
    #[serde(default)]
    pub body: Option<Value>,
    /// Acceptable HTTP status codes. Defaults to `200..300`.
    #[serde(default)]
    pub expected_status: Option<Vec<u16>>,
}

fn default_method() -> String {
    "GET".to_string()
}

struct PreparedHttpConfig {
    url: String,
    method: Method,
    headers: HeaderMap,
    body: Option<Value>,
    expected_status: Option<Vec<u16>>,
}

fn parse_and_validate_config(config_json: &str) -> Result<PreparedHttpConfig, String> {
    let config: HttpConfig = serde_json::from_str(config_json)
        .map_err(|err| format!("invalid http executor_config_json: {err}"))?;

    if config.url.trim().is_empty() {
        return Err("http config requires a non-empty 'url'".to_string());
    }

    let method = Method::from_bytes(config.method.trim().to_ascii_uppercase().as_bytes())
        .map_err(|err| format!("invalid HTTP method '{}': {err}", config.method))?;

    let mut headers = HeaderMap::new();
    for (k, v) in &config.headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .map_err(|err| format!("invalid header name '{k}': {err}"))?;
        let value = HeaderValue::from_str(v)
            .map_err(|err| format!("invalid header value for '{k}': {err}"))?;
        headers.insert(name, value);
    }

    Ok(PreparedHttpConfig {
        url: config.url,
        method,
        headers,
        body: config.body,
        expected_status: config.expected_status,
    })
}

fn is_expected_status(status: StatusCode, expected_status: Option<&[u16]>) -> bool {
    match expected_status {
        Some(allowed) if !allowed.is_empty() => allowed.contains(&status.as_u16()),
        _ => status.is_success(),
    }
}

fn format_error_chain(err: &(dyn StdError + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut source = err.source();
    while let Some(cause) = source {
        let msg = cause.to_string();
        if parts.last() != Some(&msg) {
            parts.push(msg);
        }
        source = cause.source();
    }
    parts.join(": ")
}

fn apply_default_schedar_headers(mut headers: HeaderMap, ctx: &ExecutorContext) -> HeaderMap {
    let shard_index = ctx.shard_index.to_string();
    let shard_total = ctx.shard_total.to_string();
    let defaults = [
        ("x-schedar-execution-id", ctx.execution_id.as_str()),
        ("x-schedar-task-instance-id", ctx.task_instance_id.as_str()),
        ("x-schedar-attempt-id", ctx.attempt_id.as_str()),
        ("x-schedar-shard-index", shard_index.as_str()),
        ("x-schedar-shard-total", shard_total.as_str()),
        ("x-schedar-task-role", ctx.task_role.as_str()),
    ];
    for (name, value) in defaults {
        let header_name = HeaderName::from_static(name);
        if !headers.contains_key(&header_name) {
            if let Ok(header_val) = HeaderValue::from_str(value) {
                headers.insert(header_name, header_val);
            }
        }
    }
    if !ctx.traceparent.is_empty() {
        let tp_name = HeaderName::from_static("traceparent");
        if !headers.contains_key(&tp_name) {
            if let Ok(tp_val) = HeaderValue::from_str(&ctx.traceparent) {
                headers.insert(tp_name, tp_val);
            }
        }
    }
    headers
}

/// Executes an HTTP request with timeout, cancellation, redacted logging, and JSON output capture.
pub(crate) async fn execute(ctx: &ExecutorContext) -> ExecutionResult {
    let config = match parse_and_validate_config(&ctx.executor_config_json) {
        Ok(cfg) => cfg,
        Err(msg) => {
            return ExecutionResult::failed(None, "INVALID_CONFIG", msg, String::new());
        }
    };

    let mut client_builder = reqwest::Client::builder();
    if ctx.timeout_ms > 0 {
        client_builder = client_builder.timeout(Duration::from_millis(ctx.timeout_ms as u64));
    }
    let client = match client_builder.build() {
        Ok(c) => c,
        Err(err) => {
            return ExecutionResult::failed(
                None,
                "HTTP_CLIENT_ERROR",
                format!("failed to build HTTP client: {}", format_error_chain(&err)),
                String::new(),
            );
        }
    };

    let headers = apply_default_schedar_headers(config.headers.clone(), ctx);
    let mut req = client
        .request(config.method.clone(), &config.url)
        .headers(headers);
    if let Some(ref body) = config.body {
        match body {
            Value::String(s) => {
                req = req.body(s.clone());
            }
            other => {
                if !config.headers.contains_key(CONTENT_TYPE) {
                    req = req.header(CONTENT_TYPE, "application/json");
                }
                req = req.json(other);
            }
        }
    }

    ctx.log_handle.write_system(&format!(
        "[schedar] HTTP {} {}\n",
        config.method, config.url
    ));

    let response = tokio::select! {
        _ = ctx.cancel_token.cancelled() => {
            ctx.log_handle.write_system("[schedar] HTTP request canceled\n");
            return ExecutionResult::canceled("http request canceled");
        }
        res = req.send() => {
            match res {
                Ok(resp) => resp,
                Err(err) => {
                    let msg = ctx.log_handle.redact_str(&format_error_chain(&err));
                    ctx.log_handle.write_system(&format!("[schedar] HTTP error: {msg}\n"));
                    if err.is_timeout() {
                        return ExecutionResult::timed_out(format!("HTTP request timed out: {msg}"));
                    }
                    return ExecutionResult::failed(None, "HTTP_REQUEST_ERROR", msg, String::new());
                }
            }
        }
    };

    let status = response.status();
    let status_code = status.as_u16();
    let mut resp_headers = serde_json::Map::new();
    for (k, v) in response.headers() {
        if let Ok(val_str) = v.to_str() {
            resp_headers.insert(
                k.as_str().to_string(),
                Value::String(ctx.log_handle.redact_str(val_str)),
            );
        }
    }

    let body_bytes = tokio::select! {
        _ = ctx.cancel_token.cancelled() => {
            ctx.log_handle.write_system("[schedar] HTTP response read canceled\n");
            return ExecutionResult::canceled("http response read canceled");
        }
        res = response.bytes() => {
            match res {
                Ok(b) => b,
                Err(err) => {
                    let msg = ctx.log_handle.redact_str(&format_error_chain(&err));
                    if err.is_timeout() {
                        return ExecutionResult::timed_out(format!("HTTP body read timed out: {msg}"));
                    }
                    return ExecutionResult::failed(None, "HTTP_READ_ERROR", msg, String::new());
                }
            }
        }
    };

    let logged_slice = if body_bytes.len() > MAX_LOGGED_BODY_BYTES {
        &body_bytes[..MAX_LOGGED_BODY_BYTES]
    } else {
        &body_bytes[..]
    };
    ctx.log_handle
        .write_system(&format!("[schedar] HTTP status: {status_code}\n"));
    if !logged_slice.is_empty() {
        ctx.log_handle
            .write(schedar_proto::v1::LogStream::Stdout, logged_slice);
        if !logged_slice.ends_with(b"\n") {
            ctx.log_handle
                .write(schedar_proto::v1::LogStream::Stdout, b"\n");
        }
        if body_bytes.len() > MAX_LOGGED_BODY_BYTES {
            ctx.log_handle.write_system(&format!(
                "[schedar] HTTP response body log truncated ({} bytes total)\n",
                body_bytes.len()
            ));
        }
    }

    let output_slice = if body_bytes.len() > MAX_OUTPUT_BODY_BYTES {
        &body_bytes[..MAX_OUTPUT_BODY_BYTES]
    } else {
        &body_bytes[..]
    };
    let output_body_str = ctx
        .log_handle
        .redact_str(&String::from_utf8_lossy(output_slice));
    let body_value = if body_bytes.len() <= MAX_OUTPUT_BODY_BYTES {
        serde_json::from_str::<Value>(&output_body_str).unwrap_or(Value::String(output_body_str))
    } else {
        Value::String(output_body_str)
    };

    let output_json = serde_json::json!({
        "status": status_code,
        "headers": resp_headers,
        "body": body_value,
    })
    .to_string();

    let is_expected = is_expected_status(status, config.expected_status.as_deref());

    if is_expected {
        ExecutionResult::succeeded(Some(i32::from(status_code)), output_json)
    } else {
        ExecutionResult::failed(
            Some(i32::from(status_code)),
            format!("HTTP_{status_code}"),
            format!("unexpected HTTP status code {status_code}"),
            output_json,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use schedar_proto::v1;
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    async fn spawn_mock_server() -> String {
        let app = Router::new()
            .route(
                "/ok",
                post(|Json(payload): Json<Value>| async move {
                    (
                        StatusCode::CREATED,
                        Json(serde_json::json!({ "received": payload, "ok": true })),
                    )
                }),
            )
            .route(
                "/fail",
                get(|| async {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({ "error": "boom" })),
                    )
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn make_ctx(config_json: Value) -> ExecutorContext {
        let (tx, _rx) = mpsc::channel(64);
        let log_handle = AttemptLogHandle::new(
            "http-attempt".to_string(),
            SecretRedactor::from_values(std::iter::empty()),
            LogBufferConfig::new(1024 * 1024),
            tx,
        );
        ExecutorContext {
            task_instance_id: "ti-http".to_string(),
            execution_id: "ex-http".to_string(),
            attempt_id: "http-attempt".to_string(),
            attempt_no: 1,
            namespace: "default".to_string(),
            node_key: "http".to_string(),
            task_role: "normal".to_string(),
            shard_index: 0,
            shard_total: 1,
            idempotency_key: "ti-http:1".to_string(),
            params_json: "{}".to_string(),
            executor_config_json: config_json.to_string(),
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
    async fn http_executor_succeeds_and_captures_output_json() {
        let base = spawn_mock_server().await;
        let ctx = make_ctx(serde_json::json!({
            "method": "POST",
            "url": format!("{base}/ok"),
            "body": { "hello": "schedar" },
            "expected_status": [201]
        }));

        let result = crate::executors::execute_task(schedar_core::ExecutorType::Http, ctx).await;
        assert_eq!(
            result.status,
            v1::TaskTerminalStatus::Succeeded,
            "unexpected result: {result:?}"
        );
        assert_eq!(result.exit_code, Some(201));

        let output: Value = serde_json::from_str(&result.output_json).unwrap();
        assert_eq!(output["status"], 201);
        assert_eq!(output["body"]["ok"], true);
        assert_eq!(output["body"]["received"]["hello"], "schedar");
    }

    #[tokio::test]
    async fn http_executor_fails_on_non_2xx_status() {
        let base = spawn_mock_server().await;
        let ctx = make_ctx(serde_json::json!({
            "method": "GET",
            "url": format!("{base}/fail")
        }));

        let result = crate::executors::execute_task(schedar_core::ExecutorType::Http, ctx).await;
        assert_eq!(
            result.status,
            v1::TaskTerminalStatus::Failed,
            "unexpected result: {result:?}"
        );
        assert_eq!(result.exit_code, Some(500), "unexpected result: {result:?}");
        assert_eq!(result.error_code, "HTTP_500");

        let output: Value = serde_json::from_str(&result.output_json).unwrap();
        assert_eq!(output["status"], 500);
        assert_eq!(output["body"]["error"], "boom");
    }

    #[test]
    fn parse_config_rejects_empty_url() {
        let err = parse_and_validate_config(r#"{"url":""}"#).err().unwrap();
        assert!(err.contains("non-empty 'url'"), "unexpected error: {err}");

        let err = parse_and_validate_config(r#"{"url":"   "}"#).err().unwrap();
        assert!(err.contains("non-empty 'url'"), "unexpected error: {err}");
    }

    #[test]
    fn parse_config_rejects_invalid_http_method() {
        let err =
            parse_and_validate_config(r#"{"method":"BAD METHOD","url":"http://example.com"}"#)
                .err()
                .unwrap();
        assert!(
            err.contains("invalid HTTP method"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_config_rejects_invalid_header_name_and_value() {
        let err = parse_and_validate_config(
            r#"{"url":"http://example.com","headers":{"bad header":"ok"}}"#,
        )
        .err()
        .unwrap();
        assert!(
            err.contains("invalid header name"),
            "unexpected error: {err}"
        );

        let err = parse_and_validate_config(
            r#"{"url":"http://example.com","headers":{"x-ok":"bad\nvalue"}}"#,
        )
        .err()
        .unwrap();
        assert!(
            err.contains("invalid header value"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_config_rejects_malformed_json() {
        let err = parse_and_validate_config("{not json").err().unwrap();
        assert!(
            err.contains("invalid http executor_config_json"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parse_config_defaults_to_get_and_normalizes_method() {
        let cfg = parse_and_validate_config(r#"{"url":"http://example.com/health"}"#).unwrap();
        assert_eq!(cfg.method, Method::GET);
        assert_eq!(cfg.url, "http://example.com/health");
        assert!(cfg.headers.is_empty());

        let cfg = parse_and_validate_config(
            r#"{"method":"  post ","url":"http://example.com/items","headers":{"X-Test":"1"}}"#,
        )
        .unwrap();
        assert_eq!(cfg.method, Method::POST);
        assert_eq!(cfg.headers.get("x-test").unwrap(), "1");
    }

    #[test]
    fn expected_status_logic_handles_default_empty_and_explicit_lists() {
        assert!(is_expected_status(StatusCode::OK, None));
        assert!(is_expected_status(StatusCode::CREATED, None));
        assert!(!is_expected_status(StatusCode::BAD_REQUEST, None));
        assert!(!is_expected_status(StatusCode::INTERNAL_SERVER_ERROR, None));

        // Empty allow-list falls back to 2xx default.
        assert!(is_expected_status(StatusCode::NO_CONTENT, Some(&[])));
        assert!(!is_expected_status(StatusCode::NOT_FOUND, Some(&[])));

        // Explicit allow-list overrides 2xx default.
        assert!(is_expected_status(StatusCode::NOT_FOUND, Some(&[200, 404])));
        assert!(!is_expected_status(StatusCode::CREATED, Some(&[200, 404])));
    }

    #[test]
    fn format_error_chain_preserves_nested_sources() {
        #[derive(Debug)]
        struct ChainErr {
            msg: &'static str,
            source: Option<Box<dyn StdError + 'static>>,
        }
        impl std::fmt::Display for ChainErr {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.msg)
            }
        }
        impl StdError for ChainErr {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                self.source.as_deref()
            }
        }

        let root = ChainErr {
            msg: "permission denied",
            source: None,
        };
        let mid = ChainErr {
            msg: "tcp connect error",
            source: Some(Box::new(root)),
        };
        let dup = ChainErr {
            msg: "tcp connect error",
            source: Some(Box::new(mid)),
        };
        let top = ChainErr {
            msg: "request failed",
            source: Some(Box::new(dup)),
        };

        assert_eq!(
            format_error_chain(&top),
            "request failed: tcp connect error: permission denied"
        );
    }

    #[tokio::test]
    async fn execute_returns_invalid_config_for_bad_url_without_network() {
        let ctx = make_ctx(serde_json::json!({ "url": "   " }));
        let result = execute(&ctx).await;
        assert_eq!(result.status, v1::TaskTerminalStatus::Failed);
        assert_eq!(result.error_code, "INVALID_CONFIG");
        assert!(result.error_message.contains("non-empty 'url'"));
    }

    #[test]
    fn default_schedar_headers_respect_user_overrides() {
        let mut ctx = make_ctx(serde_json::json!({ "url": "http://example.invalid" }));
        ctx.execution_id = "exec-1".to_string();
        ctx.task_instance_id = "ti-1".to_string();
        ctx.attempt_id = "att-1".to_string();
        ctx.shard_index = 2;
        ctx.shard_total = 4;

        let mut user_headers = HeaderMap::new();
        user_headers.insert(
            HeaderName::from_static("x-schedar-shard-index"),
            HeaderValue::from_static("custom"),
        );

        let merged = apply_default_schedar_headers(user_headers, &ctx);
        assert_eq!(merged.get("x-schedar-execution-id").unwrap(), "exec-1");
        assert_eq!(merged.get("x-schedar-task-instance-id").unwrap(), "ti-1");
        assert_eq!(merged.get("x-schedar-attempt-id").unwrap(), "att-1");
        assert_eq!(merged.get("x-schedar-shard-index").unwrap(), "custom");
        assert_eq!(merged.get("x-schedar-shard-total").unwrap(), "4");
    }
}
