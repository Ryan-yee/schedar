//! Dynamic unary gRPC executor supporting `json`, `raw_base64`, and `health` codecs.

use std::collections::HashMap;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::{Buf, BufMut};
use http::uri::PathAndQuery;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::metadata::{MetadataKey, MetadataValue};
use tonic::{Request, Status};

use crate::config::WorkerTlsConfig;
use crate::executors::{ExecutionResult, ExecutorContext};
use crate::tls::connect_grpc_channel;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Parsed JSON configuration for the `grpc` executor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcConfig {
    /// Target gRPC endpoint URL (e.g. `http://127.0.0.1:50051` or `https://svc:443`).
    pub endpoint: String,
    /// Fully qualified gRPC service name (optional if `method` starts with `/`).
    #[serde(default)]
    pub service: String,
    /// RPC method name (e.g. `Check` or `/grpc.health.v1.Health/Check`).
    pub method: String,
    /// Payload codec: `"json"` (default), `"raw_base64"`, or `"health"`.
    #[serde(default = "default_codec")]
    pub codec: String,
    /// Request payload (JSON value for `json`/`health`, or base64 string for `raw_base64`).
    #[serde(default = "default_empty_obj")]
    pub payload: Value,
    /// Optional extra gRPC request metadata headers.
    #[serde(default)]
    pub metadata: HashMap<String, String>,
    /// Optional TLS / mTLS certificate paths.
    #[serde(default)]
    pub tls_ca_cert_path: Option<String>,
    #[serde(default)]
    pub tls_client_cert_path: Option<String>,
    #[serde(default)]
    pub tls_client_key_path: Option<String>,
    #[serde(default)]
    pub tls_domain: Option<String>,
}

fn default_codec() -> String {
    "json".to_string()
}

fn default_empty_obj() -> Value {
    serde_json::json!({})
}

/// Raw byte-passthrough Tonic codec used for dynamic unary gRPC calls.
#[derive(Debug, Clone, Default)]
struct RawBytesCodec;

struct RawBytesEncoder;
struct RawBytesDecoder;

impl Codec for RawBytesCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawBytesEncoder;
    type Decoder = RawBytesDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawBytesEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawBytesDecoder
    }
}

impl Encoder for RawBytesEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawBytesDecoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let len = src.remaining();
        let bytes = src.copy_to_bytes(len).to_vec();
        Ok(Some(bytes))
    }
}

fn resolve_path(service: &str, method: &str) -> Result<PathAndQuery, String> {
    let trimmed_method = method.trim();
    if trimmed_method.is_empty() {
        return Err("grpc config requires a non-empty 'method'".to_string());
    }
    let path_str = if trimmed_method.starts_with('/') {
        trimmed_method.to_string()
    } else {
        let trimmed_service = service.trim();
        if trimmed_service.is_empty() {
            return Err(
                "grpc config requires 'service' when 'method' does not start with '/'".to_string(),
            );
        }
        format!("/{trimmed_service}/{trimmed_method}")
    };
    PathAndQuery::try_from(path_str.as_str())
        .map_err(|err| format!("invalid gRPC method path '{path_str}': {err}"))
}

/// Encodes `grpc.health.v1.HealthCheckRequest { string service = 1; }` in protobuf wire format.
pub(crate) fn encode_health_request(service: &str) -> Vec<u8> {
    if service.is_empty() {
        return Vec::new();
    }
    let bytes = service.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() + 10);
    out.push(0x0a); // field 1, wire type 2 (length-delimited)
    encode_varint(bytes.len() as u64, &mut out);
    out.extend_from_slice(bytes);
    out
}

/// Decodes `grpc.health.v1.HealthCheckResponse { ServingStatus status = 1; }`.
pub(crate) fn decode_health_response(data: &[u8]) -> Result<(&'static str, u64), String> {
    let mut idx = 0usize;
    let mut status_num = 0u64;
    while idx < data.len() {
        let (tag, next) = decode_varint(&data[idx..])?;
        idx += next;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (1, 0) => {
                let (val, consumed) = decode_varint(&data[idx..])?;
                idx += consumed;
                status_num = val;
            }
            (_, 0) => {
                let (_, consumed) = decode_varint(&data[idx..])?;
                idx += consumed;
            }
            (_, 2) => {
                let (len, consumed) = decode_varint(&data[idx..])?;
                idx += consumed;
                let end = idx.saturating_add(len as usize);
                if end > data.len() {
                    return Err("truncated protobuf length-delimited field".to_string());
                }
                idx = end;
            }
            _ => return Err(format!("unsupported protobuf wire type {wire_type}")),
        }
    }
    let status_name = match status_num {
        0 => "UNKNOWN",
        1 => "SERVING",
        2 => "NOT_SERVING",
        3 => "SERVICE_UNKNOWN",
        _ => "UNKNOWN",
    };
    Ok((status_name, status_num))
}

fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn decode_varint(input: &[u8]) -> Result<(u64, usize), String> {
    let mut result = 0u64;
    let mut shift = 0u32;
    for (i, &byte) in input.iter().enumerate() {
        if shift >= 64 {
            return Err("varint overflow".to_string());
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
    }
    Err("unterminated varint".to_string())
}

fn encode_payload(config: &GrpcConfig) -> Result<Vec<u8>, String> {
    match config.codec.trim().to_ascii_lowercase().as_str() {
        "json" => serde_json::to_vec(&config.payload)
            .map_err(|err| format!("failed to serialize gRPC JSON payload: {err}")),
        "raw_base64" => {
            let b64 = config.payload.as_str().ok_or_else(|| {
                "raw_base64 codec requires 'payload' to be a base64 string".to_string()
            })?;
            BASE64_STANDARD
                .decode(b64.trim())
                .map_err(|err| format!("invalid base64 payload: {err}"))
        }
        "health" => {
            let svc = config
                .payload
                .get("service")
                .and_then(Value::as_str)
                .unwrap_or("");
            Ok(encode_health_request(svc))
        }
        other => Err(format!(
            "unsupported gRPC codec '{other}' (expected json, raw_base64, or health)"
        )),
    }
}

fn build_tls_config(config: &GrpcConfig) -> Option<WorkerTlsConfig> {
    if config.tls_ca_cert_path.is_none()
        && config.tls_client_cert_path.is_none()
        && config.tls_client_key_path.is_none()
        && config.tls_domain.is_none()
    {
        return None;
    }
    Some(WorkerTlsConfig {
        ca_cert_path: config.tls_ca_cert_path.clone(),
        client_cert_path: config.tls_client_cert_path.clone(),
        client_key_path: config.tls_client_key_path.clone(),
        domain_name: config.tls_domain.clone(),
    })
}

/// Executes a dynamic unary gRPC request with TLS/mTLS, metadata injection, timeout, and cancellation.
pub(crate) async fn execute(ctx: &ExecutorContext) -> ExecutionResult {
    let config: GrpcConfig = match serde_json::from_str(&ctx.executor_config_json) {
        Ok(cfg) => cfg,
        Err(err) => {
            return ExecutionResult::failed(
                None,
                "INVALID_CONFIG",
                format!("invalid grpc executor_config_json: {err}"),
                String::new(),
            );
        }
    };

    if config.endpoint.trim().is_empty() {
        return ExecutionResult::failed(
            None,
            "INVALID_CONFIG",
            "grpc config requires a non-empty 'endpoint'",
            String::new(),
        );
    }

    let path = match resolve_path(&config.service, &config.method) {
        Ok(p) => p,
        Err(msg) => return ExecutionResult::failed(None, "INVALID_CONFIG", msg, String::new()),
    };

    let req_bytes = match encode_payload(&config) {
        Ok(b) => b,
        Err(msg) => return ExecutionResult::failed(None, "INVALID_CONFIG", msg, String::new()),
    };

    let tls = build_tls_config(&config);
    let channel = tokio::select! {
        _ = ctx.cancel_token.cancelled() => {
            return ExecutionResult::canceled("gRPC connect canceled");
        }
        res = connect_grpc_channel(&config.endpoint, tls.as_ref(), DEFAULT_CONNECT_TIMEOUT) => {
            match res {
                Ok(ch) => ch,
                Err(err) => {
                    let msg = ctx.log_handle.redact_str(&err.to_string());
                    ctx.log_handle.write_system(&format!("[schedar] gRPC connect error: {msg}\n"));
                    return ExecutionResult::failed(None, "GRPC_CONNECT_ERROR", msg, String::new());
                }
            }
        }
    };

    let mut request = Request::new(req_bytes);
    if ctx.timeout_ms > 0 {
        request.set_timeout(Duration::from_millis(ctx.timeout_ms as u64));
    }

    let meta = request.metadata_mut();
    for (k, v) in &config.metadata {
        let key = match MetadataKey::from_bytes(k.to_ascii_lowercase().as_bytes()) {
            Ok(k) => k,
            Err(err) => {
                return ExecutionResult::failed(
                    None,
                    "INVALID_CONFIG",
                    format!("invalid gRPC metadata key '{k}': {err}"),
                    String::new(),
                );
            }
        };
        let val = match MetadataValue::try_from(v.as_str()) {
            Ok(v) => v,
            Err(err) => {
                return ExecutionResult::failed(
                    None,
                    "INVALID_CONFIG",
                    format!("invalid gRPC metadata value for '{k}': {err}"),
                    String::new(),
                );
            }
        };
        meta.insert(key, val);
    }

    let shard_index = ctx.shard_index.to_string();
    let shard_total = ctx.shard_total.to_string();
    let default_meta = [
        ("x-schedar-execution-id", ctx.execution_id.as_str()),
        ("x-schedar-task-instance-id", ctx.task_instance_id.as_str()),
        ("x-schedar-attempt-id", ctx.attempt_id.as_str()),
        ("x-schedar-shard-index", shard_index.as_str()),
        ("x-schedar-shard-total", shard_total.as_str()),
        ("x-schedar-task-role", ctx.task_role.as_str()),
    ];
    for (name, val_str) in default_meta {
        if let Ok(key) = MetadataKey::from_bytes(name.as_bytes()) {
            if !meta.contains_key(&key) {
                if let Ok(val) = MetadataValue::try_from(val_str) {
                    meta.insert(key, val);
                }
            }
        }
    }
    if !ctx.traceparent.is_empty() {
        if let Ok(key) = MetadataKey::from_bytes(b"traceparent") {
            if !meta.contains_key(&key) {
                if let Ok(val) = MetadataValue::try_from(ctx.traceparent.as_str()) {
                    meta.insert(key, val);
                }
            }
        }
    }

    ctx.log_handle
        .write_system(&format!("[schedar] gRPC {} {}\n", config.endpoint, path));

    let mut client = Grpc::new(channel);
    if let Err(err) = client.ready().await {
        let msg = ctx.log_handle.redact_str(&err.to_string());
        ctx.log_handle
            .write_system(&format!("[schedar] gRPC channel not ready: {msg}\n"));
        return ExecutionResult::failed(None, "GRPC_NOT_READY", msg, String::new());
    }

    let timeout_fut = async {
        if ctx.timeout_ms > 0 {
            tokio::time::sleep(Duration::from_millis(ctx.timeout_ms as u64)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(timeout_fut);

    let response = tokio::select! {
        _ = ctx.cancel_token.cancelled() => {
            ctx.log_handle.write_system("[schedar] gRPC request canceled\n");
            return ExecutionResult::canceled("gRPC request canceled");
        }
        _ = &mut timeout_fut => {
            ctx.log_handle.write_system(&format!("[schedar] gRPC request timed out after {}ms\n", ctx.timeout_ms));
            return ExecutionResult::timed_out(format!("gRPC request timed out after {}ms", ctx.timeout_ms));
        }
        res = client.unary(request, path, RawBytesCodec) => res,
    };

    match response {
        Ok(resp) => {
            let bytes = resp.into_inner();
            let output_val = if config.codec.eq_ignore_ascii_case("health") {
                match decode_health_response(&bytes) {
                    Ok((status_name, status_num)) => {
                        let out = serde_json::json!({
                            "grpc_status": "OK",
                            "health_status": status_name,
                            "health_code": status_num,
                        });
                        if status_name != "SERVING" {
                            let s = out.to_string();
                            ctx.log_handle
                                .write_system(&format!("[schedar] gRPC health: {status_name}\n"));
                            return ExecutionResult::failed(
                                Some(status_num as i32),
                                "GRPC_NOT_SERVING",
                                format!("gRPC health status is {status_name}"),
                                s,
                            );
                        }
                        out
                    }
                    Err(err) => {
                        return ExecutionResult::failed(
                            None,
                            "GRPC_DECODE_ERROR",
                            err,
                            String::new(),
                        );
                    }
                }
            } else if let Ok(text) = std::str::from_utf8(&bytes) {
                let redacted = ctx.log_handle.redact_str(text);
                if let Ok(json_val) = serde_json::from_str::<Value>(&redacted) {
                    serde_json::json!({ "grpc_status": "OK", "body": json_val })
                } else {
                    serde_json::json!({ "grpc_status": "OK", "body": redacted })
                }
            } else {
                serde_json::json!({
                    "grpc_status": "OK",
                    "body_base64": BASE64_STANDARD.encode(&bytes)
                })
            };

            let output_str = output_val.to_string();
            ctx.log_handle.write(
                schedar_proto::v1::LogStream::Stdout,
                format!("{output_str}\n").as_bytes(),
            );
            ExecutionResult::succeeded(Some(0), output_str)
        }
        Err(status) => {
            let code_name = format!("{:?}", status.code());
            let code_num = status.code() as i32;
            let msg = ctx.log_handle.redact_str(status.message());
            ctx.log_handle.write_system(&format!(
                "[schedar] gRPC error {code_name} ({code_num}): {msg}\n"
            ));
            if status.code() == tonic::Code::DeadlineExceeded {
                ExecutionResult::timed_out(format!("gRPC deadline exceeded: {msg}"))
            } else {
                ExecutionResult::failed(
                    Some(code_num),
                    format!("GRPC_{}", code_name.to_ascii_uppercase()),
                    &msg,
                    serde_json::json!({ "grpc_status": code_name, "message": msg }).to_string(),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn make_ctx(config: Value) -> ExecutorContext {
        let (tx, _rx) = mpsc::channel(32);
        let log_handle = AttemptLogHandle::new(
            "grpc-att".to_string(),
            SecretRedactor::from_values(std::iter::empty()),
            LogBufferConfig::new(64 * 1024),
            tx,
        );
        ExecutorContext {
            task_instance_id: "ti-grpc".to_string(),
            execution_id: "ex-grpc".to_string(),
            attempt_id: "grpc-att".to_string(),
            attempt_no: 1,
            namespace: "default".to_string(),
            node_key: "grpc".to_string(),
            task_role: "normal".to_string(),
            shard_index: 0,
            shard_total: 1,
            idempotency_key: "ti-grpc:1".to_string(),
            params_json: "{}".to_string(),
            executor_config_json: config.to_string(),
            resolved_secrets: HashMap::new(),
            timeout_ms: 5_000,
            traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string(),
            cancel_token: CancellationToken::new(),
            cancel_grace_period_ms: Arc::new(AtomicU32::new(1_000)),
            spawn_client: None,
            progress_reporter: None,
            log_handle,
        }
    }

    #[test]
    fn health_request_and_response_wire_roundtrip() {
        let encoded = encode_health_request("schedar.worker.v1.WorkerService");
        assert_eq!(encoded[0], 0x0a);
        let (name, code) = decode_health_response(&[0x08, 0x01]).unwrap();
        assert_eq!(name, "SERVING");
        assert_eq!(code, 1);
        let (name2, code2) = decode_health_response(&[0x08, 0x02]).unwrap();
        assert_eq!(name2, "NOT_SERVING");
        assert_eq!(code2, 2);
    }

    #[test]
    fn resolve_path_validation() {
        assert_eq!(
            resolve_path("pkg.Svc", "Run").unwrap().as_str(),
            "/pkg.Svc/Run"
        );
        assert_eq!(
            resolve_path("", "/pkg.Svc/Run").unwrap().as_str(),
            "/pkg.Svc/Run"
        );
        assert!(resolve_path("", "Run").is_err());
        assert!(resolve_path("pkg.Svc", "").is_err());
    }

    #[tokio::test]
    async fn live_unary_grpc_json_echo_against_tonic_server() {
        use std::task::{Context, Poll};
        use tonic::server::UnaryService;
        use tonic::transport::Server as TonicServer;

        #[derive(Clone)]
        struct EchoSvc;

        impl tower::Service<http::Request<tonic::body::BoxBody>> for EchoSvc {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
            >;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
                struct EchoUnary;
                impl UnaryService<Vec<u8>> for EchoUnary {
                    type Response = Vec<u8>;
                    type Future = std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<tonic::Response<Vec<u8>>, Status>,
                                > + Send,
                        >,
                    >;
                    fn call(&mut self, req: Request<Vec<u8>>) -> Self::Future {
                        let role = req
                            .metadata()
                            .get("x-schedar-task-role")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let input: Value =
                            serde_json::from_slice(req.get_ref()).unwrap_or(Value::Null);
                        let resp_bytes = serde_json::to_vec(&serde_json::json!({
                            "echo": input,
                            "role": role,
                        }))
                        .unwrap();
                        Box::pin(async move { Ok(tonic::Response::new(resp_bytes)) })
                    }
                }
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(RawBytesCodec);
                    Ok(grpc.unary(EchoUnary, req).await)
                })
            }
        }

        impl tonic::server::NamedService for EchoSvc {
            const NAME: &'static str = "schedar.test.Echo";
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let server = tokio::spawn(async move {
            let _ = TonicServer::builder()
                .add_service(EchoSvc)
                .serve_with_incoming(incoming)
                .await;
        });

        let ctx = make_ctx(serde_json::json!({
            "endpoint": format!("http://{addr}"),
            "service": "schedar.test.Echo",
            "method": "Ping",
            "codec": "json",
            "payload": { "hello": "grpc" }
        }));

        let res = execute(&ctx).await;
        server.abort();
        assert_eq!(
            res.status,
            schedar_proto::v1::TaskTerminalStatus::Succeeded,
            "{res:?}"
        );
        let parsed: Value = serde_json::from_str(&res.output_json).unwrap();
        assert_eq!(parsed["grpc_status"], "OK");
        assert_eq!(parsed["body"]["echo"]["hello"], "grpc");
        assert_eq!(parsed["body"]["role"], "normal");
    }
}
