//! Lightweight OTLP/HTTP JSON trace exporter built as a `tracing_subscriber::Layer`.

use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use ring::rand::{SecureRandom, SystemRandom};
use schedar_core::parse_traceparent;
use serde::Serialize;
use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

/// Initializes the global `tracing` subscriber with optional OTLP/HTTP trace export.
pub fn init_tracing(log_level: &str, otlp_endpoint: Option<String>, otlp_service_name: String) {
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(log_level))
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer().with_target(true);

    if let Some(ep) = otlp_endpoint.filter(|s| !s.trim().is_empty()) {
        let otlp_layer = OtlpTraceLayer::spawn(OtlpConfig {
            endpoint: ep,
            service_name: otlp_service_name,
        });
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .with(otlp_layer)
            .try_init();
    } else {
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .try_init();
    }
}

const CHANNEL_CAPACITY: usize = 4096;
const FLUSH_BATCH_SIZE: usize = 64;
const FLUSH_INTERVAL: Duration = Duration::from_secs(2);

/// Configuration for exporting spans over OTLP/HTTP JSON (`/v1/traces`).
#[derive(Debug, Clone)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub service_name: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpExportRequest {
    resource_spans: Vec<OtlpResourceSpans>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpResourceSpans {
    resource: OtlpResource,
    scope_spans: Vec<OtlpScopeSpans>,
}

#[derive(Debug, Clone, Serialize)]
struct OtlpResource {
    attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Clone, Serialize)]
struct OtlpScopeSpans {
    scope: OtlpScope,
    spans: Vec<OtlpSpan>,
}

#[derive(Debug, Clone, Serialize)]
struct OtlpScope {
    name: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpSpan {
    trace_id: String,
    span_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_span_id: Option<String>,
    name: String,
    kind: u32,
    start_time_unix_nano: String,
    end_time_unix_nano: String,
    attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Clone, Serialize)]
struct OtlpKeyValue {
    key: String,
    value: OtlpAnyValue,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpAnyValue {
    string_value: String,
}

struct SpanData {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    start_ns: u128,
    attributes: Vec<OtlpKeyValue>,
}

struct FieldCollector {
    traceparent: Option<String>,
    attrs: Vec<OtlpKeyValue>,
}

impl FieldCollector {
    fn new() -> Self {
        Self {
            traceparent: None,
            attrs: Vec::new(),
        }
    }

    fn record_kv(&mut self, field: &Field, value: String) {
        if field.name() == "traceparent" && !value.trim().is_empty() {
            self.traceparent = Some(value.clone());
        }
        self.attrs.push(OtlpKeyValue {
            key: field.name().to_string(),
            value: OtlpAnyValue {
                string_value: value,
            },
        });
    }
}

impl Visit for FieldCollector {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record_kv(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_kv(field, value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_kv(field, value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_kv(field, value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_kv(field, value.to_string());
    }
}

/// `tracing_subscriber::Layer` that serializes closed spans to OTLP/HTTP JSON in the background.
pub struct OtlpTraceLayer {
    tx: mpsc::Sender<OtlpSpan>,
    _runtime_guard: Mutex<()>,
}

impl OtlpTraceLayer {
    /// Creates the layer and spawns its background HTTP batch exporter on the active Tokio runtime.
    pub fn spawn(config: OtlpConfig) -> Self {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let url = normalize_traces_url(&config.endpoint);
        let service_name = if config.service_name.trim().is_empty() {
            "schedar".to_string()
        } else {
            config.service_name
        };

        tokio::spawn(run_exporter_loop(url, service_name, rx));
        Self {
            tx,
            _runtime_guard: Mutex::new(()),
        }
    }
}

fn normalize_traces_url(endpoint: &str) -> String {
    let trimmed = endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/traces") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1/traces")
    }
}

fn now_unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

fn random_hex<const N: usize>() -> String {
    let mut buf = [0u8; N];
    let rng = SystemRandom::new();
    let _ = rng.fill(&mut buf);
    if buf.iter().all(|&b| b == 0) {
        buf[N - 1] = 1;
    }
    hex::encode(buf)
}

impl<S> Layer<S> for OtlpTraceLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut collector = FieldCollector::new();
        attrs.record(&mut collector);

        let (trace_id, parent_span_id) =
            match collector.traceparent.as_deref().and_then(parse_traceparent) {
                Some(tc) => (tc.trace_id_hex(), Some(tc.span_id_hex())),
                None => match span.parent().and_then(|p| {
                    p.extensions()
                        .get::<SpanData>()
                        .map(|d| (d.trace_id.clone(), d.span_id.clone()))
                }) {
                    Some((tid, pid)) => (tid, Some(pid)),
                    None => (random_hex::<16>(), None),
                },
            };

        let mut attrs_out = collector.attrs;
        attrs_out.push(OtlpKeyValue {
            key: "code.namespace".to_string(),
            value: OtlpAnyValue {
                string_value: span.metadata().target().to_string(),
            },
        });

        span.extensions_mut().insert(SpanData {
            trace_id,
            span_id: random_hex::<8>(),
            parent_span_id,
            start_ns: now_unix_nanos(),
            attributes: attrs_out,
        });
    }

    fn on_event(&self, _event: &Event<'_>, _ctx: Context<'_, S>) {}

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(data) = span.extensions_mut().remove::<SpanData>() else {
            return;
        };
        let end_ns = now_unix_nanos().max(data.start_ns);
        let otlp = OtlpSpan {
            trace_id: data.trace_id,
            span_id: data.span_id,
            parent_span_id: data.parent_span_id,
            name: span.name().to_string(),
            kind: 1, // SPAN_KIND_INTERNAL
            start_time_unix_nano: data.start_ns.to_string(),
            end_time_unix_nano: end_ns.to_string(),
            attributes: data.attributes,
        };
        if self.tx.try_send(otlp).is_err() {
            metrics::counter!("schedar_otlp_dropped_spans_total").increment(1);
        }
    }
}

async fn run_exporter_loop(url: String, service_name: String, mut rx: mpsc::Receiver<OtlpSpan>) {
    let client = match Client::builder().timeout(Duration::from_secs(5)).build() {
        Ok(c) => c,
        Err(_) => return,
    };

    let mut buffer = Vec::with_capacity(FLUSH_BATCH_SIZE);
    let mut ticker = tokio::time::interval(FLUSH_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            maybe_span = rx.recv() => {
                match maybe_span {
                    Some(span) => {
                        buffer.push(span);
                        if buffer.len() >= FLUSH_BATCH_SIZE {
                            flush_batch(&client, &url, &service_name, &mut buffer).await;
                        }
                    }
                    None => {
                        if !buffer.is_empty() {
                            flush_batch(&client, &url, &service_name, &mut buffer).await;
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !buffer.is_empty() {
                    flush_batch(&client, &url, &service_name, &mut buffer).await;
                }
            }
        }
    }
}

async fn flush_batch(client: &Client, url: &str, service_name: &str, buffer: &mut Vec<OtlpSpan>) {
    let spans = std::mem::take(buffer);
    let count = spans.len() as u64;
    let payload = OtlpExportRequest {
        resource_spans: vec![OtlpResourceSpans {
            resource: OtlpResource {
                attributes: vec![OtlpKeyValue {
                    key: "service.name".to_string(),
                    value: OtlpAnyValue {
                        string_value: service_name.to_string(),
                    },
                }],
            },
            scope_spans: vec![OtlpScopeSpans {
                scope: OtlpScope {
                    name: "schedar".to_string(),
                },
                spans,
            }],
        }],
    };

    if client.post(url).json(&payload).send().await.is_ok() {
        metrics::counter!("schedar_otlp_exported_spans_total").increment(count);
    } else {
        metrics::counter!("schedar_otlp_dropped_spans_total").increment(count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn normalize_traces_url_appends_path() {
        assert_eq!(
            normalize_traces_url("http://collector:4318"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            normalize_traces_url("http://collector:4318/v1/traces"),
            "http://collector:4318/v1/traces"
        );
    }

    #[tokio::test]
    async fn flush_batch_posts_valid_otlp_json() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(String::new()));
        let seen_c = seen.clone();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = socket.read(&mut buf).await.unwrap();
            *seen_c.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                .await;
        });

        let client = Client::new();
        let mut batch = vec![OtlpSpan {
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_string(),
            span_id: "00f067aa0ba902b7".to_string(),
            parent_span_id: None,
            name: "schedar.dispatch".to_string(),
            kind: 1,
            start_time_unix_nano: "100".to_string(),
            end_time_unix_nano: "200".to_string(),
            attributes: vec![],
        }];
        flush_batch(
            &client,
            &format!("http://{addr}/v1/traces"),
            "schedar-test",
            &mut batch,
        )
        .await;
        let _ = server.await;
        let body = seen.lock().unwrap().clone();
        assert!(body.contains("resourceSpans"), "body: {body}");
        assert!(body.contains("schedar.dispatch"), "body: {body}");
        assert!(body.contains("schedar-test"), "body: {body}");
    }
}
