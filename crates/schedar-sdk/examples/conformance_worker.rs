//! Standalone Rust SDK conformance worker binary for `tests/sdk-conformance/`.

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use clap::Parser;
use schedar_sdk::{HandlerError, SubtaskSpec, WorkerBuilder};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, env = "SCHEDAR_SERVER", default_value = "http://127.0.0.1:50051")]
    server: String,
    #[arg(long, env = "SCHEDAR_WORKER_KEY", default_value = "conformance-rust")]
    worker_key: String,
    #[arg(long, env = "SCHEDAR_GROUP", default_value = "default")]
    group: String,
    #[arg(long, env = "SCHEDAR_TOKEN", default_value = "")]
    token: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let mut builder = WorkerBuilder::new(args.server, args.worker_key)
        .group(args.group)
        .max_slots(4);
    if !args.token.trim().is_empty() {
        builder = builder.auth_token(args.token);
    }

    let worker = builder
        .register_handler("echo", |ctx| async move {
            let params = ctx.params_json()?;
            let secret = ctx.secret("API_SECRET").unwrap_or("").to_string();
            let secret_b64 = if secret.is_empty() {
                String::new()
            } else {
                STANDARD.encode(secret.as_bytes())
            };
            ctx.log_stdout(&format!("params={params} trace={}", ctx.traceparent()));
            if !secret.is_empty() {
                ctx.log_stdout(&format!("raw_secret={secret} b64_secret={secret_b64}"));
            }
            ctx.log_stdout("echo_trailing_line");
            Ok(json!({
                "echo": params,
                "traceparent": ctx.traceparent(),
                "secret_len": secret.len(),
                "handler": "echo",
            }))
        })
        .register_handler("progress_cancel", |ctx| async move {
            ctx.report_progress(42, "halfway").await?;
            ctx.log_stdout("waiting for cancel");
            ctx.cancelled().await;
            Err(HandlerError::canceled("canceled by test"))
        })
        .register_handler("mr_split", |ctx| async move {
            let specs: Vec<SubtaskSpec> = [1, 2, 3]
                .into_iter()
                .enumerate()
                .map(|(i, v)| {
                    SubtaskSpec::new(format!("map_{i}"), json!({ "v": v }))
                        .with_executor_config(json!({ "handler": "mr_map" }))
                })
                .collect();
            // Send the exact same batch_id twice to verify idempotent subtask creation.
            let _ = ctx
                .spawn_subtasks("batch-idempotent", specs.clone())
                .await?;
            let _ = ctx.spawn_subtasks("batch-idempotent", specs).await?;
            Ok(json!({ "spawned": 3 }))
        })
        .register_handler("mr_map", |ctx| async move {
            let params = ctx.params_json()?;
            let v = params.get("v").and_then(Value::as_i64).unwrap_or(0);
            Ok(json!({ "doubled": v * 2 }))
        })
        .register_handler("mr_reduce", |ctx| async move {
            let params = ctx.params_json()?;
            let results = params
                .get("subtask_results")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let total: i64 = results
                .iter()
                .filter_map(|item| {
                    item.get("output")
                        .or_else(|| item.get("output_json"))
                        .and_then(|o| o.get("doubled"))
                        .or_else(|| item.get("doubled"))
                        .and_then(Value::as_i64)
                })
                .sum();
            Ok(json!({ "total": total, "count": results.len() }))
        })
        .register_handler("slow_drain", |ctx| async move {
            ctx.log_stdout("slow_drain_started");
            let _ = ctx.report_progress(10, "working").await;
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            ctx.log_stdout("slow_drain_finished");
            Ok(json!({ "drained_ok": true }))
        })
        .build()?;

    let shutdown = CancellationToken::new();
    let sig_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        sig_shutdown.cancel();
    });

    worker.run(shutdown).await?;
    Ok(())
}
