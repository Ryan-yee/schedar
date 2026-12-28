//! Lightweight Rust worker SDK for registering and running Schedar `sdk` handlers.

pub mod context;
pub mod error;
pub mod worker;

pub use context::{SubtaskSpec, TaskContext};
pub use error::{HandlerError, SdkError};
pub use schedar_worker::WorkerTlsConfig;
pub use worker::{SdkWorker, WorkerBuilder};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;
    use std::time::Duration;

    use schedar_proto::v1;
    use schedar_worker::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use schedar_worker::ExecutorContext;
    use serde::{Deserialize, Serialize};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    #[derive(Debug, Deserialize)]
    struct AddParams {
        a: i64,
        b: i64,
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct AddOutput {
        sum: i64,
    }

    fn make_ctx(handler: &str, params_json: &str, timeout_ms: i64) -> ExecutorContext {
        let (tx, _rx) = mpsc::channel::<v1::LogBatch>(16);
        let log_handle = AttemptLogHandle::new(
            "att-1".to_string(),
            SecretRedactor::from_secrets(&HashMap::<String, String>::new()),
            LogBufferConfig::new(64 * 1024),
            tx,
        );
        ExecutorContext {
            task_instance_id: "ti-1".to_string(),
            execution_id: "ex-1".to_string(),
            attempt_id: "att-1".to_string(),
            attempt_no: 1,
            namespace: "default".to_string(),
            node_key: "node".to_string(),
            task_role: "normal".to_string(),
            shard_index: 0,
            shard_total: 1,
            idempotency_key: "ti-1:1".to_string(),
            params_json: params_json.to_string(),
            executor_config_json: serde_json::json!({ "handler": handler }).to_string(),
            resolved_secrets: HashMap::new(),
            timeout_ms,
            traceparent: String::new(),
            cancel_token: CancellationToken::new(),
            cancel_grace_period_ms: Arc::new(AtomicU32::new(1000)),
            spawn_client: None,
            progress_reporter: None,
            log_handle,
        }
    }

    #[tokio::test]
    async fn typed_handler_and_unknown_handler_dispatch() {
        let worker = WorkerBuilder::new("http://127.0.0.1:50051", "w-test")
            .register_typed_handler("math.add", |_ctx, p: AddParams| async move {
                Ok(AddOutput { sum: p.a + p.b })
            })
            .register_handler("fail_me", |_ctx| async move {
                Err(HandlerError::new("BOOM", "something broke").with_exit_code(7))
            })
            .build()
            .expect("build worker");

        let disp = worker.agent_dispatcher_for_test();
        let res = disp
            .execute(&make_ctx("math.add", r#"{"a":19,"b":23}"#, 5_000))
            .await;
        assert_eq!(res.status, v1::TaskTerminalStatus::Succeeded);
        let parsed: AddOutput = serde_json::from_str(&res.output_json).unwrap();
        assert_eq!(parsed, AddOutput { sum: 42 });

        let missing = disp.execute(&make_ctx("nope", "{}", 5_000)).await;
        assert_eq!(missing.status, v1::TaskTerminalStatus::Failed);
        assert_eq!(missing.error_code, "UNKNOWN_HANDLER");

        let failed = disp.execute(&make_ctx("fail_me", "{}", 5_000)).await;
        assert_eq!(failed.status, v1::TaskTerminalStatus::Failed);
        assert_eq!(failed.error_code, "BOOM");
        assert_eq!(failed.exit_code, Some(7));
    }

    #[tokio::test]
    async fn handler_timeout_and_cancellation() {
        let worker = WorkerBuilder::new("http://127.0.0.1:50051", "w-timeout")
            .register_handler("sleepy", |ctx| async move {
                ctx.cancelled().await;
                Err(HandlerError::canceled("stopped"))
            })
            .build()
            .expect("build worker");

        let disp = worker.agent_dispatcher_for_test();

        let timeout_res = disp.execute(&make_ctx("sleepy", "{}", 50)).await;
        assert_eq!(timeout_res.status, v1::TaskTerminalStatus::TimedOut);

        let ctx = make_ctx("sleepy", "{}", 5_000);
        let cancel = ctx.cancel_token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            cancel.cancel();
        });
        let cancel_res = disp.execute(&ctx).await;
        assert_eq!(cancel_res.status, v1::TaskTerminalStatus::Canceled);
    }
}
