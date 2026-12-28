//! SDK worker builder, handler registry, and `SdkTaskDispatcher` implementation.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schedar_core::ExecutorType;
use schedar_worker::{
    ExecutionResult, ExecutorContext, SdkTaskDispatcher, WorkerAgent, WorkerConfig, WorkerTlsConfig,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::context::TaskContext;
use crate::error::{HandlerError, SdkError};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
type BoxHandler =
    Arc<dyn Fn(TaskContext) -> BoxFuture<Result<Value, HandlerError>> + Send + Sync + 'static>;

#[derive(Default)]
struct HandlerRegistry {
    handlers: HashMap<String, BoxHandler>,
}

fn extract_handler_name(executor_config_json: &str) -> Result<String, ExecutionResult> {
    let parsed: Value = serde_json::from_str(executor_config_json).map_err(|err| {
        ExecutionResult::failed(
            None,
            "INVALID_CONFIG",
            format!("invalid sdk executor_config_json: {err}"),
            String::new(),
        )
    })?;
    let handler = parsed
        .get("handler")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ExecutionResult::failed(
                None,
                "INVALID_CONFIG",
                "sdk executor_config requires a non-empty 'handler' field",
                String::new(),
            )
        })?;
    Ok(handler.to_string())
}

#[async_trait]
impl SdkTaskDispatcher for HandlerRegistry {
    async fn execute(&self, ctx: &ExecutorContext) -> ExecutionResult {
        let handler_name = match extract_handler_name(&ctx.executor_config_json) {
            Ok(name) => name,
            Err(res) => return res,
        };
        let Some(handler) = self.handlers.get(&handler_name).cloned() else {
            return ExecutionResult::failed(
                None,
                "UNKNOWN_HANDLER",
                format!("handler `{handler_name}` is not registered on this worker"),
                String::new(),
            );
        };

        let task_ctx = TaskContext::from_executor_context(ctx);
        let cancel_token = ctx.cancel_token.clone();
        let timeout_ms = ctx.timeout_ms;

        let timeout_fut = async {
            if timeout_ms > 0 {
                tokio::time::sleep(Duration::from_millis(timeout_ms as u64)).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(timeout_fut);

        let handler_fut = handler(task_ctx);
        tokio::pin!(handler_fut);

        let outcome = tokio::select! {
            res = &mut handler_fut => res,
            _ = cancel_token.cancelled() => {
                // Give the handler a brief moment to return its own canceled/cleanup result.
                match tokio::time::timeout(Duration::from_millis(100), &mut handler_fut).await {
                    Ok(res) => res,
                    Err(_) => {
                        return ExecutionResult::canceled(format!("handler `{handler_name}` canceled"));
                    }
                }
            }
            _ = &mut timeout_fut => {
                cancel_token.cancel();
                return ExecutionResult::timed_out(format!(
                    "handler `{handler_name}` timed out after {timeout_ms}ms"
                ));
            }
        };

        match outcome {
            Ok(value) => match serde_json::to_string(&value) {
                Ok(output_json) => ExecutionResult::succeeded(Some(0), output_json),
                Err(err) => ExecutionResult::failed(
                    None,
                    "OUTPUT_SERIALIZATION_FAILED",
                    format!("failed to serialize handler output: {err}"),
                    String::new(),
                ),
            },
            Err(err) => {
                if err.code == "CANCELED" && ctx.cancel_token.is_cancelled() {
                    ExecutionResult::canceled(err.message)
                } else {
                    ExecutionResult::failed(err.exit_code, err.code, err.message, String::new())
                }
            }
        }
    }
}

/// Builder for configuring and constructing an [`SdkWorker`].
pub struct WorkerBuilder {
    config: WorkerConfig,
    handlers: HashMap<String, BoxHandler>,
}

impl WorkerBuilder {
    pub fn new(server_addr: impl Into<String>, worker_key: impl Into<String>) -> Self {
        let mut config = WorkerConfig::new(server_addr, worker_key);
        config.executors = vec![ExecutorType::Sdk];
        Self {
            config,
            handlers: HashMap::new(),
        }
    }

    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.config.worker_group = group.into();
        self
    }

    pub fn tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.config.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    pub fn max_slots(mut self, max_slots: u32) -> Self {
        self.config.max_slots = max_slots;
        self
    }

    pub fn auth_token(mut self, token: impl Into<String>) -> Self {
        let tok = token.into();
        self.config.auth_token = (!tok.trim().is_empty()).then_some(tok);
        self
    }

    pub fn tls(mut self, tls: WorkerTlsConfig) -> Self {
        self.config.tls = Some(tls);
        self
    }

    pub fn shutdown_grace_period_ms(mut self, ms: u64) -> Self {
        self.config.shutdown_grace_period_ms = ms;
        self
    }

    pub fn cancel_grace_period_ms(mut self, ms: u32) -> Self {
        self.config.cancel_grace_period_ms = ms;
        self
    }

    /// Registers an async handler receiving [`TaskContext`] and returning a JSON value.
    pub fn register_handler<F, Fut>(mut self, name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.handlers.insert(
            name.into(),
            Arc::new(move |ctx| {
                let h = handler.clone();
                Box::pin(async move { h(ctx).await })
            }),
        );
        self
    }

    /// Registers a strongly typed async handler deserializing `P` from `params_json`
    /// and serializing `R` to `output_json`.
    pub fn register_typed_handler<P, R, F, Fut>(self, name: impl Into<String>, handler: F) -> Self
    where
        P: DeserializeOwned + Send + 'static,
        R: Serialize + Send + 'static,
        F: Fn(TaskContext, P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.register_handler(name, move |ctx| {
            let h = handler.clone();
            async move {
                let params: P = ctx.params()?;
                let result = h(ctx, params).await?;
                serde_json::to_value(result).map_err(HandlerError::from)
            }
        })
    }

    pub fn build(mut self) -> Result<SdkWorker, SdkError> {
        if self.handlers.is_empty() {
            return Err(SdkError::NoHandlers);
        }
        let mut handler_names: Vec<String> = Vec::with_capacity(self.handlers.len());
        for name in self.handlers.keys() {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err(SdkError::InvalidHandlerName(
                    "handler name cannot be empty".to_string(),
                ));
            }
            handler_names.push(format!("handler:{trimmed}"));
        }
        handler_names.sort();

        self.config.executors = vec![ExecutorType::Sdk];
        self.config.extra_capabilities = handler_names;

        let registry = Arc::new(HandlerRegistry {
            handlers: self.handlers,
        });
        #[cfg(test)]
        let test_dispatcher: Arc<dyn SdkTaskDispatcher> = registry.clone();
        let agent = WorkerAgent::new(self.config)?.with_sdk_dispatcher(registry);
        Ok(SdkWorker {
            agent,
            #[cfg(test)]
            test_dispatcher,
        })
    }
}

/// Running SDK worker connected to a Schedar scheduler over bidirectional gRPC.
pub struct SdkWorker {
    agent: WorkerAgent,
    #[cfg(test)]
    test_dispatcher: Arc<dyn SdkTaskDispatcher>,
}

impl SdkWorker {
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), SdkError> {
        self.agent.run(shutdown).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn agent_dispatcher_for_test(&self) -> Arc<dyn SdkTaskDispatcher> {
        self.test_dispatcher.clone()
    }
}
