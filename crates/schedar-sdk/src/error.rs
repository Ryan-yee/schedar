//! Error types exposed by `schedar-sdk`.

use schedar_worker::WorkerError;
use thiserror::Error;

/// Errors returned while constructing or running an [`crate::SdkWorker`].
#[derive(Debug, Error)]
pub enum SdkError {
    #[error("worker error: {0}")]
    Worker(#[from] WorkerError),

    #[error("invalid handler name: {0}")]
    InvalidHandlerName(String),

    #[error("no handlers registered")]
    NoHandlers,
}

/// Structured error returned by a task handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerError {
    pub code: String,
    pub message: String,
    pub exit_code: Option<i32>,
}

impl HandlerError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            exit_code: None,
        }
    }

    pub fn with_exit_code(mut self, exit_code: i32) -> Self {
        self.exit_code = Some(exit_code);
        self
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("HANDLER_ERROR", message)
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new("INVALID_INPUT", message)
    }

    pub fn canceled(message: impl Into<String>) -> Self {
        Self::new("CANCELED", message)
    }
}

impl std::fmt::Display for HandlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for HandlerError {}

impl From<serde_json::Error> for HandlerError {
    fn from(err: serde_json::Error) -> Self {
        Self::invalid_input(err.to_string())
    }
}

impl From<String> for HandlerError {
    fn from(message: String) -> Self {
        Self::internal(message)
    }
}

impl From<&str> for HandlerError {
    fn from(message: &str) -> Self {
        Self::internal(message)
    }
}
