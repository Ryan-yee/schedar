use thiserror::Error;

/// Errors returned by the Schedar worker runtime and executors.
#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("invalid worker configuration: {0}")]
    InvalidConfig(String),

    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    #[error("gRPC status error: {0}")]
    GrpcStatus(#[from] Box<tonic::Status>),

    #[error("registration rejected by scheduler: {0}")]
    RegistrationRejected(String),

    #[error("http client error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

impl From<tonic::Status> for WorkerError {
    fn from(status: tonic::Status) -> Self {
        Self::GrpcStatus(Box::new(status))
    }
}

#[cfg(test)]
mod tests {
    use super::WorkerError;

    #[test]
    fn worker_error_size_is_under_clippy_limit() {
        assert!(
            std::mem::size_of::<WorkerError>() < 128,
            "WorkerError size {} must be < 128 bytes",
            std::mem::size_of::<WorkerError>()
        );
    }
}
