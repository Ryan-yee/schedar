//! Generated Protobuf/gRPC types for `schedar.worker.v1` and conversions to `schedar-core`.

pub mod schedar {
    pub mod worker {
        pub mod v1 {
            tonic::include_proto!("schedar.worker.v1");
        }
    }
}

pub use schedar::worker::v1;

use schedar_core::{
    CoreError, ExecutorType as CoreExecutorType, LogStream as CoreLogStream,
    TaskAttemptStatus, TaskRole as CoreTaskRole,
};

impl From<CoreTaskRole> for v1::TaskRole {
    fn from(role: CoreTaskRole) -> Self {
        match role {
            CoreTaskRole::Normal => Self::Normal,
            CoreTaskRole::Broadcast => Self::Broadcast,
            CoreTaskRole::Shard => Self::Shard,
            CoreTaskRole::MapRoot => Self::MapRoot,
            CoreTaskRole::MapSubtask => Self::MapSubtask,
            CoreTaskRole::Reduce => Self::Reduce,
        }
    }
}

impl TryFrom<v1::TaskRole> for CoreTaskRole {
    type Error = CoreError;

    fn try_from(role: v1::TaskRole) -> Result<Self, Self::Error> {
        match role {
            v1::TaskRole::Normal => Ok(Self::Normal),
            v1::TaskRole::Broadcast => Ok(Self::Broadcast),
            v1::TaskRole::Shard => Ok(Self::Shard),
            v1::TaskRole::MapRoot => Ok(Self::MapRoot),
            v1::TaskRole::MapSubtask => Ok(Self::MapSubtask),
            v1::TaskRole::Reduce => Ok(Self::Reduce),
            v1::TaskRole::Unspecified => Err(CoreError::InvalidEnumValue {
                kind: "TaskRole",
                value: "TASK_ROLE_UNSPECIFIED".to_string(),
            }),
        }
    }
}

impl From<CoreExecutorType> for v1::ExecutorType {
    fn from(exec: CoreExecutorType) -> Self {
        match exec {
            CoreExecutorType::Shell => Self::Shell,
            CoreExecutorType::Http => Self::Http,
            CoreExecutorType::Grpc => Self::Grpc,
            CoreExecutorType::Docker => Self::Docker,
            CoreExecutorType::K8sJob => Self::K8sJob,
            CoreExecutorType::Sdk => Self::Sdk,
        }
    }
}

impl TryFrom<v1::ExecutorType> for CoreExecutorType {
    type Error = CoreError;

    fn try_from(exec: v1::ExecutorType) -> Result<Self, Self::Error> {
        match exec {
            v1::ExecutorType::Shell => Ok(Self::Shell),
            v1::ExecutorType::Http => Ok(Self::Http),
            v1::ExecutorType::Grpc => Ok(Self::Grpc),
            v1::ExecutorType::Docker => Ok(Self::Docker),
            v1::ExecutorType::K8sJob => Ok(Self::K8sJob),
            v1::ExecutorType::Sdk => Ok(Self::Sdk),
            v1::ExecutorType::Unspecified => Err(CoreError::InvalidEnumValue {
                kind: "ExecutorType",
                value: "EXECUTOR_TYPE_UNSPECIFIED".to_string(),
            }),
        }
    }
}

impl From<CoreLogStream> for v1::LogStream {
    fn from(stream: CoreLogStream) -> Self {
        match stream {
            CoreLogStream::Stdout => Self::Stdout,
            CoreLogStream::Stderr => Self::Stderr,
            CoreLogStream::System => Self::System,
        }
    }
}

impl TryFrom<v1::LogStream> for CoreLogStream {
    type Error = CoreError;

    fn try_from(stream: v1::LogStream) -> Result<Self, Self::Error> {
        match stream {
            v1::LogStream::Stdout => Ok(Self::Stdout),
            v1::LogStream::Stderr => Ok(Self::Stderr),
            v1::LogStream::System => Ok(Self::System),
            v1::LogStream::Unspecified => Err(CoreError::InvalidEnumValue {
                kind: "LogStream",
                value: "LOG_STREAM_UNSPECIFIED".to_string(),
            }),
        }
    }
}

impl TryFrom<v1::TaskTerminalStatus> for TaskAttemptStatus {
    type Error = CoreError;

    fn try_from(status: v1::TaskTerminalStatus) -> Result<Self, Self::Error> {
        match status {
            v1::TaskTerminalStatus::Succeeded => Ok(Self::Succeeded),
            v1::TaskTerminalStatus::Failed => Ok(Self::Failed),
            v1::TaskTerminalStatus::Canceled => Ok(Self::Canceled),
            v1::TaskTerminalStatus::TimedOut => Ok(Self::TimedOut),
            v1::TaskTerminalStatus::Unspecified => Err(CoreError::InvalidEnumValue {
                kind: "TaskTerminalStatus",
                value: "TASK_TERMINAL_STATUS_UNSPECIFIED".to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn proto_message_roundtrip_and_enum_conversion() {
        let exec: v1::ExecutorType = CoreExecutorType::K8sJob.into();
        assert_eq!(CoreExecutorType::try_from(exec).unwrap(), CoreExecutorType::K8sJob);

        let role: v1::TaskRole = CoreTaskRole::MapSubtask.into();
        assert_eq!(CoreTaskRole::try_from(role).unwrap(), CoreTaskRole::MapSubtask);

        let stream: v1::LogStream = CoreLogStream::Stderr.into();
        assert_eq!(CoreLogStream::try_from(stream).unwrap(), CoreLogStream::Stderr);

        assert_eq!(
            TaskAttemptStatus::try_from(v1::TaskTerminalStatus::TimedOut).unwrap(),
            TaskAttemptStatus::TimedOut
        );
        assert!(CoreExecutorType::try_from(v1::ExecutorType::Unspecified).is_err());

        let msg = v1::SchedulerMessage {
            message_id: "msg-1".to_string(),
            timestamp_ms: 1_700_000_000_000,
            payload: Some(v1::scheduler_message::Payload::DispatchTask(
                v1::DispatchTask {
                    task_instance_id: "ti-1".to_string(),
                    execution_id: "ex-1".to_string(),
                    attempt_id: "at-1".to_string(),
                    attempt_no: 1,
                    namespace: "default".to_string(),
                    node_key: "main".to_string(),
                    task_role: v1::TaskRole::Normal as i32,
                    shard_index: 0,
                    shard_total: 1,
                    executor_type: v1::ExecutorType::Shell as i32,
                    executor_config_json: r#"{"command":"echo hi"}"#.to_string(),
                    params_json: "{}".to_string(),
                    resolved_secrets: Default::default(),
                    timeout_ms: 30_000,
                    traceparent: String::new(),
                    idempotency_key: "ti-1:1".to_string(),
                },
            )),
        };

        let bytes = msg.encode_to_vec();
        let decoded = v1::SchedulerMessage::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.message_id, "msg-1");
        assert!(matches!(
            decoded.payload,
            Some(v1::scheduler_message::Payload::DispatchTask(_))
        ));
    }
}
