use thiserror::Error;

/// Errors returned by core domain validation and scheduling helpers.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid enum value for {kind}: {value}")]
    InvalidEnumValue { kind: &'static str, value: String },

    #[error("invalid state transition for {entity}: {from} -> {to}")]
    InvalidStateTransition {
        entity: &'static str,
        from: &'static str,
        to: &'static str,
    },

    #[error("invalid cron expression `{expr}`: {reason}")]
    InvalidCron { expr: String, reason: String },

    #[error("invalid timezone `{timezone}`")]
    InvalidTimezone { timezone: String },

    #[error("schedule configuration error: {0}")]
    InvalidSchedule(String),

    #[error("no next fire time found for cron expression `{expr}` in timezone `{timezone}`")]
    NoNextFireTime { expr: String, timezone: String },

    #[error("crypto error: {0}")]
    Crypto(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}
