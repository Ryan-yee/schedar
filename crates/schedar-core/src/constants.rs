//! Default timing, protocol, and logging constants matching `docs/README.md` and RFC-0003.

/// Trigger prefetch window in seconds.
pub const PREFETCH_WINDOW_SECS: i64 = 5;

/// Short-term scheduler claim TTL for due jobs/workflows in seconds.
pub const CLAIM_TTL_SECS: i64 = 15;

/// Timeout waiting for worker `DispatchAck` after pushing `DispatchTask`, in seconds.
pub const DISPATCH_ACK_TIMEOUT_SECS: i64 = 15;

/// Worker heartbeat reporting interval in seconds.
pub const HEARTBEAT_INTERVAL_SECS: i64 = 10;

/// Database lease TTL for `dispatched` / `running` tasks in seconds.
pub const LEASE_TTL_SECS: i64 = 30;

/// Two-stage cancel grace period (`SIGTERM` -> `SIGKILL`) in milliseconds.
pub const CANCEL_GRACE_PERIOD_MS: u32 = 10_000;

/// Default maximum log size per task attempt (10 MiB).
pub const DEFAULT_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Default target log chunk size (16 KiB).
pub const DEFAULT_LOG_CHUNK_BYTES: usize = 16 * 1024;

/// Default maximum log batch flush delay in milliseconds.
pub const DEFAULT_LOG_FLUSH_MS: u64 = 200;

/// Default namespace name created during bootstrap.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Default worker group name.
pub const DEFAULT_WORKER_GROUP: &str = "default";

/// Default protocol version reported during worker registration.
pub const PROTOCOL_VERSION: &str = "1.0";
