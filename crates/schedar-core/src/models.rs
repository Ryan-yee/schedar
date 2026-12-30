use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::error::CoreError;

macro_rules! string_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $( $variant:ident => $str_val:literal ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $( $variant, )+
        }

        impl $name {
            pub const fn as_str(&self) -> &'static str {
                match self {
                    $( Self::$variant => $str_val, )+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = CoreError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $( $str_val => Ok(Self::$variant), )+
                    other => Err(CoreError::InvalidEnumValue {
                        kind: stringify!($name),
                        value: other.to_string(),
                    }),
                }
            }
        }
    };
}

string_enum! {
    /// Target entity kind referenced by an execution.
    pub enum TargetKind {
        Job => "job",
        Workflow => "workflow",
    }
}

string_enum! {
    /// How an execution was initiated.
    pub enum TriggerKind {
        Schedule => "schedule",
        Manual => "manual",
        Backfill => "backfill",
        Api => "api",
        Rerun => "rerun",
    }
}

string_enum! {
    /// Scheduling mode for a job or workflow.
    pub enum ScheduleKind {
        Cron => "cron",
        Once => "once",
        None => "none",
    }
}

string_enum! {
    /// Behavior when a scheduled fire time is missed beyond `misfire_grace_ms`.
    pub enum MisfirePolicy {
        Ignore => "ignore",
        FireOnce => "fire_once",
        FireAll => "fire_all",
    }
}

string_enum! {
    /// Behavior when an execution is triggered while another is still active.
    pub enum ConcurrencyPolicy {
        Allow => "allow",
        Forbid => "forbid",
        Replace => "replace",
        Queue => "queue",
    }
}

string_enum! {
    /// Task fan-out / dispatch mode.
    pub enum DispatchMode {
        Normal => "normal",
        Broadcast => "broadcast",
        Shard => "shard",
        MapReduce => "map_reduce",
    }
}

string_enum! {
    /// Role of a concrete `TaskInstance` within an execution.
    pub enum TaskRole {
        Normal => "normal",
        Broadcast => "broadcast",
        Shard => "shard",
        MapRoot => "map_root",
        MapSubtask => "map_subtask",
        Reduce => "reduce",
    }
}

string_enum! {
    /// Executor backend used to run a task instance.
    pub enum ExecutorType {
        Shell => "shell",
        Http => "http",
        Grpc => "grpc",
        Docker => "docker",
        K8sJob => "k8s_job",
        Sdk => "sdk",
    }
}

string_enum! {
    /// Lifecycle state of an `Execution`.
    pub enum ExecutionStatus {
        Pending => "pending",
        Running => "running",
        Canceling => "canceling",
        Succeeded => "succeeded",
        Failed => "failed",
        Canceled => "canceled",
        TimedOut => "timed_out",
        Skipped => "skipped",
    }
}

string_enum! {
    /// Lifecycle state of a `TaskInstance`.
    pub enum TaskInstanceStatus {
        Blocked => "blocked",
        Ready => "ready",
        Dispatched => "dispatched",
        Running => "running",
        RetryWait => "retry_wait",
        Succeeded => "succeeded",
        Failed => "failed",
        Canceled => "canceled",
        TimedOut => "timed_out",
        Skipped => "skipped",
    }
}

string_enum! {
    /// Lifecycle state of a `TaskAttempt`.
    pub enum TaskAttemptStatus {
        Dispatched => "dispatched",
        Running => "running",
        Succeeded => "succeeded",
        Failed => "failed",
        TimedOut => "timed_out",
        Canceled => "canceled",
        Lost => "lost",
    }
}

string_enum! {
    /// Health / availability status of a Worker or Scheduler node.
    pub enum WorkerStatus {
        Online => "online",
        Draining => "draining",
        Offline => "offline",
    }
}

string_enum! {
    /// Log output stream kind.
    pub enum LogStream {
        Stdout => "stdout",
        Stderr => "stderr",
        System => "system",
    }
}

/// Logical isolation boundary for jobs, workflows, executions, and secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Namespace {
    pub id: Uuid,
    pub name: String,
    pub description: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Single-task job definition corresponding to the `jobs` table.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Job {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub enabled: bool,

    // Schedule configuration
    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub run_at: Option<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,

    // Execution and routing configuration
    pub executor_type: ExecutorType,
    pub executor_config: serde_json::Value,
    pub default_params: serde_json::Value,
    pub secret_refs: Vec<String>,
    pub dispatch_mode: DispatchMode,
    pub shard_total: i32,
    pub target_group: String,
    pub target_tags: Vec<String>,
    pub priority: i32,
    pub timeout_ms: i64,
    pub max_attempts: i32,
    pub retry_backoff_ms: i64,
    pub retry_backoff_factor: f64,
    pub retry_max_backoff_ms: i64,

    // Trigger prefetch claim lease
    pub claim_owner: Option<String>,
    pub claim_until: Option<DateTime<Utc>>,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// DAG workflow definition corresponding to the `workflows` table.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Workflow {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub enabled: bool,
    pub active_version: i32,

    // Schedule configuration
    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub run_at: Option<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,

    // Trigger prefetch claim lease
    pub claim_owner: Option<String>,
    pub claim_until: Option<DateTime<Utc>>,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Immutable version snapshot of a workflow DAG corresponding to `workflow_versions`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WorkflowVersion {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub version: i32,
    pub dag_json: serde_json::Value,
    pub checksum: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

/// Unified execution instance for both jobs and workflows.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Execution {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub workflow_version: Option<i32>,
    pub parent_execution_id: Option<Uuid>,
    #[serde(default)]
    pub backfill_id: Option<Uuid>,
    pub trigger_kind: TriggerKind,
    pub scheduled_time: Option<DateTime<Utc>>,
    pub status: ExecutionStatus,
    pub params_json: serde_json::Value,
    pub context_json: serde_json::Value,
    pub timeout_ms: Option<i64>,
    pub traceparent: Option<String>,
    pub error_message: Option<String>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Concrete schedulable task instance inside an execution.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TaskInstance {
    pub id: Uuid,
    pub execution_id: Uuid,
    pub namespace_id: Uuid,
    pub node_key: String,
    pub parent_task_id: Option<Uuid>,
    pub spawn_batch_id: Option<String>,

    pub task_role: TaskRole,
    pub shard_index: i32,
    pub shard_total: i32,
    pub pinned_worker_id: Option<Uuid>,

    pub executor_type: ExecutorType,
    pub executor_config: serde_json::Value,
    pub params_json: serde_json::Value,
    pub secret_refs: Vec<String>,
    pub target_group: String,
    pub target_tags: Vec<String>,
    pub priority: i32,
    pub timeout_ms: i64,

    pub status: TaskInstanceStatus,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub retry_backoff_ms: i64,
    pub retry_backoff_factor: f64,
    pub retry_max_backoff_ms: i64,

    pub current_attempt_id: Option<Uuid>,
    pub leased_worker_id: Option<Uuid>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub ready_at: DateTime<Utc>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub output_json: Option<serde_json::Value>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    #[serde(default)]
    pub progress_percent: i32,
    #[serde(default)]
    pub progress_message: String,
    #[serde(default)]
    pub reused_from_attempt_id: Option<Uuid>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Individual dispatch/execution attempt of a `TaskInstance`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TaskAttempt {
    pub id: Uuid,
    pub task_instance_id: Uuid,
    pub execution_id: Uuid,
    pub attempt_no: i32,
    pub worker_id: Option<Uuid>,
    pub scheduler_id: String,
    pub status: TaskAttemptStatus,
    pub exit_code: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub output_json: Option<serde_json::Value>,
    pub metrics_json: Option<serde_json::Value>,
    pub log_uri: Option<String>,
    pub log_bytes: i64,
    pub log_truncated: bool,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub dispatched_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// Persisted chunk of task attempt output logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TaskLogChunk {
    pub attempt_id: Uuid,
    pub seq: i64,
    pub stream: LogStream,
    pub data: Vec<u8>,
    pub ts: DateTime<Utc>,
}

/// Registered worker/agent node.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Worker {
    pub id: Uuid,
    pub worker_key: String,
    pub worker_group: String,
    pub hostname: String,
    pub ip_addr: String,
    pub tags: Vec<String>,
    pub executors: Vec<ExecutorType>,
    pub capabilities: Vec<String>,
    pub version: String,
    pub max_slots: i32,
    pub used_slots: i32,
    pub status: WorkerStatus,
    pub connected_scheduler: Option<String>,
    pub last_heartbeat_at: DateTime<Utc>,
    pub metrics_json: serde_json::Value,
    pub registered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Registered scheduler control-plane node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SchedulerNode {
    pub id: String,
    pub advertise_addr: String,
    pub status: WorkerStatus,
    pub version: String,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
}

/// Aggregate cluster statistics for dashboard and status APIs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ClusterStats {
    pub total_jobs: i64,
    pub enabled_jobs: i64,
    pub pending_executions: i64,
    pub running_executions: i64,
    pub ready_tasks: i64,
    pub running_tasks: i64,
    pub retry_wait_tasks: i64,
    pub online_workers: i64,
    pub draining_workers: i64,
    pub total_worker_slots: i64,
    pub used_worker_slots: i64,
    pub online_schedulers: i64,
}

/// Control-plane RBAC role ordered from least to most privileged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Viewer,
    Operator,
    Admin,
}

impl Role {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }

    pub const fn rank(&self) -> u8 {
        match self {
            Self::Viewer => 1,
            Self::Operator => 2,
            Self::Admin => 3,
        }
    }

    /// Returns `true` if this role satisfies `required`.
    pub const fn allows(&self, required: Self) -> bool {
        self.rank() >= required.rank()
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Role {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "viewer" => Ok(Self::Viewer),
            "operator" => Ok(Self::Operator),
            "admin" => Ok(Self::Admin),
            other => Err(CoreError::InvalidEnumValue {
                kind: "role",
                value: other.to_string(),
            }),
        }
    }
}

/// Public metadata for a stored secret (never includes plaintext or ciphertext).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SecretMetadata {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub key_version: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Full encrypted secret record fetched internally by the dispatcher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretRecord {
    pub metadata: SecretMetadata,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

/// Normalizes a list of namespace scopes into a sorted, deduplicated list.
/// Empty input or presence of `"*"` yields an empty `Vec` representing global (all namespaces).
pub fn normalize_namespace_scopes(raw: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for item in raw {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "*" {
            return Vec::new();
        }
        if !out.iter().any(|existing: &String| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out.sort();
    out
}

/// Control-plane API key metadata (raw token and SHA-256 hash are never returned).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ApiKey {
    pub id: Uuid,
    pub name: String,
    pub key_prefix: String,
    pub role: Role,
    /// Empty means global access to all namespaces; non-empty restricts access to listed names.
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub enabled: bool,
    pub created_by: String,
    pub last_used_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

/// Immutable governance audit log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AuditLog {
    pub id: Uuid,
    pub namespace_id: Option<Uuid>,
    pub actor: String,
    pub role: Role,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub detail_json: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

string_enum! {
    /// Supported outbound alert notification channel templates.
    pub enum AlertChannelKind {
        Webhook => "webhook",
        Feishu => "feishu",
        Slack => "slack",
        Dingtalk => "dingtalk",
    }
}

string_enum! {
    /// Execution lifecycle events that can trigger alert notifications.
    pub enum AlertEventKind {
        ExecutionFailed => "execution_failed",
        ExecutionTimedOut => "execution_timed_out",
        RetryExhausted => "retry_exhausted",
    }
}

string_enum! {
    /// Outbox delivery lifecycle state for an alert notification.
    pub enum AlertDeliveryStatus {
        Pending => "pending",
        Delivering => "delivering",
        Succeeded => "succeeded",
        Failed => "failed",
    }
}

/// Configured alert notification destination scoped to a namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AlertChannel {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub kind: AlertChannelKind,
    pub enabled: bool,
    pub events: Vec<AlertEventKind>,
    pub config_json: serde_json::Value,
    pub max_retries: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Persisted transactional outbox entry tracking delivery of a single alert notification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AlertDelivery {
    pub id: Uuid,
    pub channel_id: Uuid,
    pub namespace_id: Uuid,
    pub event_kind: AlertEventKind,
    pub execution_id: Uuid,
    pub task_instance_id: Option<Uuid>,
    pub payload_json: serde_json::Value,
    pub status: AlertDeliveryStatus,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub next_attempt_at: DateTime<Utc>,
    pub last_http_status: Option<i32>,
    pub last_error: Option<String>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

string_enum! {
    /// Execution ordering for backfill slot firing.
    pub enum BackfillOrder {
        Asc => "asc",
        Desc => "desc",
    }
}

string_enum! {
    /// Lifecycle state of a batch `Backfill`.
    pub enum BackfillStatus {
        Pending => "pending",
        Running => "running",
        Completed => "completed",
        Canceled => "canceled",
        Failed => "failed",
    }
}

string_enum! {
    /// Upstream terminal status matcher for a cross-workflow event trigger.
    pub enum WorkflowTriggerStatus {
        Succeeded => "succeeded",
        Failed => "failed",
        Any => "any",
    }
}

string_enum! {
    /// Selection strategy when rerunning a finished execution.
    pub enum RerunMode {
        FromFailed => "from_failed",
        FromNodes => "from_nodes",
    }
}

/// Batch backfill job expanding a cron schedule across a historical time window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Backfill {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    pub order_dir: BackfillOrder,
    pub max_active_runs: i32,
    pub reprocess_existing: bool,
    pub params_override: serde_json::Value,
    pub status: BackfillStatus,
    pub total_slots: i32,
    pub next_slot_index: i32,
    pub slots: Vec<DateTime<Utc>>,
    pub completed_slots: i32,
    pub failed_slots: i32,
    pub skipped_slots: i32,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// Public metadata for an inbound webhook trigger (raw token and signing secret are never returned).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WebhookTrigger {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub token_prefix: String,
    pub has_signing_secret: bool,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Cross-workflow trigger firing a target workflow when a source job/workflow finishes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkflowTrigger {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub name: String,
    pub source_kind: TargetKind,
    pub source_id: Uuid,
    pub on_status: WorkflowTriggerStatus,
    pub target_workflow_id: Uuid,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_serde_and_str_roundtrip() {
        assert_eq!(ExecutorType::K8sJob.as_str(), "k8s_job");
        assert_eq!(
            serde_json::to_string(&ExecutorType::K8sJob).unwrap(),
            "\"k8s_job\""
        );
        assert_eq!(
            ExecutorType::from_str("k8s_job").unwrap(),
            ExecutorType::K8sJob
        );

        assert_eq!(TaskRole::MapSubtask.as_str(), "map_subtask");
        assert_eq!(
            serde_json::to_string(&TaskRole::MapSubtask).unwrap(),
            "\"map_subtask\""
        );

        assert_eq!(DispatchMode::MapReduce.as_str(), "map_reduce");
        assert_eq!(
            DispatchMode::from_str("map_reduce").unwrap(),
            DispatchMode::MapReduce
        );

        assert_eq!(MisfirePolicy::FireOnce.as_str(), "fire_once");
        assert_eq!(ExecutionStatus::TimedOut.as_str(), "timed_out");
        assert_eq!(TaskInstanceStatus::RetryWait.as_str(), "retry_wait");
        assert_eq!(TaskAttemptStatus::Lost.as_str(), "lost");
        assert_eq!(LogStream::System.as_str(), "system");
        assert!(ExecutorType::from_str("unknown").is_err());

        assert_eq!(Role::from_str("operator").unwrap(), Role::Operator);
        assert!(Role::from_str("superuser").is_err());
        assert!(Role::Admin.allows(Role::Admin));
        assert!(Role::Admin.allows(Role::Operator));
        assert!(Role::Admin.allows(Role::Viewer));
        assert!(Role::Operator.allows(Role::Operator));
        assert!(Role::Operator.allows(Role::Viewer));
        assert!(!Role::Operator.allows(Role::Admin));
        assert!(Role::Viewer.allows(Role::Viewer));
        assert!(!Role::Viewer.allows(Role::Operator));
    }
}
