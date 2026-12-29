//! REST & SSE request/response DTOs matching the embedded Web UI contract.

use chrono::{DateTime, Utc};
use schedar_core::{
    AlertChannel, AlertChannelKind, AlertDelivery, AlertDeliveryStatus, AlertEventKind, ApiKey,
    AuditLog, Backfill, BackfillOrder, ConcurrencyPolicy, DagDefinition, DispatchMode, Execution,
    ExecutionStatus, ExecutorType, Job, LogStream, MisfirePolicy, Namespace, RerunMode, Role,
    ScheduleKind, SecretMetadata, TargetKind, TaskAttempt, TaskInstance, WebhookTrigger, Worker,
    Workflow, WorkflowTrigger, WorkflowTriggerStatus, WorkflowVersion,
};
use serde::{Deserialize, Deserializer, Serialize};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

/// Generic `{ items: [...] }` list envelope used by collection endpoints.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ListResponse<T> {
    pub items: Vec<T>,
}

impl<T> ListResponse<T> {
    pub fn new(items: Vec<T>) -> Self {
        Self { items }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct HealthResponse {
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ExecutionsLast24h {
    pub succeeded: i64,
    pub failed: i64,
    pub canceled: i64,
}

/// Retention and cold log archiving policy visible to operators.
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct RetentionPolicyInfo {
    pub retention_days: u32,
    pub gc_enabled: bool,
    pub gc_interval_secs: u64,
    pub log_archive_enabled: bool,
    pub log_archive_backend: Option<String>,
    pub log_archive_after_secs: u64,
}

/// Dashboard statistics returned by `GET /api/v1/stats`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct StatsResponse {
    pub namespaces: i64,
    pub jobs_total: i64,
    pub jobs_enabled: i64,
    pub workers_online: i64,
    pub executions_running: i64,
    pub executions_last_24h: ExecutionsLast24h,
    pub retention: RetentionPolicyInfo,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateNamespaceRequest {
    pub name: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct NamespaceQuery {
    pub namespace: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct ListExecutionsQuery {
    pub namespace: Option<String>,
    pub target_id: Option<Uuid>,
    pub status: Option<ExecutionStatus>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct LogsQuery {
    #[serde(default)]
    pub after_seq: i64,
    pub limit: Option<i64>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub stream: Option<LogStream>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct LogStreamQuery {
    #[serde(default)]
    pub after_seq: i64,
}

fn default_namespace() -> String {
    schedar_core::DEFAULT_NAMESPACE.to_string()
}

fn default_true() -> bool {
    true
}

fn default_timezone() -> String {
    "UTC".to_string()
}

fn default_misfire_policy() -> MisfirePolicy {
    MisfirePolicy::FireOnce
}

fn default_misfire_grace_ms() -> i32 {
    60_000
}

fn default_max_misfire_catchup() -> i32 {
    100
}

fn default_concurrency_policy() -> ConcurrencyPolicy {
    ConcurrencyPolicy::Allow
}

fn default_empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_dispatch_mode() -> DispatchMode {
    DispatchMode::Normal
}

fn default_shard_total() -> i32 {
    1
}

fn default_worker_group() -> String {
    schedar_core::DEFAULT_WORKER_GROUP.to_string()
}

fn default_timeout_ms() -> i64 {
    300_000
}

fn default_max_attempts() -> i32 {
    1
}

fn default_retry_backoff_ms() -> i64 {
    10_000
}

fn default_retry_backoff_factor() -> f64 {
    2.0
}

fn default_retry_max_backoff_ms() -> i64 {
    300_000
}

/// Deserializes a JSON field distinguishing omitted (`None`) from explicit `null` (`Some(None)`).
fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateJobRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,

    pub schedule_kind: ScheduleKind,
    #[serde(default)]
    pub cron_expr: Option<String>,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub run_at: Option<DateTime<Utc>>,
    #[serde(default = "default_misfire_policy")]
    pub misfire_policy: MisfirePolicy,
    #[serde(default = "default_misfire_grace_ms")]
    pub misfire_grace_ms: i32,
    #[serde(default = "default_max_misfire_catchup")]
    pub max_misfire_catchup: i32,
    #[serde(default = "default_concurrency_policy")]
    pub concurrency_policy: ConcurrencyPolicy,

    pub executor_type: ExecutorType,
    #[serde(default = "default_empty_object")]
    pub executor_config: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub default_params: serde_json::Value,
    #[serde(default)]
    pub secret_refs: Vec<String>,
    #[serde(default = "default_dispatch_mode")]
    pub dispatch_mode: DispatchMode,
    #[serde(default = "default_shard_total")]
    pub shard_total: i32,
    #[serde(default = "default_worker_group")]
    pub target_group: String,
    #[serde(default)]
    pub target_tags: Vec<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: i64,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: i32,
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: i64,
    #[serde(default = "default_retry_backoff_factor")]
    pub retry_backoff_factor: f64,
    #[serde(default = "default_retry_max_backoff_ms")]
    pub retry_max_backoff_ms: i64,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateJobRequest {
    // Accepted for Web UI compatibility (full payload PUT), ignored for updates.
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub name: Option<String>,

    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,

    #[serde(default)]
    pub schedule_kind: Option<ScheduleKind>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub cron_expr: Option<Option<String>>,
    #[serde(default)]
    pub timezone: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub run_at: Option<Option<DateTime<Utc>>>,
    #[serde(default)]
    pub misfire_policy: Option<MisfirePolicy>,
    #[serde(default)]
    pub misfire_grace_ms: Option<i32>,
    #[serde(default)]
    pub max_misfire_catchup: Option<i32>,
    #[serde(default)]
    pub concurrency_policy: Option<ConcurrencyPolicy>,

    #[serde(default)]
    pub executor_type: Option<ExecutorType>,
    #[serde(default)]
    pub executor_config: Option<serde_json::Value>,
    #[serde(default)]
    pub default_params: Option<serde_json::Value>,
    #[serde(default)]
    pub secret_refs: Option<Vec<String>>,
    #[serde(default)]
    pub dispatch_mode: Option<DispatchMode>,
    #[serde(default)]
    pub shard_total: Option<i32>,
    #[serde(default)]
    pub target_group: Option<String>,
    #[serde(default)]
    pub target_tags: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
    #[serde(default)]
    pub max_attempts: Option<i32>,
    #[serde(default)]
    pub retry_backoff_ms: Option<i64>,
    #[serde(default)]
    pub retry_backoff_factor: Option<f64>,
    #[serde(default)]
    pub retry_max_backoff_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct TriggerJobRequest {
    #[serde(default = "default_empty_object")]
    pub params: serde_json::Value,
    #[serde(default)]
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ExecutionDetailResponse {
    pub execution: Execution,
    pub tasks: Vec<TaskInstance>,
    pub attempts: Vec<TaskAttempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CancelExecutionResponse {
    pub execution: Execution,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LogChunkDto {
    pub seq: i64,
    pub stream: LogStream,
    pub ts: DateTime<Utc>,
    pub text: String,
}

impl From<schedar_core::TaskLogChunk> for LogChunkDto {
    fn from(chunk: schedar_core::TaskLogChunk) -> Self {
        Self {
            seq: chunk.seq,
            stream: chunk.stream,
            ts: chunk.ts,
            text: String::from_utf8_lossy(&chunk.data).into_owned(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LogDoneEvent {
    pub status: String,
}

// Re-export OpenAPI schema types under clean aliases for clarity in docs.
pub type NamespaceListResponse = ListResponse<Namespace>;
pub type JobListResponse = ListResponse<Job>;
pub type ExecutionListResponse = ListResponse<Execution>;
pub type WorkerListResponse = ListResponse<Worker>;
pub type LogListResponse = ListResponse<LogChunkDto>;
pub type SecretListResponse = ListResponse<SecretMetadata>;
pub type ApiKeyListResponse = ListResponse<ApiKey>;
pub type AuditLogListResponse = ListResponse<AuditLog>;
pub type AlertChannelListResponse = ListResponse<AlertChannel>;
pub type AlertDeliveryListResponse = ListResponse<AlertDelivery>;
pub type WorkflowListResponse = ListResponse<Workflow>;
pub type WorkflowVersionListResponse = ListResponse<WorkflowVersion>;
pub type BackfillListResponse = ListResponse<Backfill>;
pub type WebhookTriggerListResponse = ListResponse<WebhookTrigger>;
pub type WorkflowTriggerListResponse = ListResponse<WorkflowTrigger>;

fn default_max_active_runs() -> i32 {
    1
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct RerunExecutionApiRequest {
    #[serde(default = "default_rerun_mode")]
    pub mode: RerunMode,
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub params_override: Option<serde_json::Value>,
    #[serde(default)]
    pub traceparent: Option<String>,
}

fn default_rerun_mode() -> RerunMode {
    RerunMode::FromFailed
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct BackfillQuery {
    pub namespace: Option<String>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateBackfillRequest {
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    #[serde(default = "default_backfill_order")]
    pub order_dir: BackfillOrder,
    #[serde(default = "default_max_active_runs")]
    pub max_active_runs: i32,
    #[serde(default)]
    pub reprocess_existing: bool,
    #[serde(default = "default_empty_object")]
    pub params_override: serde_json::Value,
}

fn default_backfill_order() -> BackfillOrder {
    BackfillOrder::Asc
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateWebhookTriggerRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    #[serde(default)]
    pub signing_secret: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateWebhookTriggerRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub target_kind: Option<TargetKind>,
    #[serde(default)]
    pub target_id: Option<Uuid>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub signing_secret: Option<Option<String>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateWebhookTriggerResponse {
    pub trigger: WebhookTrigger,
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WebhookInvokeResponse {
    pub execution_id: Uuid,
    pub execution: Execution,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateWorkflowTriggerRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    pub source_kind: TargetKind,
    pub source_id: Uuid,
    #[serde(default = "default_trigger_on_status")]
    pub on_status: WorkflowTriggerStatus,
    pub target_workflow_id: Uuid,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateWorkflowTriggerRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub source_kind: Option<TargetKind>,
    #[serde(default)]
    pub source_id: Option<Uuid>,
    #[serde(default)]
    pub on_status: Option<WorkflowTriggerStatus>,
    #[serde(default)]
    pub target_workflow_id: Option<Uuid>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

fn default_trigger_on_status() -> WorkflowTriggerStatus {
    WorkflowTriggerStatus::Succeeded
}

fn default_schedule_kind_none() -> ScheduleKind {
    ScheduleKind::None
}

fn default_misfire_catchup() -> i32 {
    100
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateWorkflowRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,

    #[serde(default = "default_schedule_kind_none")]
    pub schedule_kind: ScheduleKind,
    #[serde(default)]
    pub cron_expr: Option<String>,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub run_at: Option<DateTime<Utc>>,
    #[serde(default = "default_misfire_policy")]
    pub misfire_policy: MisfirePolicy,
    #[serde(default = "default_misfire_grace_ms")]
    pub misfire_grace_ms: i32,
    #[serde(default = "default_misfire_catchup")]
    pub max_misfire_catchup: i32,
    #[serde(default = "default_concurrency_policy")]
    pub concurrency_policy: ConcurrencyPolicy,

    pub dag: DagDefinition,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateWorkflowRequest {
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,

    #[serde(default)]
    pub schedule_kind: Option<ScheduleKind>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub cron_expr: Option<Option<String>>,
    #[serde(default)]
    pub timezone: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub run_at: Option<Option<DateTime<Utc>>>,
    #[serde(default)]
    pub misfire_policy: Option<MisfirePolicy>,
    #[serde(default)]
    pub misfire_grace_ms: Option<i32>,
    #[serde(default)]
    pub max_misfire_catchup: Option<i32>,
    #[serde(default)]
    pub concurrency_policy: Option<ConcurrencyPolicy>,

    #[serde(default)]
    pub dag: Option<DagDefinition>,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct TriggerWorkflowApiRequest {
    #[serde(default = "default_empty_object")]
    pub params: serde_json::Value,
    #[serde(default)]
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WorkflowDetailResponse {
    pub workflow: Workflow,
    pub active_version: WorkflowVersion,
}

fn default_alert_retries() -> i32 {
    3
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateAlertChannelRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    pub kind: AlertChannelKind,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub events: Vec<AlertEventKind>,
    pub config_json: serde_json::Value,
    #[serde(default = "default_alert_retries")]
    pub max_retries: i32,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateAlertChannelRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub kind: Option<AlertChannelKind>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub events: Option<Vec<AlertEventKind>>,
    #[serde(default)]
    pub config_json: Option<serde_json::Value>,
    #[serde(default)]
    pub max_retries: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TestAlertChannelResponse {
    pub delivered: bool,
    pub http_status: Option<i32>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct AlertDeliveryQuery {
    pub namespace: Option<String>,
    pub channel_id: Option<Uuid>,
    pub status: Option<AlertDeliveryStatus>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AuthMeResponse {
    pub actor: String,
    pub role: Role,
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub is_global: bool,
    pub auth_enabled: bool,
    pub secrets_enabled: bool,
    #[serde(default)]
    pub active_secret_key_version: Option<i32>,
    #[serde(default)]
    pub oidc_enabled: bool,
    #[serde(default)]
    pub oidc_provider_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OidcConfigResponse {
    pub enabled: bool,
    pub provider_name: Option<String>,
    pub issuer: Option<String>,
    pub login_url: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct OidcExchangeRequest {
    #[serde(default)]
    pub id_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OidcExchangeResponse {
    pub token: String,
    pub actor: String,
    pub role: Role,
    pub namespaces: Vec<String>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UpsertSecretRequest {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateApiKeyRequest {
    pub name: String,
    pub role: Role,
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateApiKeyResponse {
    pub api_key: ApiKey,
    pub token: String,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct AuditLogQuery {
    pub namespace: Option<String>,
    pub action: Option<String>,
    pub resource_type: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}
