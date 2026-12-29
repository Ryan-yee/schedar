//! Core domain models, state machines, retry backoff, and schedule calculations for Schedar.

pub mod alerts;
pub mod constants;
pub mod crypto;
pub mod dag;
pub mod error;
pub mod models;
pub mod retry;
pub mod schedule;
pub mod state;
pub mod trace;

pub use alerts::{
    prepare_alert_request, redact_alert_channel_config, AlertEventPayload, PreparedAlertRequest,
};
pub use constants::*;
pub use crypto::{
    constant_time_eq, decrypt_secret, encrypt_secret, generate_api_key, generate_webhook_token,
    hash_token, secret_aad, sign_hmac_sha256_hex, verify_hmac_sha256_hex, EnvelopeCiphertext,
    MasterKey, MasterKeyRing,
};
pub use dag::{
    compute_rerun_nodes, dag_checksum, evaluate_edge_condition, render_template_value,
    resolve_template_path, validate_dag, DagDefinition, DagEdge, DagEdgeCondition, DagNode,
    DagNodeMode, DagNodePosition, DagTopology, DagUiLayout, DynamicMapConfig,
    DynamicMapEmptyPolicy, DEFAULT_DAG_NODE_TIMEOUT_MS, DEFAULT_DAG_RETRY_BACKOFF_FACTOR,
    DEFAULT_DAG_RETRY_BACKOFF_MS, DEFAULT_DAG_RETRY_MAX_BACKOFF_MS,
    DEFAULT_DYNAMIC_MAP_CONCURRENCY, MAX_DYNAMIC_MAP_ITEMS,
};
pub use error::CoreError;
pub use models::*;
pub use retry::{compute_retry_backoff_ms, compute_retry_ready_at};
pub use schedule::{
    compute_initial_next_fire_at, expand_cron_slots, next_fire_time, parse_timezone,
    plan_schedule_fire, validate_cron_expr, MisfirePlan, MAX_BACKFILL_SLOTS,
};
pub use trace::{child_traceparent, generate_traceparent, parse_traceparent, TraceContext};
pub use uuid::Uuid;

/// Generates a time-ordered UUIDv7 primary key.
pub fn new_id() -> Uuid {
    Uuid::now_v7()
}
