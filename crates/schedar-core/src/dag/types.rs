//! DAG workflow constants and schema data types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::models::ExecutorType;

/// Maximum number of expanded items allowed in a single `dynamic_map` node.
pub const MAX_DYNAMIC_MAP_ITEMS: i32 = 1000;
/// Default sliding concurrency window for a `dynamic_map` node.
pub const DEFAULT_DYNAMIC_MAP_CONCURRENCY: i32 = 10;
/// Default task timeout (5 minutes) for DAG nodes.
pub const DEFAULT_DAG_NODE_TIMEOUT_MS: i64 = 300_000;
/// Default retry backoff (10 seconds) for DAG nodes.
pub const DEFAULT_DAG_RETRY_BACKOFF_MS: i64 = 10_000;
/// Default retry backoff factor for DAG nodes.
pub const DEFAULT_DAG_RETRY_BACKOFF_FACTOR: f64 = 2.0;
/// Default maximum retry backoff (5 minutes) for DAG nodes.
pub const DEFAULT_DAG_RETRY_MAX_BACKOFF_MS: i64 = 300_000;

/// Execution mode of a node inside a workflow DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeMode {
    #[default]
    Normal,
    Shard,
    Broadcast,
    DynamicMap,
}

/// Policy applied when a `dynamic_map` source expression resolves to an empty array.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DynamicMapEmptyPolicy {
    #[default]
    Skip,
    Fail,
}

/// Configuration for a declarative `dynamic_map` (ForEach) DAG node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DynamicMapConfig {
    /// Template path (e.g. `nodes.list_items.output.items` or `params.targets`) resolving to a JSON array.
    pub map_from: String,
    /// Maximum number of mapped subtask instances executing concurrently.
    #[serde(default = "default_map_concurrency")]
    pub max_concurrency: i32,
    /// Hard upper bound on mapped items (must be within `1..=1000`).
    #[serde(default = "default_map_max_items")]
    pub max_items: i32,
    /// Behavior when `map_from` resolves to an empty array.
    #[serde(default)]
    pub empty_policy: DynamicMapEmptyPolicy,
}

fn default_schema_version() -> u32 {
    1
}

fn default_empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_shard_total() -> i32 {
    1
}

fn default_target_group() -> String {
    "default".to_string()
}

fn default_timeout_ms() -> i64 {
    DEFAULT_DAG_NODE_TIMEOUT_MS
}

fn default_max_attempts() -> i32 {
    1
}

fn default_retry_backoff_ms() -> i64 {
    DEFAULT_DAG_RETRY_BACKOFF_MS
}

fn default_retry_backoff_factor() -> f64 {
    DEFAULT_DAG_RETRY_BACKOFF_FACTOR
}

fn default_retry_max_backoff_ms() -> i64 {
    DEFAULT_DAG_RETRY_MAX_BACKOFF_MS
}

fn default_map_concurrency() -> i32 {
    DEFAULT_DYNAMIC_MAP_CONCURRENCY
}

fn default_map_max_items() -> i32 {
    MAX_DYNAMIC_MAP_ITEMS
}

/// Trigger condition on a directed DAG edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DagEdgeCondition {
    #[default]
    OnSuccess,
    OnFailure,
    Always,
}

/// A single executable node inside a workflow DAG definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagNode {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub executor_type: ExecutorType,
    #[serde(default = "default_empty_object")]
    pub executor_config: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub params_json: serde_json::Value,
    #[serde(default)]
    pub secret_refs: Vec<String>,
    #[serde(default)]
    pub mode: DagNodeMode,
    #[serde(default = "default_shard_total")]
    pub shard_total: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_config: Option<DynamicMapConfig>,
    #[serde(default = "default_target_group")]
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

/// Directed dependency edge between two DAG nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DagEdge {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub condition: DagEdgeCondition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expr: Option<String>,
}

/// Visual canvas coordinates for a DAG node (excluded from checksum calculation).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagNodePosition {
    pub x: f64,
    pub y: f64,
}

/// Optional UI layout metadata attached to a DAG definition.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagUiLayout {
    #[serde(default)]
    pub positions: BTreeMap<String, DagNodePosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub viewport: Option<serde_json::Value>,
}

/// Complete workflow DAG definition stored in `workflow_versions.dag_json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DagDefinition {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub nodes: Vec<DagNode>,
    #[serde(default)]
    pub edges: Vec<DagEdge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ui: Option<DagUiLayout>,
}

/// Topological ordering derived from a validated DAG definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DagTopology {
    pub topo_order: Vec<String>,
    pub levels: Vec<Vec<String>>,
}
