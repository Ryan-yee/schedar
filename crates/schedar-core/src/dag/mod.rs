//! Pure DAG workflow schema, validation, checksum, template rendering, and edge expression engine.

mod expr;
mod template;
mod types;
mod validate;

#[cfg(test)]
mod tests;

pub use expr::evaluate_edge_condition;
pub use template::{render_template_value, resolve_template_path};
pub use types::{
    DagDefinition, DagEdge, DagEdgeCondition, DagNode, DagNodeMode, DagNodePosition, DagTopology,
    DagUiLayout, DynamicMapConfig, DynamicMapEmptyPolicy, DEFAULT_DAG_NODE_TIMEOUT_MS,
    DEFAULT_DAG_RETRY_BACKOFF_FACTOR, DEFAULT_DAG_RETRY_BACKOFF_MS,
    DEFAULT_DAG_RETRY_MAX_BACKOFF_MS, DEFAULT_DYNAMIC_MAP_CONCURRENCY, MAX_DYNAMIC_MAP_ITEMS,
};
pub use validate::{compute_rerun_nodes, dag_checksum, validate_dag};
