//! DAG topology validation, UI-invariant SHA-256 checksum, and rerun closure helpers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use sha2::{Digest, Sha256};

use super::expr::validate_edge_expr;
use super::types::{DagDefinition, DagNodeMode, DagTopology, MAX_DYNAMIC_MAP_ITEMS};
use crate::error::CoreError;

/// Validates a DAG definition and returns its topological ordering and depth levels.
pub fn validate_dag(dag: &DagDefinition) -> Result<DagTopology, CoreError> {
    if dag.schema_version != 1 {
        return Err(CoreError::InvalidArgument(format!(
            "unsupported DAG schema_version: {} (expected 1)",
            dag.schema_version
        )));
    }
    if dag.nodes.is_empty() {
        return Err(CoreError::InvalidArgument(
            "DAG must contain at least one node".into(),
        ));
    }

    let mut node_keys = BTreeSet::new();
    for node in &dag.nodes {
        validate_node_key(&node.key)?;
        if !node_keys.insert(node.key.clone()) {
            return Err(CoreError::InvalidArgument(format!(
                "duplicate DAG node key: `{}`",
                node.key
            )));
        }
        if node.timeout_ms <= 0 {
            return Err(CoreError::InvalidArgument(format!(
                "DAG node `{}` timeout_ms must be > 0",
                node.key
            )));
        }
        if node.max_attempts < 1 {
            return Err(CoreError::InvalidArgument(format!(
                "DAG node `{}` max_attempts must be >= 1",
                node.key
            )));
        }
        if node.retry_backoff_ms < 0 || node.retry_max_backoff_ms < 0 {
            return Err(CoreError::InvalidArgument(format!(
                "DAG node `{}` retry backoff durations must be >= 0",
                node.key
            )));
        }
        if !node.retry_backoff_factor.is_finite() || node.retry_backoff_factor < 1.0 {
            return Err(CoreError::InvalidArgument(format!(
                "DAG node `{}` retry_backoff_factor must be finite and >= 1.0",
                node.key
            )));
        }
        if node.target_group.trim().is_empty() {
            return Err(CoreError::InvalidArgument(format!(
                "DAG node `{}` target_group cannot be empty",
                node.key
            )));
        }
        match node.mode {
            DagNodeMode::DynamicMap => {
                let cfg = node.map_config.as_ref().ok_or_else(|| {
                    CoreError::InvalidArgument(format!(
                        "DAG node `{}` with mode `dynamic_map` requires map_config",
                        node.key
                    ))
                })?;
                if cfg.map_from.trim().is_empty() {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` map_config.map_from cannot be empty",
                        node.key
                    )));
                }
                if !(1..=MAX_DYNAMIC_MAP_ITEMS).contains(&cfg.max_items) {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` map_config.max_items must be in 1..={MAX_DYNAMIC_MAP_ITEMS}",
                        node.key
                    )));
                }
                if !(1..=MAX_DYNAMIC_MAP_ITEMS).contains(&cfg.max_concurrency) {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` map_config.max_concurrency must be in 1..={MAX_DYNAMIC_MAP_ITEMS}",
                        node.key
                    )));
                }
            }
            DagNodeMode::Shard => {
                if node.shard_total < 1 || node.shard_total > MAX_DYNAMIC_MAP_ITEMS {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` shard_total must be in 1..={MAX_DYNAMIC_MAP_ITEMS}",
                        node.key
                    )));
                }
                if node.map_config.is_some() {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` map_config is only valid when mode is `dynamic_map`",
                        node.key
                    )));
                }
            }
            DagNodeMode::Normal | DagNodeMode::Broadcast => {
                if node.shard_total < 1 {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` shard_total must be >= 1",
                        node.key
                    )));
                }
                if node.map_config.is_some() {
                    return Err(CoreError::InvalidArgument(format!(
                        "DAG node `{}` map_config is only valid when mode is `dynamic_map`",
                        node.key
                    )));
                }
            }
        }
    }

    let mut in_degree: BTreeMap<String, usize> =
        node_keys.iter().map(|k| (k.clone(), 0usize)).collect();
    let mut adjacency: BTreeMap<String, Vec<String>> =
        node_keys.iter().map(|k| (k.clone(), Vec::new())).collect();
    let mut edge_pairs = BTreeSet::new();

    for edge in &dag.edges {
        if !node_keys.contains(&edge.from) {
            return Err(CoreError::InvalidArgument(format!(
                "DAG edge references unknown source node `{}`",
                edge.from
            )));
        }
        if !node_keys.contains(&edge.to) {
            return Err(CoreError::InvalidArgument(format!(
                "DAG edge references unknown target node `{}`",
                edge.to
            )));
        }
        if edge.from == edge.to {
            return Err(CoreError::InvalidArgument(format!(
                "DAG edge cannot form a self-loop on node `{}`",
                edge.from
            )));
        }
        let pair = (edge.from.clone(), edge.to.clone());
        if !edge_pairs.insert(pair) {
            return Err(CoreError::InvalidArgument(format!(
                "duplicate DAG edge from `{}` to `{}`",
                edge.from, edge.to
            )));
        }
        if let Some(expr) = edge.expr.as_deref() {
            let trimmed = expr.trim();
            if !trimmed.is_empty() {
                validate_edge_expr(trimmed)?;
            }
        }
        if let Some(adj) = adjacency.get_mut(&edge.from) {
            adj.push(edge.to.clone());
        }
        if let Some(deg) = in_degree.get_mut(&edge.to) {
            *deg += 1;
        }
    }

    // Kahn's algorithm with deterministic lexicographical level ordering.
    let mut current_level: Vec<String> = in_degree
        .iter()
        .filter_map(|(k, deg)| if *deg == 0 { Some(k.clone()) } else { None })
        .collect();
    let mut levels = Vec::new();
    let mut topo_order = Vec::with_capacity(node_keys.len());

    while !current_level.is_empty() {
        current_level.sort();
        let mut next_queue = VecDeque::new();
        for node_key in &current_level {
            topo_order.push(node_key.clone());
            if let Some(children) = adjacency.get(node_key) {
                for child in children {
                    if let Some(deg) = in_degree.get_mut(child) {
                        *deg -= 1;
                        if *deg == 0 {
                            next_queue.push_back(child.clone());
                        }
                    }
                }
            }
        }
        levels.push(current_level);
        current_level = next_queue.into_iter().collect();
    }

    if topo_order.len() != node_keys.len() {
        return Err(CoreError::InvalidArgument(
            "DAG contains a dependency cycle".into(),
        ));
    }

    Ok(DagTopology { topo_order, levels })
}

fn validate_node_key(key: &str) -> Result<(), CoreError> {
    if key.is_empty() {
        return Err(CoreError::InvalidArgument(
            "DAG node key cannot be empty".into(),
        ));
    }
    if !key
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(CoreError::InvalidArgument(format!(
            "invalid DAG node key `{key}`: only [a-zA-Z0-9_-] characters are allowed"
        )));
    }
    Ok(())
}

/// Computes a deterministic SHA-256 hex checksum of the logical DAG definition, excluding `ui`.
pub fn dag_checksum(dag: &DagDefinition) -> String {
    let mut sorted_nodes = dag.nodes.clone();
    sorted_nodes.sort_by(|a, b| a.key.cmp(&b.key));
    for node in &mut sorted_nodes {
        node.executor_config = canonicalize_json(&node.executor_config);
        node.params_json = canonicalize_json(&node.params_json);
    }

    let mut sorted_edges = dag.edges.clone();
    sorted_edges.sort_by(|a, b| a.from.cmp(&b.from).then_with(|| a.to.cmp(&b.to)));

    let canonical = serde_json::json!({
        "schema_version": dag.schema_version,
        "nodes": sorted_nodes,
        "edges": sorted_edges,
    });
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    hex::encode(digest)
}

fn canonicalize_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted: BTreeMap<String, serde_json::Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.clone(), canonicalize_json(v));
            }
            let mut out = serde_json::Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k, v);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(canonicalize_json).collect())
        }
        other => other.clone(),
    }
}

/// Computes the rerun closure: the validated `seed_nodes` plus every node reachable downstream
/// via directed edges in `dag`.
pub fn compute_rerun_nodes(
    dag: &DagDefinition,
    seed_nodes: &[String],
) -> Result<BTreeSet<String>, CoreError> {
    let valid_keys: BTreeSet<&str> = dag.nodes.iter().map(|n| n.key.as_str()).collect();
    let mut adj: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in &dag.edges {
        adj.entry(edge.from.as_str())
            .or_default()
            .push(edge.to.as_str());
    }

    let mut rerun_set = BTreeSet::new();
    let mut queue = VecDeque::new();
    for seed in seed_nodes {
        let key = seed.trim();
        if !valid_keys.contains(key) {
            return Err(CoreError::InvalidArgument(format!(
                "unknown DAG node key `{key}` in rerun request"
            )));
        }
        if rerun_set.insert(key.to_string()) {
            queue.push_back(key);
        }
    }

    while let Some(cur) = queue.pop_front() {
        if let Some(children) = adj.get(cur) {
            for &child in children {
                if rerun_set.insert(child.to_string()) {
                    queue.push_back(child);
                }
            }
        }
    }

    Ok(rerun_set)
}
