//! Synthetic DAG generators for benchmarking validation, expansion, fan-in, and `dynamic_map`.

use schedar_core::{
    DagDefinition, DagEdge, DagEdgeCondition, DagNode, DagNodeMode, DynamicMapConfig,
    DynamicMapEmptyPolicy, ExecutorType,
};
use serde_json::json;

/// Builds a valid layered DAG with `layers * width` shell nodes.
/// Each node in layer `L` depends on up to 2 parents in layer `L - 1` so fan-in stays bounded
/// and realistic for large DAG topologies.
pub fn layered_dag(layers: usize, width: usize) -> DagDefinition {
    let layers = layers.max(1);
    let width = width.max(1);
    let mut nodes = Vec::with_capacity(layers * width);
    let mut edges = Vec::new();

    for layer in 0..layers {
        for idx in 0..width {
            let key = format!("l{layer}_n{idx}");
            nodes.push(DagNode {
                key: key.clone(),
                label: Some(key.clone()),
                executor_type: ExecutorType::Shell,
                executor_config: json!({ "script": "echo ok" }),
                params_json: json!({ "layer": layer, "index": idx }),
                secret_refs: Vec::new(),
                mode: DagNodeMode::Normal,
                shard_total: 1,
                map_config: None,
                target_group: "default".to_string(),
                target_tags: Vec::new(),
                priority: 0,
                timeout_ms: 60_000,
                max_attempts: 1,
                retry_backoff_ms: 1_000,
                retry_backoff_factor: 2.0,
                retry_max_backoff_ms: 10_000,
            });

            if layer > 0 {
                let p1 = format!("l{}_n{}", layer - 1, idx);
                edges.push(DagEdge {
                    from: p1,
                    to: key.clone(),
                    condition: DagEdgeCondition::OnSuccess,
                    expr: None,
                });
                if width > 1 {
                    let p2 = format!("l{}_n{}", layer - 1, (idx + 1) % width);
                    edges.push(DagEdge {
                        from: p2,
                        to: key,
                        condition: DagEdgeCondition::OnSuccess,
                        expr: None,
                    });
                }
            }
        }
    }

    DagDefinition {
        schema_version: 1,
        nodes,
        edges,
        ui: None,
    }
}

/// Builds a 3-stage `split -> dynamic_map -> reduce` workflow DAG.
pub fn dynamic_map_dag(max_items: i32, max_concurrency: i32) -> DagDefinition {
    let split = DagNode {
        key: "split".to_string(),
        label: Some("Split".to_string()),
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo split" }),
        params_json: json!({}),
        secret_refs: Vec::new(),
        mode: DagNodeMode::Normal,
        shard_total: 1,
        map_config: None,
        target_group: "default".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: 60_000,
        max_attempts: 1,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 10_000,
    };

    let map_node = DagNode {
        key: "map_items".to_string(),
        label: Some("Map Items".to_string()),
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo {{item}}" }),
        params_json: json!({ "item": "{{item}}", "index": "{{item_index}}" }),
        secret_refs: Vec::new(),
        mode: DagNodeMode::DynamicMap,
        shard_total: 1,
        map_config: Some(DynamicMapConfig {
            map_from: "nodes.split.output.items".to_string(),
            max_concurrency,
            max_items,
            empty_policy: DynamicMapEmptyPolicy::Skip,
        }),
        target_group: "default".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: 60_000,
        max_attempts: 1,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 10_000,
    };

    let reduce = DagNode {
        key: "reduce".to_string(),
        label: Some("Reduce".to_string()),
        executor_type: ExecutorType::Shell,
        executor_config: json!({ "script": "echo reduce" }),
        params_json: json!({ "results": "{{nodes.map_items.outputs}}" }),
        secret_refs: Vec::new(),
        mode: DagNodeMode::Normal,
        shard_total: 1,
        map_config: None,
        target_group: "default".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: 60_000,
        max_attempts: 1,
        retry_backoff_ms: 1_000,
        retry_backoff_factor: 2.0,
        retry_max_backoff_ms: 10_000,
    };

    DagDefinition {
        schema_version: 1,
        nodes: vec![split, map_node, reduce],
        edges: vec![
            DagEdge {
                from: "split".to_string(),
                to: "map_items".to_string(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "map_items".to_string(),
                to: "reduce".to_string(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
        ],
        ui: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use schedar_core::validate_dag;

    #[test]
    fn generated_dags_are_valid() {
        let layered = layered_dag(5, 10);
        let topo = validate_dag(&layered).unwrap();
        assert_eq!(topo.topo_order.len(), 50);
        assert_eq!(topo.levels.len(), 5);

        let dmap = dynamic_map_dag(100, 10);
        let topo = validate_dag(&dmap).unwrap();
        assert_eq!(topo.topo_order, vec!["split", "map_items", "reduce"]);
    }
}
