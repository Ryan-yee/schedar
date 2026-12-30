use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::models::{ExecutorType, TaskInstanceStatus};

fn shell_node(key: &str) -> DagNode {
    DagNode {
        key: key.to_string(),
        label: None,
        executor_type: ExecutorType::Shell,
        executor_config: serde_json::json!({ "command": "echo ok" }),
        params_json: serde_json::json!({}),
        secret_refs: Vec::new(),
        mode: DagNodeMode::Normal,
        shard_total: 1,
        map_config: None,
        target_group: "default".to_string(),
        target_tags: Vec::new(),
        priority: 0,
        timeout_ms: DEFAULT_DAG_NODE_TIMEOUT_MS,
        max_attempts: 1,
        retry_backoff_ms: DEFAULT_DAG_RETRY_BACKOFF_MS,
        retry_backoff_factor: DEFAULT_DAG_RETRY_BACKOFF_FACTOR,
        retry_max_backoff_ms: DEFAULT_DAG_RETRY_MAX_BACKOFF_MS,
    }
}

#[test]
fn validates_diamond_dag_and_computes_levels() {
    let dag = DagDefinition {
        schema_version: 1,
        nodes: vec![
            shell_node("start"),
            shell_node("left"),
            shell_node("right"),
            shell_node("join"),
        ],
        edges: vec![
            DagEdge {
                from: "start".into(),
                to: "left".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "start".into(),
                to: "right".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "left".into(),
                to: "join".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "right".into(),
                to: "join".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
        ],
        ui: None,
    };
    let topo = validate_dag(&dag).unwrap();
    assert_eq!(
        topo.levels,
        vec![
            vec!["start".to_string()],
            vec!["left".to_string(), "right".to_string()],
            vec!["join".to_string()],
        ]
    );
    assert_eq!(topo.topo_order, vec!["start", "left", "right", "join"]);
}

#[test]
fn rejects_cycle_duplicate_and_self_loop() {
    let cycle = DagDefinition {
        schema_version: 1,
        nodes: vec![shell_node("a"), shell_node("b")],
        edges: vec![
            DagEdge {
                from: "a".into(),
                to: "b".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "b".into(),
                to: "a".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
        ],
        ui: None,
    };
    assert!(validate_dag(&cycle).is_err());

    let self_loop = DagDefinition {
        schema_version: 1,
        nodes: vec![shell_node("a")],
        edges: vec![DagEdge {
            from: "a".into(),
            to: "a".into(),
            condition: DagEdgeCondition::OnSuccess,
            expr: None,
        }],
        ui: None,
    };
    assert!(validate_dag(&self_loop).is_err());

    let dup = DagDefinition {
        schema_version: 1,
        nodes: vec![shell_node("a"), shell_node("b")],
        edges: vec![
            DagEdge {
                from: "a".into(),
                to: "b".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "a".into(),
                to: "b".into(),
                condition: DagEdgeCondition::Always,
                expr: None,
            },
        ],
        ui: None,
    };
    assert!(validate_dag(&dup).is_err());
}

#[test]
fn validates_dynamic_map_config() {
    let mut node = shell_node("map_node");
    node.mode = DagNodeMode::DynamicMap;
    let missing = DagDefinition {
        schema_version: 1,
        nodes: vec![node.clone()],
        edges: Vec::new(),
        ui: None,
    };
    assert!(validate_dag(&missing).is_err());

    node.map_config = Some(DynamicMapConfig {
        map_from: "nodes.src.output.items".into(),
        max_concurrency: 2,
        max_items: 1001,
        empty_policy: DynamicMapEmptyPolicy::Skip,
    });
    assert!(validate_dag(&DagDefinition {
        schema_version: 1,
        nodes: vec![node.clone()],
        edges: Vec::new(),
        ui: None,
    })
    .is_err());

    node.map_config = Some(DynamicMapConfig {
        map_from: "nodes.src.output.items".into(),
        max_concurrency: 2,
        max_items: 50,
        empty_policy: DynamicMapEmptyPolicy::Skip,
    });
    assert!(validate_dag(&DagDefinition {
        schema_version: 1,
        nodes: vec![node],
        edges: Vec::new(),
        ui: None,
    })
    .is_ok());
}

#[test]
fn checksum_ignores_ui_layout_and_element_order() {
    let mut a = DagDefinition {
        schema_version: 1,
        nodes: vec![shell_node("b"), shell_node("a")],
        edges: vec![DagEdge {
            from: "a".into(),
            to: "b".into(),
            condition: DagEdgeCondition::OnSuccess,
            expr: None,
        }],
        ui: None,
    };
    let mut b = a.clone();
    b.nodes.reverse();
    let mut positions = BTreeMap::new();
    positions.insert("a".into(), DagNodePosition { x: 10.0, y: 20.0 });
    b.ui = Some(DagUiLayout {
        positions,
        viewport: Some(serde_json::json!({ "zoom": 1.2 })),
    });
    assert_eq!(dag_checksum(&a), dag_checksum(&b));

    a.nodes[0].timeout_ms = 120_000;
    assert_ne!(dag_checksum(&a), dag_checksum(&b));
}

#[test]
fn renders_templates_with_type_preservation_and_interpolation() {
    let ctx = serde_json::json!({
        "params": { "env": "prod", "limit": 5 },
        "nodes": {
            "list": {
                "output": { "items": [1, 2, 3], "meta": { "region": "us-east" } }
            }
        },
        "item": { "id": 42, "name": "alpha" },
        "item_index": 1
    });
    assert_eq!(
        render_template_value(&serde_json::json!("{{ nodes.list.output.items }}"), &ctx),
        serde_json::json!([1, 2, 3])
    );
    assert_eq!(
        render_template_value(&serde_json::json!("{{ params.limit }}"), &ctx),
        serde_json::json!(5)
    );
    assert_eq!(
        render_template_value(
            &serde_json::json!("env={{params.env}} idx={{item_index}} item={{item}}"),
            &ctx
        ),
        serde_json::json!("env=prod idx=1 item={\"id\":42,\"name\":\"alpha\"}")
    );
    assert_eq!(
        render_template_value(&serde_json::json!("{{ nodes.list.output.items.1 }}"), &ctx),
        serde_json::json!(2)
    );
    assert_eq!(
        render_template_value(&serde_json::json!("{{ missing.path }}"), &ctx),
        serde_json::Value::Null
    );
}

#[test]
fn evaluates_edge_conditions_and_expressions() {
    let ctx = serde_json::json!({
        "params": { "dry_run": false },
        "nodes": {
            "build": {
                "output": { "count": 3, "status": "ok", "tags": ["release"] }
            }
        }
    });
    let ok_expr = DagEdge {
        from: "build".into(),
        to: "deploy".into(),
        condition: DagEdgeCondition::OnSuccess,
        expr: Some(
            "exists(nodes.build.output.count) && nodes.build.output.count >= 3 && nodes.build.output.status == 'ok' && !params.dry_run"
                .into(),
        ),
    };
    assert!(evaluate_edge_condition(&ok_expr, TaskInstanceStatus::Succeeded, &ctx).unwrap());
    assert!(!evaluate_edge_condition(&ok_expr, TaskInstanceStatus::Failed, &ctx).unwrap());

    let fail_edge = DagEdge {
        from: "build".into(),
        to: "notify".into(),
        condition: DagEdgeCondition::OnFailure,
        expr: None,
    };
    assert!(evaluate_edge_condition(&fail_edge, TaskInstanceStatus::Failed, &ctx).unwrap());
    assert!(evaluate_edge_condition(&fail_edge, TaskInstanceStatus::TimedOut, &ctx).unwrap());
    assert!(!evaluate_edge_condition(&fail_edge, TaskInstanceStatus::Succeeded, &ctx).unwrap());

    let bad_expr = DagEdge {
        from: "build".into(),
        to: "deploy".into(),
        condition: DagEdgeCondition::OnSuccess,
        expr: Some("nodes.build.output.count == (3".into()),
    };
    assert!(evaluate_edge_condition(&bad_expr, TaskInstanceStatus::Succeeded, &ctx).is_err());
}

#[test]
fn computes_rerun_downstream_closure() {
    let dag = DagDefinition {
        schema_version: 1,
        nodes: vec![
            shell_node("a"),
            shell_node("b"),
            shell_node("c"),
            shell_node("d"),
            shell_node("e"),
        ],
        edges: vec![
            DagEdge {
                from: "a".into(),
                to: "b".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "b".into(),
                to: "d".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "a".into(),
                to: "c".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
            DagEdge {
                from: "c".into(),
                to: "e".into(),
                condition: DagEdgeCondition::OnSuccess,
                expr: None,
            },
        ],
        ui: None,
    };
    let closure = compute_rerun_nodes(&dag, &["b".into()]).unwrap();
    assert_eq!(closure, BTreeSet::from(["b".to_string(), "d".to_string()]));
    assert!(compute_rerun_nodes(&dag, &["missing".into()]).is_err());
}
