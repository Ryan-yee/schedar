//! Pure DAG workflow schema, validation, checksum, template rendering, and edge expression engine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

use crate::error::CoreError;
use crate::models::{ExecutorType, TaskInstanceStatus};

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
                parse_expr(trimmed)?;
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

/// Resolves a dot-separated template path (supporting numeric array indices) against a JSON context.
pub fn resolve_template_path<'a>(
    ctx: &'a serde_json::Value,
    path: &str,
) -> Option<&'a serde_json::Value> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut current = ctx;
    for segment in trimmed.split('.') {
        match current {
            serde_json::Value::Object(map) => {
                current = map.get(segment)?;
            }
            serde_json::Value::Array(arr) => {
                let idx = segment.parse::<usize>().ok()?;
                current = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

/// Renders template placeholders (`{{ path }}`) inside a JSON value.
///
/// When a string consists solely of a single `{{ path }}` expression, the native JSON type
/// of the resolved value is preserved (returning `null` if unresolved). Embedded placeholders
/// are interpolated as scalars or compact JSON (empty string if unresolved).
pub fn render_template_value(
    value: &serde_json::Value,
    ctx: &serde_json::Value,
) -> serde_json::Value {
    match value {
        serde_json::Value::String(s) => render_template_string(s, ctx),
        serde_json::Value::Array(arr) => serde_json::Value::Array(
            arr.iter()
                .map(|item| render_template_value(item, ctx))
                .collect(),
        ),
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), render_template_value(v, ctx));
            }
            serde_json::Value::Object(out)
        }
        other => other.clone(),
    }
}

fn render_template_string(input: &str, ctx: &serde_json::Value) -> serde_json::Value {
    let trimmed = input.trim();
    if let Some(inner) = trimmed
        .strip_prefix("{{")
        .and_then(|s| s.strip_suffix("}}"))
    {
        if !inner.contains("{{") && !inner.contains("}}") {
            return resolve_template_path(ctx, inner)
                .cloned()
                .unwrap_or(serde_json::Value::Null);
        }
    }

    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 2..];
        let Some(end) = after_open.find("}}") else {
            out.push_str(&rest[start..]);
            rest = "";
            break;
        };
        let path = &after_open[..end];
        if let Some(resolved) = resolve_template_path(ctx, path) {
            out.push_str(&json_to_template_scalar(resolved));
        }
        rest = &after_open[end + 2..];
    }
    out.push_str(rest);
    serde_json::Value::String(out)
}

fn json_to_template_scalar(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => String::new(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// Evaluates whether a directed DAG edge is satisfied given its upstream terminal status and context.
pub fn evaluate_edge_condition(
    edge: &DagEdge,
    upstream_status: TaskInstanceStatus,
    ctx: &serde_json::Value,
) -> Result<bool, CoreError> {
    let status_matches = match edge.condition {
        DagEdgeCondition::OnSuccess => upstream_status == TaskInstanceStatus::Succeeded,
        DagEdgeCondition::OnFailure => matches!(
            upstream_status,
            TaskInstanceStatus::Failed | TaskInstanceStatus::TimedOut
        ),
        DagEdgeCondition::Always => matches!(
            upstream_status,
            TaskInstanceStatus::Succeeded
                | TaskInstanceStatus::Failed
                | TaskInstanceStatus::TimedOut
                | TaskInstanceStatus::Canceled
                | TaskInstanceStatus::Skipped
        ),
    };
    if !status_matches {
        return Ok(false);
    }

    if let Some(expr) = edge.expr.as_deref() {
        let trimmed = expr.trim();
        if !trimmed.is_empty() {
            let ast = parse_expr(trimmed)?;
            return Ok(eval_expr_bool(&ast, ctx));
        }
    }
    Ok(true)
}

// ============================================================================
// Recursive-descent edge expression parser & evaluator
// ============================================================================

#[derive(Debug, Clone, PartialEq)]
enum Token {
    LParen,
    RParen,
    And,
    Or,
    Not,
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Exists,
    Bool(bool),
    Null,
    Number(f64),
    String(String),
    Path(String),
}

#[derive(Debug, Clone)]
enum Expr {
    Or(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Cmp {
        op: CmpOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Exists(String),
    Literal(serde_json::Value),
    Path(String),
}

#[derive(Debug, Clone, Copy)]
enum CmpOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

fn tokenize(input: &str) -> Result<Vec<Token>, CoreError> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '&' if chars.get(i + 1) == Some(&'&') => {
                tokens.push(Token::And);
                i += 2;
            }
            '|' if chars.get(i + 1) == Some(&'|') => {
                tokens.push(Token::Or);
                i += 2;
            }
            '!' if chars.get(i + 1) == Some(&'=') => {
                tokens.push(Token::Ne);
                i += 2;
            }
            '!' => {
                tokens.push(Token::Not);
                i += 1;
            }
            '=' if chars.get(i + 1) == Some(&'=') => {
                tokens.push(Token::Eq);
                i += 2;
            }
            '>' if chars.get(i + 1) == Some(&'=') => {
                tokens.push(Token::Ge);
                i += 2;
            }
            '>' => {
                tokens.push(Token::Gt);
                i += 1;
            }
            '<' if chars.get(i + 1) == Some(&'=') => {
                tokens.push(Token::Le);
                i += 2;
            }
            '<' => {
                tokens.push(Token::Lt);
                i += 1;
            }
            '\'' | '"' => {
                let quote = c;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    let ch = chars[i];
                    if ch == '\\' {
                        let next = chars.get(i + 1).ok_or_else(|| {
                            CoreError::InvalidArgument(format!(
                                "unterminated escape sequence in edge expr `{input}`"
                            ))
                        })?;
                        s.push(*next);
                        i += 2;
                        continue;
                    }
                    if ch == quote {
                        i += 1;
                        closed = true;
                        break;
                    }
                    s.push(ch);
                    i += 1;
                }
                if !closed {
                    return Err(CoreError::InvalidArgument(format!(
                        "unterminated string literal in edge expr `{input}`"
                    )));
                }
                tokens.push(Token::String(s));
            }
            '-' | '0'..='9' => {
                let start = i;
                if c == '-' {
                    i += 1;
                }
                let mut has_digit = false;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    has_digit = true;
                    i += 1;
                }
                if i < chars.len() && chars[i] == '.' {
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        has_digit = true;
                        i += 1;
                    }
                }
                if !has_digit {
                    return Err(CoreError::InvalidArgument(format!(
                        "invalid number literal in edge expr `{input}`"
                    )));
                }
                let num_str: String = chars[start..i].iter().collect();
                let num = num_str.parse::<f64>().map_err(|_| {
                    CoreError::InvalidArgument(format!(
                        "invalid number literal `{num_str}` in edge expr `{input}`"
                    ))
                })?;
                tokens.push(Token::Number(num));
            }
            ch if ch.is_ascii_alphabetic() || ch == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric()
                        || chars[i] == '_'
                        || chars[i] == '-'
                        || chars[i] == '.')
                {
                    i += 1;
                }
                let ident: String = chars[start..i].iter().collect();
                if ident.ends_with('.') || ident.contains("..") {
                    return Err(CoreError::InvalidArgument(format!(
                        "invalid path `{ident}` in edge expr `{input}`"
                    )));
                }
                match ident.as_str() {
                    "true" => tokens.push(Token::Bool(true)),
                    "false" => tokens.push(Token::Bool(false)),
                    "null" => tokens.push(Token::Null),
                    "exists" => tokens.push(Token::Exists),
                    _ => tokens.push(Token::Path(ident)),
                }
            }
            other => {
                return Err(CoreError::InvalidArgument(format!(
                    "unexpected character `{other}` in edge expr `{input}`"
                )));
            }
        }
    }

    Ok(tokens)
}

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    raw: &'a str,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&'a Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&'a Token> {
        let tok = self.tokens.get(self.pos);
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn parse_or(&mut self) -> Result<Expr, CoreError> {
        let mut expr = self.parse_and()?;
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            let rhs = self.parse_and()?;
            expr = Expr::Or(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Expr, CoreError> {
        let mut expr = self.parse_not()?;
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            let rhs = self.parse_not()?;
            expr = Expr::And(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Expr, CoreError> {
        if matches!(self.peek(), Some(Token::Not)) {
            self.next();
            let inner = self.parse_not()?;
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_cmp()
    }

    fn parse_cmp(&mut self) -> Result<Expr, CoreError> {
        let left = self.parse_primary()?;
        let op = match self.peek() {
            Some(Token::Eq) => Some(CmpOp::Eq),
            Some(Token::Ne) => Some(CmpOp::Ne),
            Some(Token::Gt) => Some(CmpOp::Gt),
            Some(Token::Ge) => Some(CmpOp::Ge),
            Some(Token::Lt) => Some(CmpOp::Lt),
            Some(Token::Le) => Some(CmpOp::Le),
            _ => None,
        };
        if let Some(op) = op {
            self.next();
            let right = self.parse_primary()?;
            return Ok(Expr::Cmp {
                op,
                left: Box::new(left),
                right: Box::new(right),
            });
        }
        Ok(left)
    }

    fn parse_primary(&mut self) -> Result<Expr, CoreError> {
        match self.next() {
            Some(Token::LParen) => {
                let expr = self.parse_or()?;
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(CoreError::InvalidArgument(format!(
                        "missing closing `)` in edge expr `{}`",
                        self.raw
                    )));
                }
                Ok(expr)
            }
            Some(Token::Exists) => {
                if !matches!(self.next(), Some(Token::LParen)) {
                    return Err(CoreError::InvalidArgument(format!(
                        "expected `(` after `exists` in edge expr `{}`",
                        self.raw
                    )));
                }
                let path = match self.next() {
                    Some(Token::Path(p)) => p.clone(),
                    Some(Token::String(s)) => s.clone(),
                    _ => {
                        return Err(CoreError::InvalidArgument(format!(
                            "expected path inside `exists(...)` in edge expr `{}`",
                            self.raw
                        )));
                    }
                };
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(CoreError::InvalidArgument(format!(
                        "expected `)` after `exists(...)` argument in edge expr `{}`",
                        self.raw
                    )));
                }
                Ok(Expr::Exists(path))
            }
            Some(Token::Bool(b)) => Ok(Expr::Literal(serde_json::Value::Bool(*b))),
            Some(Token::Null) => Ok(Expr::Literal(serde_json::Value::Null)),
            Some(Token::Number(n)) => {
                let val = serde_json::Number::from_f64(*n).ok_or_else(|| {
                    CoreError::InvalidArgument(format!(
                        "non-finite number in edge expr `{}`",
                        self.raw
                    ))
                })?;
                Ok(Expr::Literal(serde_json::Value::Number(val)))
            }
            Some(Token::String(s)) => Ok(Expr::Literal(serde_json::Value::String(s.clone()))),
            Some(Token::Path(p)) => Ok(Expr::Path(p.clone())),
            _ => Err(CoreError::InvalidArgument(format!(
                "unexpected token in edge expr `{}`",
                self.raw
            ))),
        }
    }
}

fn parse_expr(input: &str) -> Result<Expr, CoreError> {
    let tokens = tokenize(input)?;
    if tokens.is_empty() {
        return Err(CoreError::InvalidArgument(
            "edge expr cannot be empty".into(),
        ));
    }
    let mut parser = Parser {
        tokens: &tokens,
        pos: 0,
        raw: input,
    };
    let expr = parser.parse_or()?;
    if parser.pos != tokens.len() {
        return Err(CoreError::InvalidArgument(format!(
            "unexpected trailing tokens in edge expr `{input}`"
        )));
    }
    Ok(expr)
}

fn eval_expr_bool(expr: &Expr, ctx: &serde_json::Value) -> bool {
    match expr {
        Expr::Or(l, r) => eval_expr_bool(l, ctx) || eval_expr_bool(r, ctx),
        Expr::And(l, r) => eval_expr_bool(l, ctx) && eval_expr_bool(r, ctx),
        Expr::Not(inner) => !eval_expr_bool(inner, ctx),
        Expr::Exists(path) => matches!(resolve_template_path(ctx, path), Some(v) if !v.is_null()),
        Expr::Cmp { op, left, right } => {
            let lv = eval_expr_value(left, ctx);
            let rv = eval_expr_value(right, ctx);
            eval_cmp(*op, &lv, &rv)
        }
        other => is_truthy(&eval_expr_value(other, ctx)),
    }
}

fn eval_expr_value(expr: &Expr, ctx: &serde_json::Value) -> serde_json::Value {
    match expr {
        Expr::Literal(v) => v.clone(),
        Expr::Path(p) => resolve_template_path(ctx, p)
            .cloned()
            .unwrap_or(serde_json::Value::Null),
        other => serde_json::Value::Bool(eval_expr_bool(other, ctx)),
    }
}

fn is_truthy(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::Number(n) => n.as_f64().is_some_and(|v| v != 0.0),
        serde_json::Value::String(s) => !s.is_empty(),
        serde_json::Value::Array(a) => !a.is_empty(),
        serde_json::Value::Object(o) => !o.is_empty(),
    }
}

fn json_eq(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    match (a, b) {
        (serde_json::Value::Number(x), serde_json::Value::Number(y)) => {
            match (x.as_f64(), y.as_f64()) {
                (Some(xf), Some(yf)) => xf == yf,
                _ => false,
            }
        }
        _ => a == b,
    }
}

fn eval_cmp(op: CmpOp, left: &serde_json::Value, right: &serde_json::Value) -> bool {
    match op {
        CmpOp::Eq => json_eq(left, right),
        CmpOp::Ne => !json_eq(left, right),
        CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le => {
            let ord = match (left, right) {
                (serde_json::Value::Number(x), serde_json::Value::Number(y)) => x
                    .as_f64()
                    .zip(y.as_f64())
                    .and_then(|(xf, yf)| xf.partial_cmp(&yf)),
                (serde_json::Value::String(x), serde_json::Value::String(y)) => Some(x.cmp(y)),
                _ => None,
            };
            matches!(
                (op, ord),
                (CmpOp::Gt, Some(std::cmp::Ordering::Greater))
                    | (
                        CmpOp::Ge,
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                    )
                    | (CmpOp::Lt, Some(std::cmp::Ordering::Less))
                    | (
                        CmpOp::Le,
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                    )
            )
        }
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
