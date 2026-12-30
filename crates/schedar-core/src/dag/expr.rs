//! Recursive-descent edge expression parser and evaluator.

use super::template::resolve_template_path;
use super::types::{DagEdge, DagEdgeCondition};
use crate::error::CoreError;
use crate::models::TaskInstanceStatus;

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

pub(super) fn validate_edge_expr(input: &str) -> Result<(), CoreError> {
    parse_expr(input).map(|_| ())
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
