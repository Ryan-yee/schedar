//! Template path resolution and `{{ path }}` JSON rendering.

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
