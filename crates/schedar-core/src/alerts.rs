//! Pure alert template rendering and HMAC signing for Webhook, Feishu, Slack, and DingTalk.

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::{DateTime, Utc};
use ring::hmac;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::CoreError;
use crate::models::{AlertChannel, AlertChannelKind, AlertEventKind};

/// Structured event payload stored in `alert_deliveries.payload_json` and rendered per channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertEventPayload {
    pub event: AlertEventKind,
    pub namespace: String,
    pub job_id: Uuid,
    pub job_name: String,
    pub execution_id: Uuid,
    pub task_instance_id: Option<Uuid>,
    pub status: String,
    pub attempt_count: Option<i32>,
    pub max_attempts: Option<i32>,
    pub error_message: Option<String>,
    pub occurred_at: DateTime<Utc>,
}

/// Ready-to-send HTTP POST request rendered from an `AlertChannel` and `AlertEventPayload`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedAlertRequest {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: serde_json::Value,
}

/// Renders and signs an outbound alert request for the target channel template.
pub fn prepare_alert_request(
    channel: &AlertChannel,
    payload: &AlertEventPayload,
    now: DateTime<Utc>,
) -> Result<PreparedAlertRequest, CoreError> {
    let raw_url = channel
        .config_json
        .get("url")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::InvalidArgument("alert channel config requires a non-empty 'url'".into())
        })?;

    let secret = channel
        .config_json
        .get("secret")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match channel.kind {
        AlertChannelKind::Webhook => {
            prepare_webhook(raw_url, &channel.config_json, secret, payload)
        }
        AlertChannelKind::Feishu => prepare_feishu(raw_url, secret, payload, now),
        AlertChannelKind::Slack => prepare_slack(raw_url, payload),
        AlertChannelKind::Dingtalk => prepare_dingtalk(raw_url, secret, payload, now),
    }
}

/// Masks non-empty `secret` fields in channel configuration for safe API responses.
pub fn redact_alert_channel_config(config: &serde_json::Value) -> serde_json::Value {
    let mut cloned = config.clone();
    if let Some(obj) = cloned.as_object_mut() {
        if let Some(secret) = obj.get("secret").and_then(|v| v.as_str()) {
            if !secret.trim().is_empty() {
                obj.insert(
                    "secret".to_string(),
                    serde_json::Value::String("***".to_string()),
                );
            }
        }
    }
    cloned
}

fn event_title(event: AlertEventKind) -> &'static str {
    match event {
        AlertEventKind::ExecutionFailed => "Execution Failed",
        AlertEventKind::ExecutionTimedOut => "Execution Timed Out",
        AlertEventKind::RetryExhausted => "Retry Exhausted",
    }
}

fn format_attempts(payload: &AlertEventPayload) -> String {
    match (payload.attempt_count, payload.max_attempts) {
        (Some(cur), Some(max)) => format!("{cur}/{max}"),
        _ => "-".to_string(),
    }
}

fn hmac_sha256_bytes(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let s_key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&s_key, msg).as_ref().to_vec()
}

fn prepare_webhook(
    url: &str,
    config: &serde_json::Value,
    secret: Option<&str>,
    payload: &AlertEventPayload,
) -> Result<PreparedAlertRequest, CoreError> {
    let mut headers = Vec::new();
    headers.push(("Content-Type".to_string(), "application/json".to_string()));

    if let Some(custom_headers) = config.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in custom_headers {
            if let Some(val_str) = v.as_str() {
                headers.push((k.clone(), val_str.to_string()));
            }
        }
    }

    let body = serde_json::to_value(payload).map_err(|err| {
        CoreError::InvalidArgument(format!("failed to serialize alert payload: {err}"))
    })?;

    if let Some(sec) = secret {
        let raw_bytes = serde_json::to_vec(&body).map_err(|err| {
            CoreError::InvalidArgument(format!("failed to encode alert body: {err}"))
        })?;
        let sig = hex::encode(hmac_sha256_bytes(sec.as_bytes(), &raw_bytes));
        headers.push((
            "X-Schedar-Signature-256".to_string(),
            format!("sha256={sig}"),
        ));
    }

    Ok(PreparedAlertRequest {
        url: url.to_string(),
        headers,
        body,
    })
}

fn prepare_feishu(
    url: &str,
    secret: Option<&str>,
    payload: &AlertEventPayload,
    now: DateTime<Utc>,
) -> Result<PreparedAlertRequest, CoreError> {
    let title = format!(
        "[Schedar] {} - {}",
        event_title(payload.event),
        payload.job_name
    );
    let template = match payload.event {
        AlertEventKind::ExecutionTimedOut => "orange",
        AlertEventKind::ExecutionFailed | AlertEventKind::RetryExhausted => "red",
    };
    let err_text = payload
        .error_message
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("None");

    let mut elements = vec![serde_json::json!({
        "tag": "div",
        "fields": [
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Event**\n{}", payload.event.as_str()) } },
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Namespace**\n{}", payload.namespace) } },
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Job**\n{}", payload.job_name) } },
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Status**\n{}", payload.status) } },
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Execution**\n`{}`", payload.execution_id) } },
            { "is_short": true, "text": { "tag": "lark_md", "content": format!("**Attempts**\n{}", format_attempts(payload)) } },
        ]
    })];

    if let Some(ti) = payload.task_instance_id {
        elements.push(serde_json::json!({
            "tag": "div",
            "text": { "tag": "lark_md", "content": format!("**Task Instance**\n`{ti}`") }
        }));
    }

    elements.push(serde_json::json!({
        "tag": "div",
        "text": { "tag": "lark_md", "content": format!("**Error**\n{err_text}") }
    }));
    elements.push(serde_json::json!({
        "tag": "note",
        "elements": [
            { "tag": "plain_text", "content": format!("Occurred at {}", payload.occurred_at.to_rfc3339()) }
        ]
    }));

    let mut body = serde_json::json!({
        "msg_type": "interactive",
        "card": {
            "header": {
                "title": { "tag": "plain_text", "content": title },
                "template": template
            },
            "elements": elements
        }
    });

    if let Some(sec) = secret {
        let ts = now.timestamp().to_string();
        let key_str = format!("{ts}\n{sec}");
        let sign = BASE64_STANDARD.encode(hmac_sha256_bytes(key_str.as_bytes(), b""));
        if let Some(obj) = body.as_object_mut() {
            obj.insert("timestamp".to_string(), serde_json::Value::String(ts));
            obj.insert("sign".to_string(), serde_json::Value::String(sign));
        }
    }

    Ok(PreparedAlertRequest {
        url: url.to_string(),
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body,
    })
}

fn prepare_slack(
    url: &str,
    payload: &AlertEventPayload,
) -> Result<PreparedAlertRequest, CoreError> {
    let title = format!(
        "[Schedar] {} - {}",
        event_title(payload.event),
        payload.job_name
    );
    let err_text = payload
        .error_message
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("None");

    let mut blocks = vec![
        serde_json::json!({
            "type": "header",
            "text": { "type": "plain_text", "text": title }
        }),
        serde_json::json!({
            "type": "section",
            "fields": [
                { "type": "mrkdwn", "text": format!("*Event:*\n`{}`", payload.event.as_str()) },
                { "type": "mrkdwn", "text": format!("*Namespace:*\n{}", payload.namespace) },
                { "type": "mrkdwn", "text": format!("*Job:*\n{}", payload.job_name) },
                { "type": "mrkdwn", "text": format!("*Status:*\n`{}`", payload.status) },
                { "type": "mrkdwn", "text": format!("*Execution ID:*\n`{}`", payload.execution_id) },
                { "type": "mrkdwn", "text": format!("*Attempts:*\n{}", format_attempts(payload)) },
            ]
        }),
    ];

    if let Some(ti) = payload.task_instance_id {
        blocks.push(serde_json::json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": format!("*Task Instance:* `{ti}`") }
        }));
    }

    blocks.push(serde_json::json!({
        "type": "section",
        "text": { "type": "mrkdwn", "text": format!("*Error:*\n```{err_text}```") }
    }));

    blocks.push(serde_json::json!({
        "type": "context",
        "elements": [
            { "type": "mrkdwn", "text": format!("Occurred at {}", payload.occurred_at.to_rfc3339()) }
        ]
    }));

    let body = serde_json::json!({
        "text": title,
        "blocks": blocks,
    });

    Ok(PreparedAlertRequest {
        url: url.to_string(),
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body,
    })
}

fn prepare_dingtalk(
    url: &str,
    secret: Option<&str>,
    payload: &AlertEventPayload,
    now: DateTime<Utc>,
) -> Result<PreparedAlertRequest, CoreError> {
    let title = format!(
        "[Schedar] {} - {}",
        event_title(payload.event),
        payload.job_name
    );
    let err_text = payload
        .error_message
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("None");

    let mut md = format!(
        "### {title}\n\n\
         - **Event**: `{}`\n\
         - **Namespace**: {}\n\
         - **Job**: {}\n\
         - **Status**: `{}`\n\
         - **Execution ID**: `{}`\n\
         - **Attempts**: {}\n",
        payload.event.as_str(),
        payload.namespace,
        payload.job_name,
        payload.status,
        payload.execution_id,
        format_attempts(payload),
    );
    if let Some(ti) = payload.task_instance_id {
        md.push_str(&format!("- **Task Instance**: `{ti}`\n"));
    }
    md.push_str(&format!(
        "- **Error**: {err_text}\n\
         - **Time**: {}\n",
        payload.occurred_at.to_rfc3339()
    ));

    let final_url = if let Some(sec) = secret {
        let ts_ms = now.timestamp_millis();
        let to_sign = format!("{ts_ms}\n{sec}");
        let sign_b64 =
            BASE64_STANDARD.encode(hmac_sha256_bytes(sec.as_bytes(), to_sign.as_bytes()));
        let sep = if url.contains('?') { '&' } else { '?' };
        format!(
            "{url}{sep}timestamp={ts_ms}&sign={}",
            percent_encode_query(&sign_b64)
        )
    } else {
        url.to_string()
    };

    let body = serde_json::json!({
        "msgtype": "markdown",
        "markdown": {
            "title": title,
            "text": md,
        }
    });

    Ok(PreparedAlertRequest {
        url: final_url,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body,
    })
}

fn percent_encode_query(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push(hex_upper(b >> 4));
                out.push(hex_upper(b & 0x0f));
            }
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => '0',
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_channel(kind: AlertChannelKind, config_json: serde_json::Value) -> AlertChannel {
        let now = Utc::now();
        AlertChannel {
            id: Uuid::now_v7(),
            namespace_id: Uuid::now_v7(),
            name: "ops".to_string(),
            kind,
            enabled: true,
            events: vec![AlertEventKind::ExecutionFailed],
            config_json,
            max_retries: 3,
            created_at: now,
            updated_at: now,
        }
    }

    fn sample_payload() -> AlertEventPayload {
        AlertEventPayload {
            event: AlertEventKind::ExecutionFailed,
            namespace: "prod".to_string(),
            job_id: Uuid::now_v7(),
            job_name: "nightly-etl".to_string(),
            execution_id: Uuid::now_v7(),
            task_instance_id: Some(Uuid::now_v7()),
            status: "failed".to_string(),
            attempt_count: Some(3),
            max_attempts: Some(3),
            error_message: Some("exit code 1".to_string()),
            occurred_at: Utc::now(),
        }
    }

    #[test]
    fn webhook_renders_json_headers_and_hmac_signature() {
        let ch = sample_channel(
            AlertChannelKind::Webhook,
            serde_json::json!({
                "url": "https://example.com/hook",
                "secret": "topsecret",
                "headers": { "X-Team": "platform" }
            }),
        );
        let req = prepare_alert_request(&ch, &sample_payload(), Utc::now()).unwrap();
        assert_eq!(req.url, "https://example.com/hook");
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k == "X-Team" && v == "platform"));
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k == "X-Schedar-Signature-256" && v.starts_with("sha256=")));
    }

    #[test]
    fn feishu_slack_and_dingtalk_templates_render_and_sign() {
        let now = Utc::now();
        let payload = sample_payload();

        let feishu = sample_channel(
            AlertChannelKind::Feishu,
            serde_json::json!({ "url": "https://open.feishu.cn/hook", "secret": "f-sec" }),
        );
        let freq = prepare_alert_request(&feishu, &payload, now).unwrap();
        assert_eq!(freq.body["msg_type"], "interactive");
        assert!(freq.body["sign"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(
            freq.body["timestamp"].as_str().unwrap(),
            now.timestamp().to_string()
        );

        let slack = sample_channel(
            AlertChannelKind::Slack,
            serde_json::json!({ "url": "https://hooks.slack.com/services/a/b/c" }),
        );
        let sreq = prepare_alert_request(&slack, &payload, now).unwrap();
        assert!(sreq.body["blocks"].is_array());
        assert!(sreq.body["text"].as_str().unwrap().contains("nightly-etl"));

        let dingtalk = sample_channel(
            AlertChannelKind::Dingtalk,
            serde_json::json!({ "url": "https://oapi.dingtalk.com/robot/send?access_token=abc", "secret": "d-sec" }),
        );
        let dreq = prepare_alert_request(&dingtalk, &payload, now).unwrap();
        assert_eq!(dreq.body["msgtype"], "markdown");
        assert!(dreq.url.contains("&timestamp="));
        assert!(dreq.url.contains("&sign="));
    }

    #[test]
    fn missing_url_errors_and_secret_is_redacted() {
        let ch = sample_channel(AlertChannelKind::Webhook, serde_json::json!({}));
        assert!(prepare_alert_request(&ch, &sample_payload(), Utc::now()).is_err());

        let redacted = redact_alert_channel_config(&serde_json::json!({
            "url": "https://example.com",
            "secret": "my-secret-value"
        }));
        assert_eq!(redacted["url"], "https://example.com");
        assert_eq!(redacted["secret"], "***");
    }
}
