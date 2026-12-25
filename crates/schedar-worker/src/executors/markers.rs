//! Shared stdout marker scanner for `::schedar:output::` and `::schedar:spawn::` lines.

use std::sync::{Arc, Mutex};

use schedar_proto::v1;
use serde::Deserialize;
use serde_json::Value;
use tracing::warn;

use crate::executors::SpawnSubtasksClient;
use crate::log_buffer::AttemptLogHandle;

pub(crate) const OUTPUT_MARKER: &str = "::schedar:output::";
pub(crate) const SPAWN_MARKER: &str = "::schedar:spawn::";

#[derive(Debug, Deserialize)]
struct SpawnMarkerPayload {
    #[serde(default)]
    batch_id: Option<String>,
    subtasks: Vec<SpawnMarkerSubtask>,
}

#[derive(Debug, Deserialize)]
struct SpawnMarkerSubtask {
    node_key: String,
    #[serde(default = "default_empty_obj")]
    params: Value,
    #[serde(default)]
    executor_config: Option<Value>,
    #[serde(default)]
    priority: i32,
}

fn default_empty_obj() -> Value {
    serde_json::json!({})
}

/// Parses a `SpawnMarkerSubtask` list from an output JSON object (`subtasks` or `body.subtasks`).
pub(crate) fn extract_subtasks_from_output(output_json: &str) -> Option<(Option<String>, Vec<v1::SubtaskSpec>)> {
    let trimmed = output_json.trim();
    if trimmed.is_empty() {
        return None;
    }
    let val: Value = serde_json::from_str(trimmed).ok()?;
    let candidate = if val.get("subtasks").is_some_and(Value::is_array) {
        val
    } else {
        let body = val.get("body")?;
        if body.get("subtasks").is_some_and(Value::is_array) {
            body.clone()
        } else {
            return None;
        }
    };

    let parsed: SpawnMarkerPayload = serde_json::from_value(candidate).ok()?;
    if parsed.subtasks.is_empty() {
        return None;
    }
    let specs = parsed
        .subtasks
        .into_iter()
        .map(|s| v1::SubtaskSpec {
            node_key: s.node_key,
            params_json: serde_json::to_string(&s.params).unwrap_or_else(|_| "{}".to_string()),
            executor_config_json: s
                .executor_config
                .map(|v| serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string()))
                .unwrap_or_default(),
            priority: s.priority,
        })
        .collect();
    Some((parsed.batch_id, specs))
}

/// Tracks stdout lines for `::schedar:output::` and `::schedar:spawn::` directives.
#[derive(Clone, Default)]
pub(crate) struct MarkerCollector {
    inner: Arc<Mutex<MarkerState>>,
}

#[derive(Default)]
struct MarkerState {
    line_buf: Vec<u8>,
    last_output: Option<String>,
    spawn_seq: usize,
    spawn_error: Option<String>,
}

impl MarkerCollector {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Feeds raw stdout bytes, handling partial chunks across line boundaries.
    pub(crate) async fn feed_bytes(
        &self,
        chunk: &[u8],
        spawn_client: Option<&SpawnSubtasksClient>,
        log: &AttemptLogHandle,
    ) {
        let mut lines = Vec::new();
        {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            st.line_buf.extend_from_slice(chunk);
            while let Some(pos) = st.line_buf.iter().position(|&b| b == b'\n') {
                let mut line_bytes: Vec<u8> = st.line_buf.drain(..=pos).collect();
                line_bytes.pop();
                if line_bytes.last() == Some(&b'\r') {
                    line_bytes.pop();
                }
                lines.push(String::from_utf8_lossy(&line_bytes).into_owned());
            }
            // Cap buffered incomplete line at 1 MiB to prevent unbounded growth.
            if st.line_buf.len() > 1024 * 1024 {
                st.line_buf.clear();
            }
        }

        for line in lines {
            self.process_line(&line, spawn_client, log).await;
        }
    }

    /// Flushes any trailing line without a newline terminator.
    pub(crate) async fn finish(
        &self,
        spawn_client: Option<&SpawnSubtasksClient>,
        log: &AttemptLogHandle,
    ) {
        let leftover = {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if st.line_buf.is_empty() {
                None
            } else {
                let bytes = std::mem::take(&mut st.line_buf);
                let mut text = String::from_utf8_lossy(&bytes).into_owned();
                if text.ends_with('\r') {
                    text.pop();
                }
                Some(text)
            }
        };
        if let Some(line) = leftover {
            self.process_line(&line, spawn_client, log).await;
        }
    }

    async fn process_line(
        &self,
        line: &str,
        spawn_client: Option<&SpawnSubtasksClient>,
        log: &AttemptLogHandle,
    ) {
        let trimmed = line.trim_start();
        if let Some(json_part) = trimmed.strip_prefix(OUTPUT_MARKER) {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            st.last_output = Some(json_part.trim().to_string());
            return;
        }

        if let Some(json_part) = trimmed.strip_prefix(SPAWN_MARKER) {
            let parsed: SpawnMarkerPayload = match serde_json::from_str(json_part.trim()) {
                Ok(p) => p,
                Err(err) => {
                    let msg = format!("invalid ::schedar:spawn:: JSON: {err}");
                    warn!("{msg}");
                    log.write_system(&format!("[schedar] {msg}\n"));
                    let mut st = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                    st.spawn_error = Some(msg);
                    return;
                }
            };
            let seq = {
                let mut st = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                st.spawn_seq += 1;
                st.spawn_seq
            };
            let Some(client) = spawn_client else {
                let msg = "cannot spawn subtasks: no active spawn client".to_string();
                log.write_system(&format!("[schedar] {msg}\n"));
                let mut st = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                st.spawn_error = Some(msg);
                return;
            };
            let batch_id = parsed
                .batch_id
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("{}-batch-{seq}", client.attempt_id()));
            let specs = parsed
                .subtasks
                .into_iter()
                .map(|s| v1::SubtaskSpec {
                    node_key: s.node_key,
                    params_json: serde_json::to_string(&s.params)
                        .unwrap_or_else(|_| "{}".to_string()),
                    executor_config_json: s
                        .executor_config
                        .map(|v| serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string()))
                        .unwrap_or_default(),
                    priority: s.priority,
                })
                .collect();

            match client.spawn(batch_id.clone(), specs).await {
                Ok(ack) if ack.accepted => {
                    log.write_system(&format!(
                        "[schedar] spawned {} subtasks (batch={batch_id})\n",
                        ack.created_task_instance_ids.len()
                    ));
                }
                Ok(ack) => {
                    let msg = format!("SpawnSubtasks rejected: {}", ack.error_message);
                    log.write_system(&format!("[schedar] {msg}\n"));
                    let mut st = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                    st.spawn_error = Some(msg);
                }
                Err(err) => {
                    let msg = format!("SpawnSubtasks failed: {err}");
                    log.write_system(&format!("[schedar] {msg}\n"));
                    let mut st = self.inner.lock().unwrap_or_else(|p| p.into_inner());
                    st.spawn_error = Some(msg);
                }
            }
        }
    }

    pub(crate) fn output_json(&self) -> String {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .last_output
            .clone()
            .unwrap_or_default()
    }

    pub(crate) fn spawn_error(&self) -> Option<String> {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .spawn_error
            .clone()
    }
}
