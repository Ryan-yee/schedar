use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aho_corasick::{AhoCorasick, MatchKind};
use base64::engine::general_purpose::{
    STANDARD as BASE64_STANDARD, STANDARD_NO_PAD as BASE64_STANDARD_NO_PAD,
    URL_SAFE as BASE64_URL_SAFE, URL_SAFE_NO_PAD as BASE64_URL_SAFE_NO_PAD,
};
use base64::Engine;
use chrono::Utc;
use schedar_core::{DEFAULT_LOG_CHUNK_BYTES, DEFAULT_LOG_FLUSH_MS};
use schedar_proto::v1;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Replacement token substituted for redacted secret values.
pub const REDACTION_MASK: &str = "***REDACTED***";

/// Multi-pattern secret redactor matching raw secrets and Base64-encoded variants.
#[derive(Debug, Clone)]
pub struct SecretRedactor {
    matcher: Option<AhoCorasick>,
}

impl SecretRedactor {
    /// Builds a redactor from the provided secret values map.
    pub fn from_secrets<S: AsRef<str>>(secrets: &HashMap<String, S>) -> Self {
        Self::from_values(secrets.values().map(AsRef::as_ref))
    }

    /// Builds a redactor from an iterator of plaintext secret values.
    pub fn from_values<'a, I>(values: I) -> Self
    where
        I: IntoIterator<Item = &'a str>,
    {
        let mut patterns: HashSet<Vec<u8>> = HashSet::new();
        for value in values {
            if value.is_empty() {
                continue;
            }
            let raw = value.as_bytes();
            patterns.insert(raw.to_vec());

            // Include common Base64 encodings (padded & unpadded, standard & URL-safe).
            for encoded in [
                BASE64_STANDARD.encode(raw),
                BASE64_STANDARD_NO_PAD.encode(raw),
                BASE64_URL_SAFE.encode(raw),
                BASE64_URL_SAFE_NO_PAD.encode(raw),
            ] {
                if !encoded.is_empty() {
                    patterns.insert(encoded.into_bytes());
                }
            }
        }

        if patterns.is_empty() {
            return Self { matcher: None };
        }

        let pattern_list: Vec<Vec<u8>> = patterns.into_iter().collect();
        let matcher = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&pattern_list)
            .ok();

        Self { matcher }
    }

    /// Redacts matching secret occurrences in an arbitrary byte slice.
    pub fn redact_bytes(&self, input: &[u8]) -> Vec<u8> {
        let Some(ref matcher) = self.matcher else {
            return input.to_vec();
        };
        let mut out = Vec::with_capacity(input.len());
        matcher.replace_all_with_bytes(input, &mut out, |_, _, dst| {
            dst.extend_from_slice(REDACTION_MASK.as_bytes());
            true
        });
        out
    }

    /// Redacts matching secret occurrences in a UTF-8 string.
    pub fn redact_str(&self, input: &str) -> String {
        if self.matcher.is_none() {
            return input.to_string();
        }
        let redacted = self.redact_bytes(input.as_bytes());
        String::from_utf8_lossy(&redacted).into_owned()
    }
}

/// Snapshot of per-attempt log counters reported in `TaskExecutionMetrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptLogMetrics {
    pub stdout_bytes: u64,
    pub stderr_bytes: u64,
    pub dropped_log_chunks: u64,
    pub truncated: bool,
}

/// Tuning parameters for per-attempt log chunking and capping.
#[derive(Debug, Clone, Copy)]
pub struct LogBufferConfig {
    pub max_bytes_per_attempt: usize,
    pub max_chunk_bytes: usize,
    pub flush_interval: Duration,
}

impl LogBufferConfig {
    pub fn new(max_bytes_per_attempt: usize) -> Self {
        Self {
            max_bytes_per_attempt,
            max_chunk_bytes: DEFAULT_LOG_CHUNK_BYTES,
            flush_interval: Duration::from_millis(DEFAULT_LOG_FLUSH_MS),
        }
    }
}

struct AttemptLogState {
    attempt_id: String,
    redactor: SecretRedactor,
    config: LogBufferConfig,
    log_tx: mpsc::Sender<v1::LogBatch>,
    next_seq: i64,
    emitted_bytes: usize,
    truncated: bool,
    pending_stream: Option<v1::LogStream>,
    pending_bytes: Vec<u8>,
}

impl AttemptLogState {
    fn build_chunk(&mut self, stream: v1::LogStream, data: Vec<u8>) -> v1::LogChunk {
        let seq = self.next_seq;
        self.next_seq += 1;
        v1::LogChunk {
            seq,
            stream: stream as i32,
            timestamp_ms: Utc::now().timestamp_millis(),
            data,
        }
    }

    fn send_batch(&self, chunks: Vec<v1::LogChunk>) -> u64 {
        let chunk_count = chunks.len() as u64;
        let seq_start = chunks.first().map(|c| c.seq).unwrap_or(self.next_seq);
        let batch = v1::LogBatch {
            attempt_id: self.attempt_id.clone(),
            seq_start,
            chunks,
        };
        // Non-blocking send: high-volume logs must never stall control messages.
        match self.log_tx.try_send(batch) {
            Ok(()) => 0,
            Err(_) => chunk_count,
        }
    }
}

/// Cloneable handle used by task executors to emit redacted, batched, capped logs.
#[derive(Clone)]
pub struct AttemptLogHandle {
    state: Arc<Mutex<AttemptLogState>>,
    stdout_bytes: Arc<AtomicU64>,
    stderr_bytes: Arc<AtomicU64>,
    dropped_log_chunks: Arc<AtomicU64>,
    redactor: SecretRedactor,
    flush_interval: Duration,
}

impl AttemptLogHandle {
    /// Creates a new per-attempt log handle backed by the shared bounded log queue.
    pub fn new(
        attempt_id: String,
        redactor: SecretRedactor,
        config: LogBufferConfig,
        log_tx: mpsc::Sender<v1::LogBatch>,
    ) -> Self {
        let flush_interval = config.flush_interval;
        let state = AttemptLogState {
            attempt_id,
            redactor: redactor.clone(),
            config,
            log_tx,
            next_seq: 1,
            emitted_bytes: 0,
            truncated: false,
            pending_stream: None,
            pending_bytes: Vec::new(),
        };
        Self {
            state: Arc::new(Mutex::new(state)),
            stdout_bytes: Arc::new(AtomicU64::new(0)),
            stderr_bytes: Arc::new(AtomicU64::new(0)),
            dropped_log_chunks: Arc::new(AtomicU64::new(0)),
            redactor,
            flush_interval,
        }
    }

    /// Spawns a background periodic flusher returning a guard handle to stop & drain it.
    pub fn start_flusher(&self) -> AttemptLogFlusher {
        let cancel = CancellationToken::new();
        let cancel_child = cancel.clone();
        let handle = self.clone();
        let interval_dur = self.flush_interval.max(Duration::from_millis(10));
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval_dur);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Skip immediate first tick.
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = cancel_child.cancelled() => break,
                    _ = ticker.tick() => handle.flush(),
                }
            }
        });
        AttemptLogFlusher { cancel, task }
    }

    /// Appends stdout/stderr bytes for this attempt.
    pub fn write(&self, stream: v1::LogStream, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        match stream {
            v1::LogStream::Stdout => {
                self.stdout_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            v1::LogStream::Stderr => {
                self.stderr_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            v1::LogStream::System => {
                self.write_system(&String::from_utf8_lossy(bytes));
                return;
            }
            v1::LogStream::Unspecified => return,
        }

        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.push_and_count_dropped(&mut state, stream, bytes)
        };
        if dropped > 0 {
            self.dropped_log_chunks
                .fetch_add(dropped, Ordering::Relaxed);
        }
    }

    fn push_and_count_dropped(
        &self,
        state: &mut AttemptLogState,
        stream: v1::LogStream,
        bytes: &[u8],
    ) -> u64 {
        if bytes.is_empty() || state.truncated {
            return 0;
        }

        let mut total_dropped = 0u64;
        if let Some(active) = state.pending_stream {
            if active != stream && !state.pending_bytes.is_empty() {
                total_dropped += self.flush_pending_inner(state);
            }
        }
        state.pending_stream = Some(stream);
        state.pending_bytes.extend_from_slice(bytes);

        if state.pending_bytes.len() >= state.config.max_chunk_bytes {
            total_dropped += self.flush_pending_inner(state);
        }
        total_dropped
    }

    fn flush_pending_inner(&self, state: &mut AttemptLogState) -> u64 {
        let Some(stream) = state.pending_stream.take() else {
            return 0;
        };
        if state.pending_bytes.is_empty() {
            return 0;
        }
        let raw = std::mem::take(&mut state.pending_bytes);
        if state.truncated {
            return 0;
        }

        let redacted = state.redactor.redact_bytes(&raw);
        let remaining = state
            .config
            .max_bytes_per_attempt
            .saturating_sub(state.emitted_bytes);
        if remaining == 0 {
            return self.emit_truncation_notice_inner(state);
        }

        let (slice, hit_cap) = if redacted.len() > remaining {
            (&redacted[..remaining], true)
        } else {
            (redacted.as_slice(), false)
        };

        let mut chunks = Vec::new();
        let chunk_size = state.config.max_chunk_bytes.max(1);
        for part in slice.chunks(chunk_size) {
            chunks.push(state.build_chunk(stream, part.to_vec()));
            state.emitted_bytes += part.len();
        }

        let mut dropped = 0u64;
        if !chunks.is_empty() {
            dropped += state.send_batch(chunks);
        }
        if hit_cap {
            dropped += self.emit_truncation_notice_inner(state);
        }
        dropped
    }

    fn emit_truncation_notice_inner(&self, state: &mut AttemptLogState) -> u64 {
        if state.truncated {
            return 0;
        }
        state.truncated = true;
        state.pending_bytes.clear();
        state.pending_stream = None;

        let msg = format!(
            "[schedar] log output truncated: exceeded per-attempt limit of {} bytes\n",
            state.config.max_bytes_per_attempt
        );
        let chunk = state.build_chunk(v1::LogStream::System, msg.into_bytes());
        state.send_batch(vec![chunk])
    }

    /// Emits a `LOG_STREAM_SYSTEM` informational message (redacted).
    pub fn write_system(&self, message: &str) {
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut d = 0u64;
            if !state.pending_bytes.is_empty() {
                d += self.flush_pending_inner(&mut state);
            }
            let redacted = state.redactor.redact_bytes(message.as_bytes());
            let mut chunks = Vec::new();
            let chunk_size = state.config.max_chunk_bytes.max(1);
            for part in redacted.chunks(chunk_size) {
                chunks.push(state.build_chunk(v1::LogStream::System, part.to_vec()));
            }
            if !chunks.is_empty() {
                d += state.send_batch(chunks);
            }
            d
        };
        if dropped > 0 {
            self.dropped_log_chunks
                .fetch_add(dropped, Ordering::Relaxed);
        }
    }

    /// Flushes any buffered bytes into outbound `LogBatch` frames.
    pub fn flush(&self) {
        let dropped = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.flush_pending_inner(&mut state)
        };
        if dropped > 0 {
            self.dropped_log_chunks
                .fetch_add(dropped, Ordering::Relaxed);
        }
    }

    /// Redacts a string using this attempt's secret redactor.
    pub fn redact_str(&self, input: &str) -> String {
        self.redactor.redact_str(input)
    }

    /// Returns current log byte and drop counters for this attempt.
    pub fn metrics(&self) -> AttemptLogMetrics {
        let truncated = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .truncated;
        AttemptLogMetrics {
            stdout_bytes: self.stdout_bytes.load(Ordering::Relaxed),
            stderr_bytes: self.stderr_bytes.load(Ordering::Relaxed),
            dropped_log_chunks: self.dropped_log_chunks.load(Ordering::Relaxed),
            truncated,
        }
    }
}

/// Handle controlling the periodic background flusher for an attempt.
pub struct AttemptLogFlusher {
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl AttemptLogFlusher {
    /// Stops the periodic flusher and waits for its exit.
    pub async fn stop(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_raw_and_base64_secrets() {
        let secret = "s3cr3t-token-value-42";
        let mut secrets = HashMap::new();
        secrets.insert("API_TOKEN".to_string(), secret.to_string());
        let redactor = SecretRedactor::from_secrets(&secrets);

        let b64_std = BASE64_STANDARD.encode(secret.as_bytes());
        let b64_nopad = BASE64_STANDARD_NO_PAD.encode(secret.as_bytes());
        let b64_url = BASE64_URL_SAFE_NO_PAD.encode(secret.as_bytes());

        let input = format!("raw={secret} std={b64_std} nopad={b64_nopad} url={b64_url} safe=ok");
        let output = redactor.redact_str(&input);

        assert!(!output.contains(secret));
        assert!(!output.contains(&b64_std));
        assert!(!output.contains(&b64_nopad));
        assert!(!output.contains(&b64_url));
        assert_eq!(output.matches(REDACTION_MASK).count(), 4);
        assert!(output.ends_with("safe=ok"));
    }

    #[test]
    fn empty_secret_values_are_ignored() {
        let mut secrets = HashMap::new();
        secrets.insert("EMPTY".to_string(), String::new());
        let redactor = SecretRedactor::from_secrets(&secrets);
        assert_eq!(redactor.redact_str("hello world"), "hello world");
    }

    #[tokio::test]
    async fn truncates_logs_at_cap_and_emits_single_system_notice() {
        let (tx, mut rx) = mpsc::channel(32);
        let config = LogBufferConfig {
            max_bytes_per_attempt: 100,
            max_chunk_bytes: 32,
            flush_interval: Duration::from_millis(50),
        };
        let handle = AttemptLogHandle::new(
            "attempt-1".to_string(),
            SecretRedactor::from_values(std::iter::empty()),
            config,
            tx,
        );

        handle.write(v1::LogStream::Stdout, &[b'a'; 60]);
        handle.write(v1::LogStream::Stdout, &[b'b'; 80]);
        handle.write(v1::LogStream::Stderr, &[b'c'; 50]);
        handle.flush();

        let mut chunks = Vec::new();
        while let Ok(batch) = rx.try_recv() {
            chunks.extend(batch.chunks);
        }

        let stdout_total: usize = chunks
            .iter()
            .filter(|c| c.stream == v1::LogStream::Stdout as i32)
            .map(|c| c.data.len())
            .sum();
        let system_chunks: Vec<_> = chunks
            .iter()
            .filter(|c| c.stream == v1::LogStream::System as i32)
            .collect();

        assert_eq!(stdout_total, 100);
        assert_eq!(system_chunks.len(), 1);
        let notice = String::from_utf8_lossy(&system_chunks[0].data);
        assert!(notice.contains("truncated"));
        assert!(handle.metrics().truncated);
        assert_eq!(handle.metrics().stdout_bytes, 140);
        assert_eq!(handle.metrics().stderr_bytes, 50);
    }

    #[tokio::test]
    async fn dropped_chunks_counter_increments_when_queue_is_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let config = LogBufferConfig {
            max_bytes_per_attempt: 1024 * 1024,
            max_chunk_bytes: 16,
            flush_interval: Duration::from_millis(50),
        };
        let handle = AttemptLogHandle::new(
            "attempt-2".to_string(),
            SecretRedactor::from_values(std::iter::empty()),
            config,
            tx,
        );

        handle.write(v1::LogStream::Stdout, &[b'x'; 20]);
        handle.write(v1::LogStream::Stdout, &[b'y'; 20]);
        handle.flush();

        let metrics = handle.metrics();
        assert!(metrics.dropped_log_chunks >= 1);
        // Drain one batch to confirm channel remained non-blocking and usable.
        let batch = rx.try_recv().expect("first batch should be queued");
        assert!(!batch.chunks.is_empty());
    }
}
