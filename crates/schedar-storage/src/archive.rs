//! Pluggable cold log archive store supporting local filesystem (`file://`) and S3-compatible
//! object storage (`s3://`) signed with AWS SigV4 (`AWS4-HMAC-SHA256`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::{DateTime, Utc};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::Client;
use ring::hmac;
use schedar_core::{LogStream, TaskLogChunk};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

/// Configuration for building a `LogArchiveStore` from CLI flags or environment variables.
#[derive(Debug, Clone, Default)]
pub struct LogArchiveConfig {
    /// Archive base URI (`file:///path/to/dir` or `s3://bucket/optional/prefix`).
    pub uri: String,
    /// Optional custom S3 endpoint (e.g. MinIO, Cloudflare R2, LocalStack).
    pub s3_endpoint: Option<String>,
    /// AWS region used for SigV4 signing (defaults to `"us-east-1"`).
    pub s3_region: String,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    /// Use path-style addressing (`{endpoint}/{bucket}/{key}`) instead of virtual-hosted.
    pub s3_path_style: bool,
}

/// Abstract cold object store for archived NDJSON task log files.
#[async_trait]
pub trait LogArchiveStore: Send + Sync + 'static {
    /// Uploads `data` under relative object `key` and returns its canonical archive URI.
    async fn put_object(&self, key: &str, data: Vec<u8>) -> StorageResult<String>;

    /// Reads back the raw bytes stored at canonical archive `uri`.
    async fn get_object(&self, uri: &str) -> StorageResult<Vec<u8>>;
}

/// Builds a concrete `LogArchiveStore` from `LogArchiveConfig`.
pub fn build_log_archive_store(cfg: &LogArchiveConfig) -> StorageResult<Arc<dyn LogArchiveStore>> {
    let trimmed = cfg.uri.trim();
    if let Some(path) = trimmed.strip_prefix("file://") {
        let root = if path.is_empty() { "." } else { path };
        return Ok(Arc::new(LocalFileArchiveStore::new(PathBuf::from(root))?));
    }
    if trimmed.starts_with("s3://") {
        return Ok(Arc::new(S3ArchiveStore::from_config(cfg)?));
    }
    Err(StorageError::InvalidArgument(format!(
        "unsupported log archive URI `{trimmed}` (expected file:// or s3://)"
    )))
}

#[derive(Debug, Serialize, Deserialize)]
struct ArchivedChunkLine {
    seq: i64,
    stream: LogStream,
    ts: DateTime<Utc>,
    data_b64: String,
}

/// Encodes ordered `TaskLogChunk` items into compact newline-delimited JSON bytes.
pub fn encode_log_chunks_ndjson(chunks: &[TaskLogChunk]) -> StorageResult<Vec<u8>> {
    let mut out = Vec::with_capacity(chunks.len() * 128);
    for chunk in chunks {
        let line = ArchivedChunkLine {
            seq: chunk.seq,
            stream: chunk.stream,
            ts: chunk.ts,
            data_b64: BASE64_STANDARD.encode(&chunk.data),
        };
        serde_json::to_writer(&mut out, &line)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Decodes NDJSON bytes back into `TaskLogChunk` items belonging to `attempt_id`.
pub fn decode_log_chunks_ndjson(
    attempt_id: Uuid,
    bytes: &[u8],
) -> StorageResult<Vec<TaskLogChunk>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| StorageError::Internal(format!("archived log is not valid UTF-8: {e}")))?;
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: ArchivedChunkLine = serde_json::from_str(trimmed)
            .map_err(|e| StorageError::Internal(format!("corrupt archived log line: {e}")))?;
        let data = BASE64_STANDARD
            .decode(rec.data_b64.as_bytes())
            .map_err(|e| StorageError::Internal(format!("corrupt archived log base64: {e}")))?;
        out.push(TaskLogChunk {
            attempt_id,
            seq: rec.seq,
            stream: rec.stream,
            data,
            ts: rec.ts,
        });
    }
    Ok(out)
}

// ============================================================================
// Local filesystem archive backend
// ============================================================================

/// Stores archived logs on the local filesystem rooted at `root`.
#[derive(Debug, Clone)]
pub struct LocalFileArchiveStore {
    root: PathBuf,
}

impl LocalFileArchiveStore {
    pub fn new(root: PathBuf) -> StorageResult<Self> {
        std::fs::create_dir_all(&root).map_err(|e| {
            StorageError::Internal(format!(
                "failed to create archive directory `{}`: {e}",
                root.display()
            ))
        })?;
        let canonical = std::fs::canonicalize(&root).unwrap_or(root);
        Ok(Self { root: canonical })
    }

    fn resolve_safe_path(&self, key: &str) -> StorageResult<PathBuf> {
        let rel = key.trim_start_matches('/');
        if rel.is_empty() || rel.contains("..") {
            return Err(StorageError::InvalidArgument(format!(
                "invalid archive object key `{key}`"
            )));
        }
        Ok(self.root.join(rel))
    }
}

#[async_trait]
impl LogArchiveStore for LocalFileArchiveStore {
    async fn put_object(&self, key: &str, data: Vec<u8>) -> StorageResult<String> {
        let target = self.resolve_safe_path(key)?;
        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                StorageError::Internal(format!("failed to create archive parent dir: {e}"))
            })?;
        }
        let tmp = target.with_extension(format!("tmp-{}", Uuid::now_v7()));
        tokio::fs::write(&tmp, &data).await.map_err(|e| {
            StorageError::Internal(format!("failed to write temp archive file: {e}"))
        })?;
        tokio::fs::rename(&tmp, &target).await.map_err(|e| {
            StorageError::Internal(format!("failed to move temp archive file: {e}"))
        })?;
        Ok(format!("file://{}", target.to_string_lossy()))
    }

    async fn get_object(&self, uri: &str) -> StorageResult<Vec<u8>> {
        let path_str = uri
            .strip_prefix("file://")
            .ok_or_else(|| StorageError::InvalidArgument(format!("unexpected file URI `{uri}`")))?;
        let candidate = Path::new(path_str);
        let canonical = tokio::fs::canonicalize(candidate)
            .await
            .map_err(|e| StorageError::Internal(format!("archive file not accessible: {e}")))?;
        if !canonical.starts_with(&self.root) {
            return Err(StorageError::InvalidArgument(
                "archive URI escapes configured archive root".into(),
            ));
        }
        tokio::fs::read(&canonical)
            .await
            .map_err(|e| StorageError::Internal(format!("failed to read archive file: {e}")))
    }
}

// ============================================================================
// S3-compatible archive backend with AWS SigV4 signing
// ============================================================================

/// Stores archived logs in an S3-compatible bucket using AWS SigV4 signing.
#[derive(Clone)]
pub struct S3ArchiveStore {
    client: Client,
    bucket: String,
    prefix: String,
    endpoint: Option<Url>,
    region: String,
    access_key: String,
    secret_key: String,
    path_style: bool,
}

impl S3ArchiveStore {
    pub fn from_config(cfg: &LogArchiveConfig) -> StorageResult<Self> {
        let stripped = cfg
            .uri
            .trim()
            .strip_prefix("s3://")
            .ok_or_else(|| StorageError::InvalidArgument("expected s3:// URI".into()))?;
        let (bucket, prefix) = match stripped.split_once('/') {
            Some((b, p)) => (b.trim().to_string(), p.trim_matches('/').to_string()),
            None => (stripped.trim().to_string(), String::new()),
        };
        if bucket.is_empty() {
            return Err(StorageError::InvalidArgument(
                "s3:// archive URI must include a bucket name".into(),
            ));
        }
        let access_key = cfg
            .s3_access_key
            .clone()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                StorageError::InvalidArgument("s3 log archive requires access key".into())
            })?;
        let secret_key = cfg
            .s3_secret_key
            .clone()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                StorageError::InvalidArgument("s3 log archive requires secret key".into())
            })?;
        let endpoint = match cfg.s3_endpoint.as_deref().map(str::trim) {
            Some(ep) if !ep.is_empty() => {
                let parsed = Url::parse(ep).map_err(|e| {
                    StorageError::InvalidArgument(format!("invalid S3 endpoint `{ep}`: {e}"))
                })?;
                Some(parsed)
            }
            _ => None,
        };
        let region = if cfg.s3_region.trim().is_empty() {
            "us-east-1".to_string()
        } else {
            cfg.s3_region.trim().to_string()
        };
        let path_style = cfg.s3_path_style || endpoint.is_some();
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| StorageError::Internal(format!("failed to build S3 client: {e}")))?;

        Ok(Self {
            client,
            bucket,
            prefix,
            endpoint,
            region,
            access_key,
            secret_key,
            path_style,
        })
    }

    fn full_key(&self, key: &str) -> String {
        let clean = key.trim_start_matches('/');
        if self.prefix.is_empty() {
            clean.to_string()
        } else {
            format!("{}/{clean}", self.prefix)
        }
    }

    fn object_url(&self, full_key: &str) -> StorageResult<Url> {
        let encoded_key = full_key
            .split('/')
            .map(aws_uri_encode)
            .collect::<Vec<_>>()
            .join("/");
        let url_str = if let Some(ref ep) = self.endpoint {
            let base = ep.as_str().trim_end_matches('/');
            if self.path_style {
                format!("{base}/{}/{encoded_key}", aws_uri_encode(&self.bucket))
            } else {
                let host = ep.host_str().unwrap_or("localhost");
                let port = ep.port().map(|p| format!(":{p}")).unwrap_or_default();
                format!(
                    "{}://{}.{host}{port}/{encoded_key}",
                    ep.scheme(),
                    self.bucket
                )
            }
        } else {
            format!(
                "https://{}.s3.{}.amazonaws.com/{encoded_key}",
                self.bucket, self.region
            )
        };
        Url::parse(&url_str)
            .map_err(|e| StorageError::Internal(format!("invalid constructed S3 URL: {e}")))
    }

    fn sign_headers(
        &self,
        method: &str,
        url: &Url,
        payload: &[u8],
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> HeaderMap {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = hex::encode(Sha256::digest(payload));
        let host = match url.port() {
            Some(p) => format!("{}:{p}", url.host_str().unwrap_or("")),
            None => url.host_str().unwrap_or("").to_string(),
        };

        let mut canonical_headers = format!("host:{host}\n");
        let mut signed_headers = String::from("host");
        if let Some(ct) = content_type {
            canonical_headers.push_str(&format!("content-type:{ct}\n"));
            signed_headers = format!("content-type;{signed_headers}");
        }
        canonical_headers.push_str(&format!(
            "x-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
        ));
        signed_headers.push_str(";x-amz-content-sha256;x-amz-date");

        // Ensure canonical_headers are strictly sorted alphabetically.
        let mut header_pairs = vec![
            ("host", host.as_str()),
            ("x-amz-content-sha256", payload_hash.as_str()),
            ("x-amz-date", amz_date.as_str()),
        ];
        if let Some(ct) = content_type {
            header_pairs.push(("content-type", ct));
        }
        header_pairs.sort_by_key(|(k, _)| *k);
        let canonical_headers = header_pairs
            .iter()
            .map(|(k, v)| format!("{k}:{v}\n"))
            .collect::<String>();
        let signed_headers = header_pairs
            .iter()
            .map(|(k, _)| *k)
            .collect::<Vec<_>>()
            .join(";");

        let canonical_request = format!(
            "{method}\n{}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
            url.path()
        );
        let credential_scope = format!("{date_stamp}/{}/s3/aws4_request", self.region);
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign =
            format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{req_hash}");

        let k_date = hmac_sha256(
            format!("AWS4{}", self.secret_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac_sha256(&k_date, self.region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        );

        let mut headers = HeaderMap::new();
        if let Ok(v) = HeaderValue::from_str(&amz_date) {
            headers.insert(HeaderName::from_static("x-amz-date"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&payload_hash) {
            headers.insert(HeaderName::from_static("x-amz-content-sha256"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&authorization) {
            headers.insert(HeaderName::from_static("authorization"), v);
        }
        if let Some(ct) = content_type {
            if let Ok(v) = HeaderValue::from_str(ct) {
                headers.insert(CONTENT_TYPE, v);
            }
        }
        headers
    }
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&k, msg).as_ref().to_vec()
}

fn aws_uri_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[async_trait]
impl LogArchiveStore for S3ArchiveStore {
    async fn put_object(&self, key: &str, data: Vec<u8>) -> StorageResult<String> {
        let full_key = self.full_key(key);
        let url = self.object_url(&full_key)?;
        let ct = "application/x-ndjson";
        let headers = self.sign_headers("PUT", &url, &data, Some(ct), Utc::now());

        let resp = self
            .client
            .put(url.as_str())
            .headers(headers)
            .body(data)
            .send()
            .await
            .map_err(|e| StorageError::Internal(format!("S3 PUT failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(StorageError::Internal(format!(
                "S3 PUT returned {status}: {body}"
            )));
        }

        Ok(format!("s3://{}/{full_key}", self.bucket))
    }

    async fn get_object(&self, uri: &str) -> StorageResult<Vec<u8>> {
        let stripped = uri
            .strip_prefix("s3://")
            .ok_or_else(|| StorageError::InvalidArgument(format!("unexpected s3 URI `{uri}`")))?;
        let (bucket, key) = stripped
            .split_once('/')
            .ok_or_else(|| StorageError::InvalidArgument(format!("invalid s3 URI `{uri}`")))?;
        if bucket != self.bucket {
            return Err(StorageError::InvalidArgument(format!(
                "s3 URI bucket `{bucket}` does not match configured bucket `{}`",
                self.bucket
            )));
        }
        let url = self.object_url(key)?;
        let headers = self.sign_headers("GET", &url, b"", None, Utc::now());

        let resp = self
            .client
            .get(url.as_str())
            .headers(headers)
            .send()
            .await
            .map_err(|e| StorageError::Internal(format!("S3 GET failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(StorageError::Internal(format!(
                "S3 GET returned {status}: {body}"
            )));
        }

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| StorageError::Internal(format!("S3 GET body read failed: {e}")))?;
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn local_file_archive_and_ndjson_roundtrip() {
        let dir = TempDir::new().unwrap();
        let store = LocalFileArchiveStore::new(dir.path().to_path_buf()).unwrap();
        let attempt_id = Uuid::now_v7();
        let chunks = vec![
            TaskLogChunk {
                attempt_id,
                seq: 1,
                stream: LogStream::Stdout,
                data: b"line 1\n".to_vec(),
                ts: Utc::now(),
            },
            TaskLogChunk {
                attempt_id,
                seq: 2,
                stream: LogStream::Stderr,
                data: b"err 2\n".to_vec(),
                ts: Utc::now(),
            },
        ];

        let encoded = encode_log_chunks_ndjson(&chunks).unwrap();
        let uri = store
            .put_object(&format!("logs/ex/{attempt_id}.ndjson"), encoded)
            .await
            .unwrap();
        assert!(uri.starts_with("file://"));

        let loaded = store.get_object(&uri).await.unwrap();
        let decoded = decode_log_chunks_ndjson(attempt_id, &loaded).unwrap();
        assert_eq!(decoded, chunks);

        // Path traversal rejected.
        assert!(store
            .put_object("../escape.txt", b"no".to_vec())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn s3_sigv4_put_and_get_against_mock_server() {
        use std::collections::HashMap;
        use std::sync::Mutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let auth_seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let obj_c = objects.clone();
        let auth_c = auth_seen.clone();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap();
                let raw = &buf[..n];
                let header_end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
                let head = String::from_utf8_lossy(&raw[..header_end]);
                let body = raw[header_end + 4..].to_vec();
                let mut lines = head.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let path = parts.next().unwrap_or("").to_string();
                for line in lines {
                    if line.to_ascii_lowercase().starts_with("authorization:") {
                        *auth_c.lock().unwrap() = Some(line.to_string());
                    }
                }
                if method == "PUT" {
                    obj_c.lock().unwrap().insert(path, body);
                    let _ = socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .await;
                } else {
                    let data = obj_c
                        .lock()
                        .unwrap()
                        .get(&path)
                        .cloned()
                        .unwrap_or_default();
                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", data.len());
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.write_all(&data).await;
                }
            }
        });

        let store = S3ArchiveStore::from_config(&LogArchiveConfig {
            uri: "s3://schedar-logs/prod".to_string(),
            s3_endpoint: Some(format!("http://{addr}")),
            s3_region: "us-east-1".to_string(),
            s3_access_key: Some("AKIAEXAMPLE".to_string()),
            s3_secret_key: Some("secretkey".to_string()),
            s3_path_style: true,
        })
        .unwrap();

        let uri = store
            .put_object("logs/e1/a1.ndjson", b"{\"seq\":1}\n".to_vec())
            .await
            .unwrap();
        assert_eq!(uri, "s3://schedar-logs/prod/logs/e1/a1.ndjson");
        let got = store.get_object(&uri).await.unwrap();
        assert_eq!(got, b"{\"seq\":1}\n");
        let _ = server.await;
        let auth = auth_seen.lock().unwrap().clone().unwrap();
        assert!(auth.contains("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/"));
    }
}
