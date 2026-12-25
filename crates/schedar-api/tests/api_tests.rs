mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use schedar_api::{build_router, AppState, AuthConfig};
use schedar_core::{new_id, LogStream, MasterKey, TaskAttemptStatus, TaskLogChunk};
use schedar_storage::{NewLogChunk, Storage};
use tower::ServiceExt;

use common::{MockStorage, TestBridge};

async fn read_json(resp: axum::response::Response) -> serde_json::Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn health_metrics_openapi_and_embedded_ui() {
    let storage = Arc::new(MockStorage::default());
    storage.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(AppState::new(storage, bridge));

    let resp = app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["status"], "ok");

    let resp = app
        .clone()
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["status"], "ready");

    let resp = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("schedar_jobs_total"));

    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let doc = read_json(resp).await;
    assert_eq!(doc["info"]["title"], "Schedar Control Plane API");
    assert!(doc["paths"]["/api/v1/jobs"].is_object());

    // Embedded Web UI index.html and Vite hashed JS bundle
    let resp = app
        .clone()
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/html"));
    assert_eq!(
        resp.headers()
            .get("cache-control")
            .unwrap()
            .to_str()
            .unwrap(),
        "no-cache"
    );
    let html = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    let script_marker = "src=\"";
    let start = html
        .find(script_marker)
        .expect("index.html should reference a JS bundle")
        + script_marker.len();
    let end = start + html[start..].find('"').expect("closing quote");
    let raw_src = &html[start..end];
    let asset_path = format!(
        "/{}",
        raw_src.trim_start_matches("./").trim_start_matches('/')
    );

    let resp = app
        .clone()
        .oneshot(Request::get(&asset_path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("javascript"));
    assert!(resp
        .headers()
        .get("cache-control")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("immutable"));

    // Missing static asset returns 404 (not SPA HTML)
    let resp = app
        .clone()
        .oneshot(
            Request::get("/assets/does-not-exist.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Client-side route falls back to index.html
    let resp = app
        .clone()
        .oneshot(Request::get("/jobs").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/html"));

    // Unknown API path returns JSON 404 (not SPA HTML)
    let resp = app
        .oneshot(
            Request::get("/api/v1/does-not-exist")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(read_json(resp).await["code"], "not_found");
}

#[tokio::test]
async fn job_crud_trigger_cancel_and_stats() {
    let storage = Arc::new(MockStorage::default());
    storage.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(AppState::new(storage.clone(), bridge.clone()));

    let payload = serde_json::json!({
        "namespace": "default",
        "name": "heartbeat-job",
        "description": "prints ok",
        "enabled": true,
        "schedule_kind": "cron",
        "cron_expr": "*/5 * * * *",
        "timezone": "Asia/Shanghai",
        "concurrency_policy": "allow",
        "executor_type": "shell",
        "executor_config": { "command": "echo", "args": ["ok"] },
        "target_group": "default",
        "target_tags": ["linux"],
        "timeout_ms": 30000,
        "max_attempts": 2,
        "retry_backoff_ms": 5000
    });

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created = read_json(resp).await;
    let job_id = created["id"].as_str().unwrap().to_string();
    assert!(created["next_fire_at"].is_string());

    // List jobs
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/jobs?namespace=default")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["items"].as_array().unwrap().len(), 1);

    // Disable & re-enable
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_id}/disable"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["enabled"], false);

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_id}/enable"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let enabled_job = read_json(resp).await;
    assert_eq!(enabled_job["enabled"], true);
    assert!(enabled_job["next_fire_at"].is_string());

    // Trigger job manually
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_id}/trigger"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"params":{"env":"dev"}}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let exec = read_json(resp).await;
    let exec_id = exec["id"].as_str().unwrap().to_string();
    assert_eq!(*bridge.ready_notifies.lock().unwrap(), 1);

    // Stats endpoint matches UI contract
    let resp = app
        .clone()
        .oneshot(Request::get("/api/v1/stats").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let stats = read_json(resp).await;
    assert_eq!(stats["namespaces"], 1);
    assert_eq!(stats["jobs_total"], 1);
    assert_eq!(stats["jobs_enabled"], 1);
    assert_eq!(stats["executions_running"], 1);
    assert!(stats["executions_last_24h"]["succeeded"].is_number());

    // Cancel execution triggers bridge dispatch_cancel
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/executions/{exec_id}/cancel"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["execution"]["status"], "canceling");
    assert_eq!(bridge.cancels.lock().unwrap().len(), 1);

    // Delete job
    let resp = app
        .oneshot(
            Request::delete(format!("/api/v1/jobs/{job_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn sse_log_stream_flushes_history_dedups_and_closes_on_done() {
    let storage = Arc::new(MockStorage::default());
    let bridge = Arc::new(TestBridge::default());
    let attempt_id = new_id();
    let now = Utc::now();

    storage
        .append_log_chunks(
            attempt_id,
            &[
                NewLogChunk {
                    seq: 1,
                    stream: LogStream::Stdout,
                    data: b"line 1\n".to_vec(),
                    ts: now,
                },
                NewLogChunk {
                    seq: 2,
                    stream: LogStream::Stderr,
                    data: b"line 2\n".to_vec(),
                    ts: now,
                },
            ],
        )
        .await
        .unwrap();

    let log_tx = bridge.log_sender(attempt_id);
    let done_tx = bridge.done_sender(attempt_id);

    let app = build_router(AppState::new(storage, bridge));
    let resp = app
        .oneshot(
            Request::get(format!(
                "/api/v1/attempts/{attempt_id}/logs/stream?after_seq=0"
            ))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Emit duplicate seq 2 (must be deduped), live seq 3, then done.
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let _ = log_tx.send(TaskLogChunk {
            attempt_id,
            seq: 2,
            stream: LogStream::Stderr,
            data: b"line 2 dup\n".to_vec(),
            ts: now,
        });
        let _ = log_tx.send(TaskLogChunk {
            attempt_id,
            seq: 3,
            stream: LogStream::Stdout,
            data: b"line 3\n".to_vec(),
            ts: now,
        });
        let _ = done_tx.send(TaskAttemptStatus::Succeeded);
    });

    let body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("event: log"));
    assert!(body.contains("line 1"));
    assert!(body.contains("line 2"));
    assert!(!body.contains("line 2 dup"));
    assert!(body.contains("line 3"));
    assert!(body.contains("event: done"));
    assert!(body.contains(r#""status":"succeeded""#));
}

#[tokio::test]
async fn job_validation_supports_v02_policies_and_rejects_invalid_inputs() {
    let storage = Arc::new(MockStorage::default());
    storage.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(AppState::new(storage, bridge));

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "name": "shard-queue-job",
                        "schedule_kind": "cron",
                        "cron_expr": "*/5 * * * *",
                        "misfire_policy": "fire_all",
                        "misfire_grace_ms": 30000,
                        "max_misfire_catchup": 5,
                        "concurrency_policy": "queue",
                        "dispatch_mode": "shard",
                        "shard_total": 4,
                        "executor_type": "shell",
                        "executor_config": { "command": "echo", "args": ["ok"] }
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created = read_json(resp).await;
    assert_eq!(created["misfire_policy"], "fire_all");
    assert_eq!(created["misfire_grace_ms"], 30000);
    assert_eq!(created["max_misfire_catchup"], 5);
    assert_eq!(created["concurrency_policy"], "queue");
    assert_eq!(created["dispatch_mode"], "shard");
    assert_eq!(created["shard_total"], 4);

    // Reject unimplemented map_reduce dispatch_mode.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "name": "mr-job",
                        "schedule_kind": "none",
                        "dispatch_mode": "map_reduce",
                        "executor_type": "shell",
                        "executor_config": { "command": "echo", "args": ["ok"] }
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Reject negative misfire_grace_ms.
    let resp = app
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "name": "bad-grace-job",
                        "schedule_kind": "none",
                        "misfire_grace_ms": -1,
                        "executor_type": "shell",
                        "executor_config": { "command": "echo", "args": ["ok"] }
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn auth_rbac_secrets_api_keys_and_audit_logs() {
    let storage = Arc::new(MockStorage::default());
    storage.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let master_key = Arc::new(MasterKey::generate().unwrap());

    let app = build_router(
        AppState::new(storage, bridge)
            .with_auth(AuthConfig::new(true, Some("admin-bootstrap".to_string())))
            .with_secret_master_key(Some(master_key)),
    );

    // 1. Probes remain public; API routes require Bearer token.
    let resp = app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(Request::get("/api/v1/jobs").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Bootstrap admin creates viewer and operator API keys.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", "Bearer admin-bootstrap")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"viewer-key","role":"viewer"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let viewer_token = read_json(resp).await["token"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", "Bearer admin-bootstrap")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"op-key","role":"operator"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let op_token = read_json(resp).await["token"].as_str().unwrap().to_string();

    // 3. Admin creates secret (response must never leak plaintext value) and job.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/secrets")
                .header("authorization", "Bearer admin-bootstrap")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"name":"DB_PASS","value":"super-secret-xyz","description":"db"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let secret_text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!secret_text.contains("super-secret-xyz"));
    assert!(secret_text.contains("DB_PASS"));

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", "Bearer admin-bootstrap")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "name": "sec-job",
                        "schedule_kind": "none",
                        "secret_refs": ["DB_PASS"],
                        "executor_type": "shell",
                        "executor_config": { "script": "echo ok" }
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let job_id = read_json(resp).await["id"].as_str().unwrap().to_string();

    // 4. Viewer can read jobs and auth/me, but cannot trigger or create jobs.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/auth/me")
                .header("authorization", format!("Bearer {viewer_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["role"], "viewer");

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_id}/trigger"))
                .header("authorization", format!("Bearer {viewer_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/audit-logs")
                .header("authorization", format!("Bearer {viewer_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // 5. Operator can trigger jobs, but cannot create jobs or read audit logs.
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_id}/trigger"))
                .header("authorization", format!("Bearer {op_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", format!("Bearer {op_token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"name":"denied","schedule_kind":"none","executor_type":"shell","executor_config":{"script":"echo"}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // 6. Admin can inspect audit logs covering all mutations.
    let resp = app
        .oneshot(
            Request::get("/api/v1/audit-logs")
                .header("authorization", "Bearer admin-bootstrap")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let logs = read_json(resp).await;
    let items = logs["items"].as_array().unwrap();
    assert!(items.iter().any(|l| l["action"] == "secret.upsert"));
    assert!(items.iter().any(|l| l["action"] == "job.create"));
    assert!(items.iter().any(|l| l["action"] == "job.trigger"));
    assert!(items.iter().any(|l| l["action"] == "api_key.create"));
}

#[tokio::test]
async fn alert_channel_crud_redacts_secret_and_enforces_rbac() {
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    let storage = Arc::new(store);
    let bridge = Arc::new(TestBridge::default());
    let auth = AuthConfig::new(true, Some("admin-tok".to_string()));
    let app = build_router(AppState::new(storage, bridge).with_auth(auth));

    // Unauthenticated rejected.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/alerts/channels")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Create channel as admin.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/alerts/channels")
                .header("authorization", "Bearer admin-tok")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "namespace":"default",
                        "name":"ops-feishu",
                        "kind":"feishu",
                        "enabled":true,
                        "events":["execution_failed","retry_exhausted"],
                        "config_json":{"url":"https://open.feishu.cn/open-apis/bot/v2/hook/abc","secret":"real-secret"},
                        "max_retries":4
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created = read_json(resp).await;
    let id = created["id"].as_str().unwrap().to_string();
    assert_eq!(created["config_json"]["secret"], "***");

    // Update omitting secret preserves existing secret and returns redacted placeholder.
    let resp = app
        .clone()
        .oneshot(
            Request::put(format!("/api/v1/alerts/channels/{id}"))
                .header("authorization", "Bearer admin-tok")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{
                        "name":"ops-feishu-renamed",
                        "config_json":{"url":"https://open.feishu.cn/open-apis/bot/v2/hook/xyz","secret":"***"}
                    }"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let updated = read_json(resp).await;
    assert_eq!(updated["name"], "ops-feishu-renamed");
    assert_eq!(updated["config_json"]["secret"], "***");

    // List & delete.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/alerts/channels?namespace=default")
                .header("authorization", "Bearer admin-tok")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let listed = read_json(resp).await;
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);

    let resp = app
        .oneshot(
            Request::delete(format!("/api/v1/alerts/channels/{id}"))
                .header("authorization", "Bearer admin-tok")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
}
