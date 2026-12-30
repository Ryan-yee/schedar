mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use schedar_api::{build_router, AppState, AuthConfig};
use schedar_core::{new_id, LogStream, MasterKey, MasterKeyRing, TaskAttemptStatus, TaskLogChunk};
use schedar_storage::{ExecutionStore, JobStore, NamespaceStore, NewLogChunk, WorkerStore};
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
async fn sse_log_stream_immediately_closes_for_already_terminal_attempt() {
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();

    let job = store
        .create_job(schedar_storage::CreateJob {
            namespace_id: ns.id,
            name: "fast-job".to_string(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".to_string(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: schedar_core::ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo done" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Normal,
            shard_total: 1,
            target_group: "default".to_string(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();
    store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();
    let (w, _) = store
        .upsert_worker_register(schedar_storage::RegisterWorkerRequest {
            worker_key: "w-sse-done".to_string(),
            worker_group: "default".to_string(),
            hostname: "localhost".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            tags: vec![],
            executors: vec![schedar_core::ExecutorType::Shell],
            capabilities: vec!["exec:shell".to_string()],
            version: "0.3.1".to_string(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s1".to_string(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[schedar_core::ExecutorType::Shell],
            &[],
            1,
            30,
        )
        .await
        .unwrap();
    let att_id = claimed[0].attempt.id;
    store
        .append_log_chunks(
            att_id,
            &[NewLogChunk {
                seq: 1,
                stream: LogStream::Stdout,
                data: b"finished fast\n".to_vec(),
                ts: Utc::now(),
            }],
        )
        .await
        .unwrap();
    store
        .complete_task_attempt(schedar_storage::CompleteTaskRequest {
            task_instance_id: claimed[0].task_instance.id,
            attempt_id: att_id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now(),
            retry_ready_at: None,
        })
        .await
        .unwrap();

    // Open SSE without sending any live broadcast event; it must flush logs and emit done.
    let app = build_router(AppState::new(
        Arc::new(store),
        Arc::new(TestBridge::default()),
    ));
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        app.oneshot(
            Request::get(format!("/api/v1/attempts/{att_id}/logs/stream?after_seq=0"))
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("SSE response timed out")
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = String::from_utf8(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            resp.into_body().collect(),
        )
        .await
        .expect("SSE stream did not close for terminal attempt")
        .unwrap()
        .to_bytes()
        .to_vec(),
    )
    .unwrap();
    assert!(body.contains("event: log"));
    assert!(body.contains("finished fast"));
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

    // Accept map_reduce dispatch_mode.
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
    assert_eq!(resp.status(), StatusCode::CREATED);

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
    let master_key = Arc::new(MasterKeyRing::from_master_key(
        MasterKey::generate().unwrap(),
    ));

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

#[tokio::test]
async fn log_api_reads_back_archived_logs_after_db_purge() {
    let dir = tempfile::TempDir::new().unwrap();
    let archive =
        Arc::new(schedar_storage::LocalFileArchiveStore::new(dir.path().to_path_buf()).unwrap());
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();

    let job = store
        .create_job(schedar_storage::CreateJob {
            namespace_id: ns.id,
            name: "arch-job".to_string(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".to_string(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: schedar_core::ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo hi" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Normal,
            shard_total: 1,
            target_group: "default".to_string(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();
    let (exec, _tasks) = store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();
    let (w, _) = store
        .upsert_worker_register(schedar_storage::RegisterWorkerRequest {
            worker_key: "w-arch".to_string(),
            worker_group: "default".to_string(),
            hostname: "localhost".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            tags: vec![],
            executors: vec![schedar_core::ExecutorType::Shell],
            capabilities: vec!["exec:shell".to_string()],
            version: "0.2.0".to_string(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s1".to_string(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[schedar_core::ExecutorType::Shell],
            &[],
            1,
            30,
        )
        .await
        .unwrap();
    let att_id = claimed[0].attempt.id;
    store
        .append_log_chunks(
            att_id,
            &[NewLogChunk {
                seq: 1,
                stream: LogStream::Stdout,
                data: b"archived hello\n".to_vec(),
                ts: Utc::now(),
            }],
        )
        .await
        .unwrap();
    store
        .complete_task_attempt(schedar_storage::CompleteTaskRequest {
            task_instance_id: claimed[0].task_instance.id,
            attempt_id: att_id,
            status: TaskAttemptStatus::Succeeded,
            exit_code: Some(0),
            error_code: None,
            error_message: None,
            output_json: None,
            metrics_json: None,
            finished_at: Utc::now() - chrono::Duration::seconds(7200),
            retry_ready_at: None,
        })
        .await
        .unwrap();

    // Archive and purge DB chunks.
    let chunks = store.list_log_chunks(att_id, None, 100).await.unwrap();
    let encoded = schedar_storage::encode_log_chunks_ndjson(&chunks).unwrap();
    let uri = schedar_storage::LogArchiveStore::put_object(
        archive.as_ref(),
        &format!("logs/{}/{att_id}.ndjson", exec.id),
        encoded,
    )
    .await
    .unwrap();
    assert!(store
        .mark_attempt_logs_archived(att_id, &uri)
        .await
        .unwrap());
    assert!(store
        .list_log_chunks(att_id, None, 100)
        .await
        .unwrap()
        .is_empty());

    // API serves archived log transparently.
    let storage = Arc::new(store);
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(AppState::new(storage, bridge).with_log_archive(Some(archive)));
    let resp = app
        .oneshot(
            Request::get(format!("/api/v1/attempts/{att_id}/logs"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_json(resp).await;
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["text"], "archived hello\n");
}

#[tokio::test]
async fn workflow_crud_validation_version_bump_trigger_and_rbac() {
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(
        AppState::new(Arc::new(store), bridge.clone())
            .with_auth(AuthConfig::new(true, Some("wf-admin".into()))),
    );

    // Create API keys for viewer and operator.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", "Bearer wf-admin")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"wf-viewer","role":"viewer"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let viewer_tok = read_json(resp).await["token"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", "Bearer wf-admin")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"wf-op","role":"operator"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let op_tok = read_json(resp).await["token"].as_str().unwrap().to_string();

    // Reject cycle DAG with 400.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/workflows")
                .header("authorization", "Bearer wf-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "name": "bad-cycle",
                        "dag": {
                            "schema_version": 1,
                            "nodes": [
                                { "key": "a", "executor_type": "shell", "executor_config": { "script": "echo a" } },
                                { "key": "b", "executor_type": "shell", "executor_config": { "script": "echo b" } }
                            ],
                            "edges": [
                                { "from": "a", "to": "b" },
                                { "from": "b", "to": "a" }
                            ]
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Operator cannot create workflow (403).
    let create_payload = serde_json::json!({
        "name": "api-wf",
        "dag": {
            "schema_version": 1,
            "nodes": [
                { "key": "s1", "executor_type": "shell", "executor_config": { "script": "echo 1" } }
            ],
            "edges": []
        }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/workflows")
                .header("authorization", format!("Bearer {op_tok}"))
                .header("content-type", "application/json")
                .body(Body::from(create_payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Admin creates workflow (v1).
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/workflows")
                .header("authorization", "Bearer wf-admin")
                .header("content-type", "application/json")
                .body(Body::from(create_payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created = read_json(resp).await;
    let wf_id = created["workflow"]["id"].as_str().unwrap().to_string();
    assert_eq!(created["workflow"]["active_version"], 1);

    // Viewer can list and get workflows, cannot trigger.
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/workflows/{wf_id}"))
                .header("authorization", format!("Bearer {viewer_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workflows/{wf_id}/trigger"))
                .header("authorization", format!("Bearer {viewer_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Admin updates logical DAG -> version bumps to 2.
    let resp = app
        .clone()
        .oneshot(
            Request::put(format!("/api/v1/workflows/{wf_id}"))
                .header("authorization", "Bearer wf-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "dag": {
                            "schema_version": 1,
                            "nodes": [
                                { "key": "s1", "executor_type": "shell", "executor_config": { "script": "echo 1" } },
                                { "key": "s2", "executor_type": "shell", "executor_config": { "script": "echo 2" } }
                            ],
                            "edges": [
                                { "from": "s1", "to": "s2" }
                            ]
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["workflow"]["active_version"], 2);

    // Versions endpoint returns [2, 1].
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/workflows/{wf_id}/versions"))
                .header("authorization", format!("Bearer {viewer_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["items"].as_array().unwrap().len(), 2);

    // Operator triggers workflow (201) -> notifies dispatcher.
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workflows/{wf_id}/trigger"))
                .header("authorization", format!("Bearer {op_tok}"))
                .body(Body::from(r#"{"params":{"env":"prod"}}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let exec = read_json(resp).await;
    assert_eq!(exec["target_kind"], "workflow");
    assert_eq!(exec["workflow_version"], 2);
}

#[tokio::test]
async fn v03_s2_rerun_backfill_webhook_hmac_workflow_trigger_and_worker_drain() {
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();
    let bridge = Arc::new(TestBridge::default());
    let app = build_router(
        AppState::new(Arc::new(store.clone()), bridge)
            .with_auth(AuthConfig::new(true, Some("s2-admin".into()))),
    );

    // 1. Create a cron job and a non-cron workflow.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "name": "s2-cron-job",
                        "schedule_kind": "cron",
                        "cron_expr": "*/5 * * * *",
                        "timezone": "UTC",
                        "executor_type": "shell",
                        "executor_config": { "script": "echo ok" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let job_id = read_json(resp).await["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/workflows")
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "name": "s2-downstream-wf",
                        "dag": {
                            "schema_version": 1,
                            "nodes": [
                                { "key": "step1", "executor_type": "shell", "executor_config": { "script": "echo ok" } }
                            ],
                            "edges": []
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let wf_id = read_json(resp).await["workflow"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Backfill create, get, list, cancel.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/backfills")
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "target_kind": "job",
                        "target_id": job_id,
                        "start_time": "2026-06-15T10:00:00Z",
                        "end_time": "2026-06-15T10:10:00Z",
                        "max_active_runs": 2
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let bf = read_json(resp).await;
    assert_eq!(bf["total_slots"], 3);
    let bf_id = bf["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/backfills/{bf_id}/cancel"))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["status"], "canceled");

    // 3. Webhook trigger creation & HMAC-SHA256 verification (public invoke endpoint).
    let secret = "whsec-test-secret";
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/triggers/webhooks")
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "name": "hook-1",
                        "target_kind": "job",
                        "target_id": job_id,
                        "signing_secret": secret
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let created_hook = read_json(resp).await;
    assert_eq!(created_hook["trigger"]["has_signing_secret"], true);
    assert!(created_hook["trigger"].get("signing_secret").is_none());
    let hook_token = created_hook["token"].as_str().unwrap().to_string();

    let payload = r#"{"source":"github"}"#;
    let bad_resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/triggers/webhook/{hook_token}"))
                .header("content-type", "application/json")
                .header("x-schedar-signature-256", "sha256=bad")
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::UNAUTHORIZED);

    let sig = schedar_core::sign_hmac_sha256_hex(secret.as_bytes(), payload.as_bytes());
    let ok_resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/triggers/webhook/{hook_token}"))
                .header("content-type", "application/json")
                .header("x-schedar-signature-256", format!("sha256={sig}"))
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);
    let hook_exec = read_json(ok_resp).await;
    assert_eq!(hook_exec["execution"]["trigger_kind"], "api");
    let orig_exec_id = hook_exec["execution_id"].as_str().unwrap().to_string();

    // 4. Cross-workflow trigger CRUD.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/triggers/workflows")
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "name": "wf-chain-1",
                        "source_kind": "job",
                        "source_id": job_id,
                        "on_status": "succeeded",
                        "target_workflow_id": wf_id
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let wf_trig_id = read_json(resp).await["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::delete(format!("/api/v1/triggers/workflows/{wf_trig_id}"))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 5. Execution rerun rejects pending execution with 409, succeeds after terminal cancel.
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/executions/{orig_exec_id}/rerun"))
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"mode":"from_failed"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    app.clone()
        .oneshot(
            Request::post(format!("/api/v1/executions/{orig_exec_id}/cancel"))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/executions/{orig_exec_id}/rerun"))
                .header("authorization", "Bearer s2-admin")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"mode":"from_failed"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let rerun = read_json(resp).await;
    assert_eq!(rerun["trigger_kind"], "rerun");
    assert_eq!(rerun["parent_execution_id"], orig_exec_id);

    // 6. Worker drain / resume and offline conflict (409).
    let (w, _) = store
        .upsert_worker_register(schedar_storage::RegisterWorkerRequest {
            worker_key: "w-drain-api".into(),
            worker_group: "default".into(),
            hostname: "h1".into(),
            ip_addr: "127.0.0.1".into(),
            tags: vec![],
            executors: vec![schedar_core::ExecutorType::Shell],
            capabilities: vec![],
            version: "0.3.1".into(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s1".into(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workers/{}/drain", w.id))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["status"], "draining");

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workers/{}/resume", w.id))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_json(resp).await["status"], "online");

    store
        .set_worker_status(w.id, schedar_core::WorkerStatus::Offline)
        .await
        .unwrap();
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workers/{}/resume", w.id))
                .header("authorization", "Bearer s2-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let _ = ns;
}

#[tokio::test]
async fn sse_log_stream_db_tail_fallback_without_local_hub() {
    let store = Arc::new(
        schedar_storage::SqliteStore::connect("sqlite::memory:")
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(schedar_storage::CreateJob {
            namespace_id: ns.id,
            name: "tail-fallback".into(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: schedar_core::ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo tail" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Normal,
            shard_total: 1,
            target_group: "default".into(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();
    store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();
    let (w, _) = store
        .upsert_worker_register(schedar_storage::RegisterWorkerRequest {
            worker_key: "w-tail-fb".into(),
            worker_group: "default".into(),
            hostname: "localhost".into(),
            ip_addr: "127.0.0.1".into(),
            tags: vec![],
            executors: vec![schedar_core::ExecutorType::Shell],
            capabilities: vec!["exec:shell".into()],
            version: "0.4.0".into(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s-other".into(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s-other",
            "default",
            &[schedar_core::ExecutorType::Shell],
            &[],
            1,
            30,
        )
        .await
        .unwrap();
    let ti_id = claimed[0].task_instance.id;
    let att_id = claimed[0].attempt.id;

    // NoopBridge drops its broadcast senders immediately, simulating a remote node with no local hub.
    let app = build_router(
        AppState::new(store.clone(), Arc::new(schedar_api::NoopBridge::new()))
            .with_sse_tail_poll_interval(std::time::Duration::from_millis(30)),
    );

    let writer_store = store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer_store
            .append_log_chunks(
                att_id,
                &[NewLogChunk {
                    seq: 1,
                    stream: LogStream::Stdout,
                    data: b"remote chunk 1\n".to_vec(),
                    ts: Utc::now(),
                }],
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer_store
            .append_log_chunks(
                att_id,
                &[NewLogChunk {
                    seq: 2,
                    stream: LogStream::Stderr,
                    data: b"remote chunk 2\n".to_vec(),
                    ts: Utc::now(),
                }],
            )
            .await
            .unwrap();
        writer_store
            .complete_task_attempt(schedar_storage::CompleteTaskRequest {
                task_instance_id: ti_id,
                attempt_id: att_id,
                status: TaskAttemptStatus::Succeeded,
                exit_code: Some(0),
                error_code: None,
                error_message: None,
                output_json: None,
                metrics_json: None,
                finished_at: Utc::now(),
                retry_ready_at: None,
            })
            .await
            .unwrap();
    });

    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        app.oneshot(
            Request::get(format!("/api/v1/attempts/{att_id}/logs/stream?after_seq=0"))
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = String::from_utf8(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            resp.into_body().collect(),
        )
        .await
        .expect("SSE tail fallback timed out")
        .unwrap()
        .to_bytes()
        .to_vec(),
    )
    .unwrap();
    assert!(body.contains("remote chunk 1"), "body: {body}");
    assert!(body.contains("remote chunk 2"), "body: {body}");
    assert!(body.contains(r#""status":"succeeded""#), "body: {body}");
}

#[tokio::test]
async fn sse_log_stream_fills_sequence_gap_from_storage() {
    let storage = Arc::new(MockStorage::default());
    let bridge = Arc::new(TestBridge::default());
    let attempt_id = new_id();
    let now = Utc::now();

    storage
        .append_log_chunks(
            attempt_id,
            &[NewLogChunk {
                seq: 1,
                stream: LogStream::Stdout,
                data: b"seq one\n".to_vec(),
                ts: now,
            }],
        )
        .await
        .unwrap();

    let log_tx = bridge.log_sender(attempt_id);
    let done_tx = bridge.done_sender(attempt_id);
    let writer = storage.clone();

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

    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        // Persist seq 2 in storage only, then broadcast seq 3 live to force gap-fill.
        writer
            .append_log_chunks(
                attempt_id,
                &[NewLogChunk {
                    seq: 2,
                    stream: LogStream::Stdout,
                    data: b"seq two gap\n".to_vec(),
                    ts: now,
                }],
            )
            .await
            .unwrap();
        let _ = log_tx.send(TaskLogChunk {
            attempt_id,
            seq: 3,
            stream: LogStream::Stdout,
            data: b"seq three live\n".to_vec(),
            ts: now,
        });
        let _ = done_tx.send(TaskAttemptStatus::Succeeded);
    });

    let body = String::from_utf8(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            resp.into_body().collect(),
        )
        .await
        .unwrap()
        .unwrap()
        .to_bytes()
        .to_vec(),
    )
    .unwrap();
    let idx1 = body.find("seq one").expect("missing seq 1");
    let idx2 = body.find("seq two gap").expect("missing gap-filled seq 2");
    let idx3 = body.find("seq three live").expect("missing seq 3");
    assert!(idx1 < idx2 && idx2 < idx3, "out of order body: {body}");
}

#[tokio::test]
async fn log_keyword_search_supports_db_and_archive_and_ansi_stripping() {
    let tmp = tempfile::tempdir().unwrap();
    let archive: Arc<dyn schedar_storage::LogArchiveStore> =
        Arc::new(schedar_storage::LocalFileArchiveStore::new(tmp.path().to_path_buf()).unwrap());
    let store = schedar_storage::SqliteStore::connect("sqlite::memory:")
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(schedar_storage::CreateJob {
            namespace_id: ns.id,
            name: "search-logs".into(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: schedar_core::ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo search" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Normal,
            shard_total: 1,
            target_group: "default".into(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();
    let (exec, _) = store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();
    let (w, _) = store
        .upsert_worker_register(schedar_storage::RegisterWorkerRequest {
            worker_key: "w-search".into(),
            worker_group: "default".into(),
            hostname: "localhost".into(),
            ip_addr: "127.0.0.1".into(),
            tags: vec![],
            executors: vec![schedar_core::ExecutorType::Shell],
            capabilities: vec!["exec:shell".into()],
            version: "0.4.0".into(),
            max_slots: 2,
            used_slots: 0,
            connected_scheduler: "s1".into(),
            active_attempt_ids: vec![],
            lease_ttl_secs: 30,
        })
        .await
        .unwrap();
    let claimed = store
        .claim_ready_tasks_for_worker(
            w.id,
            "s1",
            "default",
            &[schedar_core::ExecutorType::Shell],
            &[],
            1,
            30,
        )
        .await
        .unwrap();
    let att_id = claimed[0].attempt.id;
    let now = Utc::now();
    store
        .append_log_chunks(
            att_id,
            &[
                NewLogChunk {
                    seq: 1,
                    stream: LogStream::Stdout,
                    data: b"starting job\n".to_vec(),
                    ts: now,
                },
                NewLogChunk {
                    seq: 2,
                    stream: LogStream::Stderr,
                    data: b"\x1b[31mFATAL\x1b[0m: timeout reached\n".to_vec(),
                    ts: now,
                },
                NewLogChunk {
                    seq: 3,
                    stream: LogStream::Stdout,
                    data: b"fatal recovered ok\n".to_vec(),
                    ts: now,
                },
            ],
        )
        .await
        .unwrap();

    let storage = Arc::new(store.clone());
    let app = build_router(
        AppState::new(storage, Arc::new(TestBridge::default()))
            .with_log_archive(Some(archive.clone())),
    );

    // Search DB chunks: case-insensitive + ANSI stripped + stream filter.
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/api/v1/attempts/{att_id}/logs?q=fatal&stream=stderr"
            ))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let items = read_json(resp).await["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["seq"], 2);

    // Search across both streams with limit=1.
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/attempts/{att_id}/logs?q=FATAL&limit=1"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let items = read_json(resp).await["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["seq"], 2);

    // Archive and purge DB chunks, then verify keyword search still works against archive.
    let all_chunks = store.list_log_chunks(att_id, None, 100).await.unwrap();
    let encoded = schedar_storage::encode_log_chunks_ndjson(&all_chunks).unwrap();
    let uri = archive
        .put_object(&format!("logs/{}/{att_id}.ndjson", exec.id), encoded)
        .await
        .unwrap();
    assert!(store
        .mark_attempt_logs_archived(att_id, &uri)
        .await
        .unwrap());

    let resp = app
        .oneshot(
            Request::get(format!(
                "/api/v1/attempts/{att_id}/logs?q=recovered&stream=stdout"
            ))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let items = read_json(resp).await["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["seq"], 3);
}

#[tokio::test]
async fn stats_exposes_retention_policy_and_metrics_record_canceled_executions() {
    let store = Arc::new(
        schedar_storage::SqliteStore::connect("sqlite::memory:")
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let ns = store.ensure_default_namespace().await.unwrap();
    let job = store
        .create_job(schedar_storage::CreateJob {
            namespace_id: ns.id,
            name: "metrics-cancel".into(),
            description: String::new(),
            enabled: true,
            schedule_kind: schedar_core::ScheduleKind::None,
            cron_expr: None,
            timezone: "UTC".into(),
            run_at: None,
            next_fire_at: None,
            misfire_policy: schedar_core::MisfirePolicy::FireOnce,
            misfire_grace_ms: 60_000,
            max_misfire_catchup: 10,
            concurrency_policy: schedar_core::ConcurrencyPolicy::Allow,
            executor_type: schedar_core::ExecutorType::Shell,
            executor_config: serde_json::json!({ "script": "echo hi" }),
            default_params: serde_json::json!({}),
            secret_refs: vec![],
            dispatch_mode: schedar_core::DispatchMode::Normal,
            shard_total: 1,
            target_group: "default".into(),
            target_tags: vec![],
            priority: 0,
            timeout_ms: 10_000,
            max_attempts: 1,
            retry_backoff_ms: 1_000,
            retry_backoff_factor: 2.0,
            retry_max_backoff_ms: 10_000,
        })
        .await
        .unwrap();
    let (exec, _) = store
        .trigger_job_manual(job.id, serde_json::json!({}), None)
        .await
        .unwrap();

    let policy = schedar_api::RetentionPolicyInfo {
        retention_days: 30,
        gc_enabled: true,
        gc_interval_secs: 3600,
        log_archive_enabled: true,
        log_archive_backend: Some("s3".into()),
        log_archive_after_secs: 7200,
    };
    let app = build_router(
        AppState::new(store, Arc::new(TestBridge::default())).with_retention_policy(policy),
    );

    let resp = app
        .clone()
        .oneshot(Request::get("/api/v1/stats").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stats = read_json(resp).await;
    assert_eq!(stats["retention"]["retention_days"], 30);
    assert_eq!(stats["retention"]["gc_enabled"], true);
    assert_eq!(stats["retention"]["gc_interval_secs"], 3600);
    assert_eq!(stats["retention"]["log_archive_enabled"], true);
    assert_eq!(stats["retention"]["log_archive_backend"], "s3");
    assert_eq!(stats["retention"]["log_archive_after_secs"], 7200);

    // Cancel pending execution -> transitions immediately to canceled -> increments metric.
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/executions/{}/cancel", exec.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let metrics_body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        metrics_body.contains("schedar_executions_total"),
        "metrics: {metrics_body}"
    );
    assert!(
        metrics_body.contains(r#"status="canceled""#),
        "metrics: {metrics_body}"
    );
}

#[tokio::test]
async fn namespace_scoped_rbac_isolates_tenants_across_resources() {
    let store = Arc::new(
        schedar_storage::SqliteStore::connect("sqlite::memory:")
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    let master_key = Arc::new(MasterKeyRing::from_master_key(
        MasterKey::generate().unwrap(),
    ));
    let app = build_router(
        AppState::new(store, Arc::new(TestBridge::default()))
            .with_auth(AuthConfig::new(true, Some("global-admin".into())))
            .with_secret_master_key(Some(master_key)),
    );

    // Create team-a and team-b namespaces as global admin.
    for ns in ["team-a", "team-b"] {
        let resp = app
            .clone()
            .oneshot(
                Request::post("/api/v1/namespaces")
                    .header("authorization", "Bearer global-admin")
                    .header("content-type", "application/json")
                    .body(Body::from(format!(r#"{{"name":"{ns}"}}"#)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    // Mint team-a scoped admin, operator, and viewer API keys.
    let mint = |name: &str, role: &str, namespaces: &str| {
        let app = app.clone();
        let body = format!(r#"{{"name":"{name}","role":"{role}","namespaces":{namespaces}}}"#);
        async move {
            let resp = app
                .oneshot(
                    Request::post("/api/v1/api-keys")
                        .header("authorization", "Bearer global-admin")
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
            read_json(resp).await["token"].as_str().unwrap().to_string()
        }
    };
    let a_admin = mint("a-admin", "admin", r#"["team-a"]"#).await;
    let a_op = mint("a-op", "operator", r#"["team-a"]"#).await;
    let a_view = mint("a-view", "viewer", r#"["team-a"]"#).await;

    // Create a job in team-a (allowed) and team-b (forbidden for a-admin).
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"namespace":"team-a","name":"job-a","schedule_kind":"none","executor_type":"shell","executor_config":{"script":"echo a"}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let job_a_id = read_json(resp).await["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"namespace":"team-b","name":"job-b","schedule_kind":"none","executor_type":"shell","executor_config":{"script":"echo b"}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Global admin creates job in team-b.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/jobs")
                .header("authorization", "Bearer global-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"namespace":"team-b","name":"job-b","schedule_kind":"none","executor_type":"shell","executor_config":{"script":"echo b"}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let job_b_id = read_json(resp).await["id"].as_str().unwrap().to_string();

    // Scoped viewer sees only team-a in namespaces and unscoped jobs list, and gets 403 on team-b.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/namespaces")
                .header("authorization", format!("Bearer {a_view}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ns_items = read_json(resp).await["items"].as_array().unwrap().clone();
    assert_eq!(ns_items.len(), 1);
    assert_eq!(ns_items[0]["name"], "team-a");

    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/jobs")
                .header("authorization", format!("Bearer {a_view}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let job_items = read_json(resp).await["items"].as_array().unwrap().clone();
    assert_eq!(job_items.len(), 1);
    assert_eq!(job_items[0]["name"], "job-a");

    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/jobs?namespace=team-b")
                .header("authorization", format!("Bearer {a_view}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/jobs/{job_b_id}"))
                .header("authorization", format!("Bearer {a_view}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Scoped operator can trigger job-a, cannot trigger job-b, cannot drain workers.
    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_a_id}/trigger"))
                .header("authorization", format!("Bearer {a_op}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/jobs/{job_b_id}/trigger"))
                .header("authorization", format!("Bearer {a_op}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/workers/{}/drain", new_id()))
                .header("authorization", format!("Bearer {a_op}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Scoped admin cannot create namespaces or global/cross-namespace API keys,
    // but CAN create a team-a-scoped viewer key.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/namespaces")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"team-c"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"name":"bad-global","role":"viewer"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/api-keys")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"name":"a-sub-view","role":"viewer","namespaces":["team-a"]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Secrets & audit logs respect namespace isolation.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/secrets")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"namespace":"team-a","name":"TOK","value":"val-a"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/secrets")
                .header("authorization", format!("Bearer {a_admin}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"namespace":"team-b","name":"TOK","value":"val-b"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .oneshot(
            Request::get("/api/v1/audit-logs")
                .header("authorization", format!("Bearer {a_admin}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let logs = read_json(resp).await["items"].as_array().unwrap().clone();
    assert!(logs.iter().any(|l| l["action"] == "secret.upsert"));
    assert!(logs.iter().all(|l| l["namespace_id"].is_string()));
}

#[tokio::test]
async fn oidc_exchange_and_bearer_jwt_enforce_namespace_scopes() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use schedar_api::{
        parse_namespace_map, parse_role_map, Jwk, JwksDocument, OidcClient, OidcConfig,
    };

    let rng = SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let jwks = JwksDocument {
        keys: vec![Jwk {
            kty: "OKP".into(),
            kid: Some("k1".into()),
            alg: Some("EdDSA".into()),
            key_use: Some("sig".into()),
            n: None,
            e: None,
            crv: Some("Ed25519".into()),
            x: Some(URL_SAFE_NO_PAD.encode(kp.public_key().as_ref())),
            y: None,
        }],
    };
    let oidc = Arc::new(
        OidcClient::with_static_jwks(
            OidcConfig {
                issuer: "https://idp.test/realms/schedar".into(),
                client_id: "schedar-cli".into(),
                client_secret: None,
                redirect_url: None,
                scopes: "openid profile email".into(),
                audience: Some("schedar-cli".into()),
                provider_name: "TestSSO".into(),
                auth_url: None,
                token_url: None,
                userinfo_url: None,
                jwks_url: None,
                username_claim: "email".into(),
                role_claim: "groups".into(),
                role_map: parse_role_map("ops-team-a=operator,plat=admin").unwrap(),
                default_role: None,
                namespace_claim: "groups".into(),
                namespace_map: parse_namespace_map("ops-team-a=team-a,plat=*").unwrap(),
                default_namespaces: vec![],
                session_secret: "test-oidc-session-secret".into(),
                session_ttl_secs: 3600,
            },
            jwks,
        )
        .await
        .unwrap(),
    );

    let store = Arc::new(
        schedar_storage::SqliteStore::connect("sqlite::memory:")
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    store.ensure_default_namespace().await.unwrap();
    store
        .create_namespace(schedar_storage::CreateNamespace {
            name: "team-a".into(),
            description: String::new(),
        })
        .await
        .unwrap();
    store
        .create_namespace(schedar_storage::CreateNamespace {
            name: "team-b".into(),
            description: String::new(),
        })
        .await
        .unwrap();

    let app = build_router(
        AppState::new(store, Arc::new(TestBridge::default()))
            .with_auth(AuthConfig::disabled().with_oidc(Some(oidc))),
    );

    // Public OIDC config endpoint reports enabled provider.
    let resp = app
        .clone()
        .oneshot(
            Request::get("/api/v1/auth/oidc/config")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cfg = read_json(resp).await;
    assert_eq!(cfg["enabled"], true);
    assert_eq!(cfg["provider_name"], "TestSSO");

    // Sign an external EdDSA ID token for team-a operator.
    let now = Utc::now().timestamp();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","typ":"JWT","kid":"k1"}"#);
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&serde_json::json!({
            "iss": "https://idp.test/realms/schedar",
            "aud": "schedar-cli",
            "sub": "u-1",
            "email": "alice@test.dev",
            "groups": ["ops-team-a"],
            "exp": now + 300,
        }))
        .unwrap(),
    );
    let input = format!("{header}.{payload}");
    let sig = kp.sign(input.as_bytes());
    let id_token = format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()));

    // Exchange external ID token for a Schedar SSO session token.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/api/v1/auth/oidc/exchange")
                .header("content-type", "application/json")
                .body(Body::from(format!(r#"{{"id_token":"{id_token}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ex = read_json(resp).await;
    assert_eq!(ex["actor"], "oidc:alice@test.dev");
    assert_eq!(ex["role"], "operator");
    assert_eq!(ex["namespaces"], serde_json::json!(["team-a"]));
    let session_tok = ex["token"].as_str().unwrap().to_string();

    // Both session token and raw external JWT authenticate with team-a scope enforced.
    for tok in [&session_tok, &id_token] {
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v1/auth/me")
                    .header("authorization", format!("Bearer {tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let me = read_json(resp).await;
        assert_eq!(me["actor"], "oidc:alice@test.dev");
        assert_eq!(me["is_global"], false);
        assert_eq!(me["namespaces"], serde_json::json!(["team-a"]));

        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v1/jobs?namespace=team-b")
                    .header("authorization", format!("Bearer {tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
}
