//! End-to-end integration test exercising the full Schedar v0.1 runtime loop:
//! SQLite migration -> SchedulerService + gRPC + Axum HTTP/UI + WorkerAgent (Shell & HTTP)
//! -> health/ready/metrics/UI/OpenAPI -> shell job execution & logs -> cancel -> graceful shutdown.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::Stream;
use reqwest::Client;
use schedar_api::{build_router, AppState, SchedulerBridge};
use schedar_core::{ExecutorType, MasterKey, MasterKeyRing, TaskAttemptStatus, TaskLogChunk};
use schedar_scheduler::{SchedulerConfig, SchedulerHandle, SchedulerService};
use schedar_storage::CancelAffectedTask;
use schedar_worker::{WorkerAgent, WorkerConfig};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server as TonicServer;
use uuid::Uuid;

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAIT_TIMEOUT: Duration = Duration::from_secs(15);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct E2eBridge(SchedulerHandle);

#[async_trait]
impl SchedulerBridge for E2eBridge {
    fn notify_task_ready(&self) {
        self.0.notify_task_ready();
    }

    async fn dispatch_cancel(&self, affected: &[CancelAffectedTask]) {
        self.0.dispatch_cancel(affected).await;
    }

    async fn subscribe_logs(&self, attempt_id: Uuid) -> broadcast::Receiver<TaskLogChunk> {
        self.0.subscribe_logs(attempt_id).await
    }

    async fn subscribe_attempt_done(
        &self,
        attempt_id: Uuid,
    ) -> broadcast::Receiver<TaskAttemptStatus> {
        self.0.subscribe_attempt_done(attempt_id).await
    }

    fn is_ready(&self) -> bool {
        self.0.is_ready()
    }
}

struct TcpListenerStream {
    inner: TcpListener,
}

impl Stream for TcpListenerStream {
    type Item = io::Result<TcpStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.poll_accept(cx) {
            Poll::Ready(Ok((stream, _addr))) => Poll::Ready(Some(Ok(stream))),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Pending => Poll::Pending,
        }
    }
}

struct E2eHarness {
    _tempdir: tempfile::TempDir,
    base_url: String,
    client: Client,
    worker_shutdown: CancellationToken,
    server_shutdown: CancellationToken,
    worker_task: JoinHandle<Result<(), schedar_worker::WorkerError>>,
    scheduler_task: JoinHandle<Result<(), schedar_scheduler::SchedulerError>>,
    grpc_task: JoinHandle<Result<(), tonic::transport::Error>>,
    http_task: JoinHandle<Result<(), io::Error>>,
}

impl E2eHarness {
    async fn start(worker_key: &str) -> Self {
        let tempdir = tempfile::tempdir().expect("create tempdir");
        let db_path = tempdir.path().join("schedar-e2e.db");
        let db_url = format!("sqlite://{}?mode=rwc", db_path.display());

        let storage = schedar_storage::connect(&db_url)
            .await
            .expect("connect sqlite")
            .into_arc();
        storage.migrate().await.expect("run migrations");
        storage
            .ensure_default_namespace()
            .await
            .expect("ensure default namespace");

        let http_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral HTTP listener");
        let grpc_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral gRPC listener");
        let http_addr = http_listener.local_addr().expect("http local_addr");
        let grpc_addr = grpc_listener.local_addr().expect("grpc local_addr");

        let master_key = Arc::new(MasterKeyRing::from_master_key(
            MasterKey::generate().expect("generate master key"),
        ));
        let sched_cfg = SchedulerConfig {
            scheduler_id: "e2e-scheduler".to_string(),
            advertise_addr: grpc_addr.to_string(),
            trigger_poll_interval: Duration::from_millis(100),
            dispatch_poll_interval: Duration::from_millis(100),
            reaper_interval: Duration::from_millis(500),
            secret_master_key: Some(Arc::clone(&master_key)),
            ..Default::default()
        };

        let scheduler = SchedulerService::new(Arc::clone(&storage), sched_cfg);
        let handle = scheduler.handle();
        let grpc_service = scheduler.grpc_service();

        let bridge: Arc<dyn SchedulerBridge> = Arc::new(E2eBridge(handle));
        let app = build_router(
            AppState::new(Arc::clone(&storage), bridge).with_secret_master_key(Some(master_key)),
        );

        let server_shutdown = CancellationToken::new();
        let worker_shutdown = CancellationToken::new();

        let grpc_shutdown = server_shutdown.clone();
        let grpc_task = tokio::spawn(async move {
            let incoming = TcpListenerStream {
                inner: grpc_listener,
            };
            TonicServer::builder()
                .add_service(grpc_service)
                .serve_with_incoming_shutdown(incoming, grpc_shutdown.cancelled())
                .await
        });

        let http_shutdown = server_shutdown.clone();
        let http_task = tokio::spawn(async move {
            axum::serve(http_listener, app)
                .with_graceful_shutdown(async move { http_shutdown.cancelled().await })
                .await
        });

        let scheduler_shutdown = server_shutdown.clone();
        let scheduler_task = tokio::spawn(async move { scheduler.run(scheduler_shutdown).await });

        let mut worker_cfg = WorkerConfig::new(format!("http://{grpc_addr}"), worker_key);
        worker_cfg.worker_group = "default".to_string();
        worker_cfg.max_slots = 4;
        worker_cfg.executors = vec![ExecutorType::Shell, ExecutorType::Http];
        let worker = WorkerAgent::new(worker_cfg).expect("create WorkerAgent");

        let w_shutdown = worker_shutdown.clone();
        let worker_task = tokio::spawn(async move { worker.run(w_shutdown).await });

        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("build reqwest client");

        Self {
            _tempdir: tempdir,
            base_url: format!("http://{http_addr}"),
            client,
            worker_shutdown,
            server_shutdown,
            worker_task,
            scheduler_task,
            grpc_task,
            http_task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    async fn get_json(&self, path: &str) -> Value {
        let resp = self
            .client
            .get(self.url(path))
            .send()
            .await
            .expect("GET request failed");
        assert!(
            resp.status().is_success(),
            "GET {path} returned unexpected status {}",
            resp.status()
        );
        resp.json().await.expect("parse JSON response")
    }

    async fn post_json(&self, path: &str, body: Value) -> (reqwest::StatusCode, Value) {
        let resp = self
            .client
            .post(self.url(path))
            .json(&body)
            .send()
            .await
            .expect("POST request failed");
        let status = resp.status();
        let json_body: Value = resp.json().await.expect("parse JSON response");
        (status, json_body)
    }

    async fn wait_for_worker_online(&self, worker_key: &str) {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            let body = self.get_json("/api/v1/workers").await;
            let online = body["items"]
                .as_array()
                .map(|items| {
                    items.iter().any(|w| {
                        w["worker_key"].as_str() == Some(worker_key)
                            && w["status"].as_str() == Some("online")
                    })
                })
                .unwrap_or(false);
            if online {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for worker `{worker_key}` online; last response: {body}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn wait_for_ready(&self) {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            if let Ok(resp) = self.client.get(self.url("/readyz")).send().await {
                if resp.status().is_success() {
                    return;
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for /readyz to become 200"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn create_shell_job(&self, name: &str, script: &str) -> String {
        let (status, job) = self
            .post_json(
                "/api/v1/jobs",
                json!({
                    "name": name,
                    "schedule_kind": "none",
                    "executor_type": "shell",
                    "executor_config": { "script": script }
                }),
            )
            .await;
        assert_eq!(status, reqwest::StatusCode::CREATED, "create job: {job}");
        job["id"].as_str().expect("job id string").to_string()
    }

    async fn trigger_job(&self, job_id: &str) -> String {
        let path = format!("/api/v1/jobs/{job_id}/trigger");
        let (status, exec) = self.post_json(&path, json!({})).await;
        assert_eq!(status, reqwest::StatusCode::CREATED, "trigger job: {exec}");
        exec["id"]
            .as_str()
            .expect("execution id string")
            .to_string()
    }

    async fn wait_for_execution_status(&self, exec_id: &str, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        let path = format!("/api/v1/executions/{exec_id}");
        loop {
            let detail = self.get_json(&path).await;
            let status = detail["execution"]["status"].as_str().unwrap_or("");
            if status == expected {
                return detail;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for execution `{exec_id}` to reach `{expected}`; last detail: {detail}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn shutdown(self) {
        // Drain embedded worker first so in-flight updates flush before gRPC stops.
        self.worker_shutdown.cancel();
        let worker_res = tokio::time::timeout(SHUTDOWN_TIMEOUT, self.worker_task)
            .await
            .expect("worker shutdown timeout")
            .expect("worker task join");
        assert!(
            worker_res.is_ok(),
            "worker exited with error: {worker_res:?}"
        );

        self.server_shutdown.cancel();
        let (sched_res, grpc_res, http_res) = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
            tokio::join!(self.scheduler_task, self.grpc_task, self.http_task)
        })
        .await
        .expect("control plane shutdown timeout");

        let sched_res = sched_res.expect("scheduler task join");
        assert!(
            sched_res.is_ok(),
            "scheduler exited with error: {sched_res:?}"
        );

        let grpc_res = grpc_res.expect("grpc task join");
        assert!(grpc_res.is_ok(), "grpc exited with error: {grpc_res:?}");

        let http_res = http_res.expect("http task join");
        assert!(http_res.is_ok(), "http exited with error: {http_res:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_full_lifecycle_e2e() {
    let worker_key = "e2e-worker";
    let harness = E2eHarness::start(worker_key).await;

    // 3. Wait for readiness and worker registration.
    harness.wait_for_ready().await;
    harness.wait_for_worker_online(worker_key).await;

    // 4. Verify operational endpoints, embedded Web UI, and OpenAPI schema.
    let health = harness.get_json("/healthz").await;
    assert_eq!(health["status"].as_str(), Some("ok"));

    let ready = harness.get_json("/readyz").await;
    assert_eq!(ready["status"].as_str(), Some("ready"));

    let metrics_resp = harness
        .client
        .get(harness.url("/metrics"))
        .send()
        .await
        .expect("GET /metrics");
    assert_eq!(metrics_resp.status(), reqwest::StatusCode::OK);
    let metrics_text = metrics_resp.text().await.expect("metrics body");
    assert!(
        metrics_text.contains("schedar_connected_workers"),
        "expected Prometheus gauge in metrics output: {metrics_text}"
    );

    let ui_resp = harness
        .client
        .get(harness.url("/"))
        .send()
        .await
        .expect("GET /");
    assert_eq!(ui_resp.status(), reqwest::StatusCode::OK);
    let ui_html = ui_resp.text().await.expect("ui html body");
    assert!(
        ui_html.to_ascii_lowercase().contains("<!doctype html>") && ui_html.contains("Schedar"),
        "expected embedded Web UI HTML"
    );

    let openapi = harness.get_json("/api/v1/openapi.json").await;
    assert!(openapi["openapi"].is_string(), "missing openapi version");
    assert!(
        openapi["paths"].as_object().is_some_and(|p| !p.is_empty()),
        "expected non-empty openapi paths"
    );

    // 5. Create and execute a shell job, then verify persisted logs contain expected output.
    let echo_job_id = harness
        .create_shell_job("e2e-echo", r#"echo "hello-schedar-e2e""#)
        .await;
    let echo_exec_id = harness.trigger_job(&echo_job_id).await;
    let echo_detail = harness
        .wait_for_execution_status(&echo_exec_id, "succeeded")
        .await;

    let attempt_id = echo_detail["attempts"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|a| a["id"].as_str())
        .expect("attempt_id in execution detail");
    let logs = harness
        .get_json(&format!("/api/v1/attempts/{attempt_id}/logs"))
        .await;
    let combined_logs = logs["items"]
        .as_array()
        .expect("logs items array")
        .iter()
        .filter_map(|item| item["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    assert!(
        combined_logs.contains("hello-schedar-e2e"),
        "expected hello-schedar-e2e in logs, got: {combined_logs:?}"
    );

    // 6. Create a long-running shell job, wait until running, cancel, and verify canceled status.
    let sleep_job_id = harness.create_shell_job("e2e-sleep", "sleep 30").await;
    let sleep_exec_id = harness.trigger_job(&sleep_job_id).await;
    let _running_detail = harness
        .wait_for_execution_status(&sleep_exec_id, "running")
        .await;

    let (cancel_status, cancel_body) = harness
        .post_json(
            &format!("/api/v1/executions/{sleep_exec_id}/cancel"),
            json!({}),
        )
        .await;
    assert_eq!(
        cancel_status,
        reqwest::StatusCode::OK,
        "cancel execution: {cancel_body}"
    );
    let _canceled_detail = harness
        .wait_for_execution_status(&sleep_exec_id, "canceled")
        .await;

    // 7. Create and execute a static shard job (shard_total = 3) and verify all shard outputs.
    let (shard_status, shard_job) = harness
        .post_json(
            "/api/v1/jobs",
            json!({
                "name": "e2e-shard",
                "schedule_kind": "none",
                "dispatch_mode": "shard",
                "shard_total": 3,
                "executor_type": "shell",
                "executor_config": {
                    "script": r#"echo "shard-$SCHEDAR_SHARD_INDEX/$SCHEDAR_SHARD_TOTAL""#
                }
            }),
        )
        .await;
    assert_eq!(
        shard_status,
        reqwest::StatusCode::CREATED,
        "create shard job: {shard_job}"
    );
    let shard_job_id = shard_job["id"].as_str().expect("shard job id").to_string();
    let shard_exec_id = harness.trigger_job(&shard_job_id).await;
    let shard_detail = harness
        .wait_for_execution_status(&shard_exec_id, "succeeded")
        .await;

    let shard_tasks = shard_detail["tasks"].as_array().expect("shard tasks array");
    assert_eq!(shard_tasks.len(), 3, "expected 3 shard tasks");
    let shard_attempts = shard_detail["attempts"]
        .as_array()
        .expect("shard attempts array");
    assert_eq!(shard_attempts.len(), 3, "expected 3 shard attempts");

    let mut seen_outputs = Vec::new();
    for att in shard_attempts {
        let aid = att["id"].as_str().expect("shard attempt id");
        let logs = harness
            .get_json(&format!("/api/v1/attempts/{aid}/logs"))
            .await;
        let text = logs["items"]
            .as_array()
            .expect("shard logs items")
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("");
        seen_outputs.push(text.trim().to_string());
    }
    seen_outputs.sort();
    assert_eq!(seen_outputs, vec!["shard-0/3", "shard-1/3", "shard-2/3"]);

    // 8. End-to-end envelope-encrypted secret injection and worker log redaction.
    let secret_val = "s3cr3t-e2e-token-98765";
    let (sec_status, sec_body) = harness
        .post_json(
            "/api/v1/secrets",
            json!({
                "name": "E2E_SECRET",
                "value": secret_val,
                "description": "e2e secret"
            }),
        )
        .await;
    assert_eq!(
        sec_status,
        reqwest::StatusCode::CREATED,
        "create secret: {sec_body}"
    );
    assert!(!sec_body.to_string().contains(secret_val));

    let (sec_job_status, sec_job) = harness
        .post_json(
            "/api/v1/jobs",
            json!({
                "name": "e2e-secret-job",
                "schedule_kind": "none",
                "secret_refs": ["E2E_SECRET"],
                "executor_type": "shell",
                "executor_config": {
                    "script": r#"echo "val=$E2E_SECRET""#
                }
            }),
        )
        .await;
    assert_eq!(
        sec_job_status,
        reqwest::StatusCode::CREATED,
        "create secret job: {sec_job}"
    );
    let sec_job_id = sec_job["id"].as_str().expect("secret job id").to_string();
    let sec_exec_id = harness.trigger_job(&sec_job_id).await;
    let sec_detail = harness
        .wait_for_execution_status(&sec_exec_id, "succeeded")
        .await;
    let sec_attempt_id = sec_detail["attempts"][0]["id"]
        .as_str()
        .expect("secret attempt id");
    let sec_logs = harness
        .get_json(&format!("/api/v1/attempts/{sec_attempt_id}/logs"))
        .await;
    let sec_log_text = sec_logs["items"]
        .as_array()
        .expect("secret logs array")
        .iter()
        .filter_map(|item| item["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    assert!(
        !sec_log_text.contains(secret_val),
        "secret leaked into logs: {sec_log_text:?}"
    );
    assert!(
        sec_log_text.contains("val=***REDACTED***"),
        "expected redacted secret output, got: {sec_log_text:?}"
    );

    // 8b. Dynamic MapReduce: map_root spawns 3 subtasks via ::schedar:spawn:: -> reduce sums outputs.
    let (mr_job_status, mr_job) = harness
        .post_json(
            "/api/v1/jobs",
            serde_json::json!({
                "namespace": "default",
                "name": "e2e-mapreduce",
                "enabled": true,
                "schedule_kind": "none",
                "dispatch_mode": "map_reduce",
                "executor_type": "shell",
                "executor_config": {
                    "script": "echo '::schedar:spawn::{\"batch_id\":\"e2e-b1\",\"subtasks\":[{\"node_key\":\"m0\",\"params\":{\"n\":2},\"executor_config\":{\"script\":\"echo ::schedar:output::{\\\"v\\\":2}\"}},{\"node_key\":\"m1\",\"params\":{\"n\":3},\"executor_config\":{\"script\":\"echo ::schedar:output::{\\\"v\\\":3}\"}},{\"node_key\":\"m2\",\"params\":{\"n\":5},\"executor_config\":{\"script\":\"echo ::schedar:output::{\\\"v\\\":5}\"}}]}'; echo '::schedar:output::{\"spawned\":3}'",
                    "reduce_config": {
                        "script": "echo \"reduced_params=$SCHEDAR_PARAMS_JSON\""
                    }
                },
                "target_group": "default",
                "timeout_ms": 15000,
                "max_attempts": 1
            }),
        )
        .await;
    assert_eq!(
        mr_job_status,
        reqwest::StatusCode::CREATED,
        "create map_reduce job: {mr_job}"
    );
    let mr_job_id = mr_job["id"].as_str().expect("mr job id").to_string();
    let mr_exec_id = harness.trigger_job(&mr_job_id).await;
    let mr_detail = harness
        .wait_for_execution_status(&mr_exec_id, "succeeded")
        .await;
    let mr_tasks = mr_detail["tasks"].as_array().expect("mr tasks array");
    assert_eq!(
        mr_tasks.len(),
        5,
        "expected map_root + 3 subtasks + reduce, got: {mr_tasks:?}"
    );
    assert!(mr_tasks.iter().any(|t| t["task_role"] == "map_root"));
    assert_eq!(
        mr_tasks
            .iter()
            .filter(|t| t["task_role"] == "map_subtask")
            .count(),
        3
    );
    let reduce_task = mr_tasks
        .iter()
        .find(|t| t["task_role"] == "reduce")
        .expect("reduce task");
    assert_eq!(
        reduce_task["params_json"]["subtask_results"]
            .as_array()
            .expect("subtask_results")
            .len(),
        3
    );

    // 8c. Declarative DAG Workflow: list_items -> dynamic_map double_item (max_concurrency=2) -> sum_all.
    let (wf_status, wf_created) = harness
        .post_json(
            "/api/v1/workflows",
            serde_json::json!({
                "namespace": "default",
                "name": "e2e-dag-dynamic-map",
                "enabled": true,
                "schedule_kind": "none",
                "dag": {
                    "schema_version": 1,
                    "nodes": [
                        {
                            "key": "list_items",
                            "executor_type": "shell",
                            "executor_config": {
                                "script": "echo '::schedar:output::{\"items\":[1,2,3,4]}'"
                            }
                        },
                        {
                            "key": "double_item",
                            "mode": "dynamic_map",
                            "map_config": {
                                "map_from": "nodes.list_items.output.items",
                                "max_concurrency": 2,
                                "max_items": 100,
                                "empty_policy": "skip"
                            },
                            "executor_type": "shell",
                            "executor_config": {
                                "script": "echo \"::schedar:output::$(( {{ item }} * 2 ))\""
                            },
                            "params_json": {
                                "item": "{{ item }}",
                                "item_index": "{{ item_index }}"
                            }
                        },
                        {
                            "key": "sum_all",
                            "executor_type": "shell",
                            "executor_config": {
                                "script": "echo '::schedar:output::{\"done\":true}'"
                            },
                            "params_json": {
                                "outputs": "{{ nodes.double_item.outputs }}"
                            }
                        }
                    ],
                    "edges": [
                        { "from": "list_items", "to": "double_item", "condition": "on_success" },
                        { "from": "double_item", "to": "sum_all", "condition": "on_success" }
                    ]
                }
            }),
        )
        .await;
    assert_eq!(
        wf_status,
        reqwest::StatusCode::CREATED,
        "create workflow: {wf_created}"
    );
    let wf_id = wf_created["workflow"]["id"]
        .as_str()
        .expect("workflow id")
        .to_string();
    let (wf_trig_status, wf_exec) = harness
        .post_json(&format!("/api/v1/workflows/{wf_id}/trigger"), json!({}))
        .await;
    assert_eq!(
        wf_trig_status,
        reqwest::StatusCode::CREATED,
        "trigger workflow: {wf_exec}"
    );
    let wf_exec_id = wf_exec["id"]
        .as_str()
        .expect("workflow exec id")
        .to_string();
    let wf_detail = harness
        .wait_for_execution_status(&wf_exec_id, "succeeded")
        .await;
    let wf_tasks = wf_detail["tasks"].as_array().expect("workflow tasks");
    assert_eq!(
        wf_tasks
            .iter()
            .filter(|t| t["task_role"] == "map_subtask")
            .count(),
        4,
        "expected 4 dynamic_map subtasks"
    );
    let sum_task = wf_tasks
        .iter()
        .find(|t| t["node_key"] == "sum_all")
        .expect("sum_all task");
    assert_eq!(sum_task["params_json"]["outputs"], json!([2, 4, 6, 8]));

    // 9. Graceful shutdown of worker, scheduler, gRPC, and HTTP tasks.
    harness.shutdown().await;
}
