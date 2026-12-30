//! Cross-language SDK conformance test suite running against a real in-process Schedar server.
//!
//! Covers the 6 shared contract tests across Rust (`schedar-sdk`), Go (`sdks/go`),
//! Python (`sdks/python`), Java (`sdks/java`), C++ (`sdks/cpp`), and C# (`sdks/csharp`).

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures::stream::Stream;
use reqwest::Client;
use schedar_api::{build_router, AppState, SchedulerBridge};
use schedar_core::{MasterKey, MasterKeyRing, TaskAttemptStatus, TaskLogChunk};
use schedar_scheduler::{SchedulerConfig, SchedulerHandle, SchedulerService};
use schedar_sdk::{HandlerError, SubtaskSpec, WorkerBuilder};
use schedar_storage::CancelAffectedTask;
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server as TonicServer;
use uuid::Uuid;

const POLL_INTERVAL: Duration = Duration::from_millis(80);
const WAIT_TIMEOUT: Duration = Duration::from_secs(15);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const SECRET_VALUE: &str = "super-secret-value-42";

#[derive(Clone)]
struct ConformanceBridge(SchedulerHandle);

#[async_trait]
impl SchedulerBridge for ConformanceBridge {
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

    async fn set_worker_draining(&self, worker_id: Uuid, draining: bool) {
        self.0.set_worker_draining(worker_id, draining).await;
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

struct ServerHarness {
    _tempdir: tempfile::TempDir,
    base_url: String,
    grpc_url: String,
    client: Client,
    server_shutdown: CancellationToken,
    scheduler_task: JoinHandle<Result<(), schedar_scheduler::SchedulerError>>,
    grpc_task: JoinHandle<Result<(), tonic::transport::Error>>,
    http_task: JoinHandle<Result<(), io::Error>>,
}

impl ServerHarness {
    async fn start() -> Self {
        let tempdir = tempfile::tempdir().expect("create tempdir");
        let db_path = tempdir.path().join("sdk-conformance.db");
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
            scheduler_id: "conformance-scheduler".to_string(),
            advertise_addr: grpc_addr.to_string(),
            trigger_poll_interval: Duration::from_millis(80),
            dispatch_poll_interval: Duration::from_millis(80),
            reaper_interval: Duration::from_millis(400),
            secret_master_key: Some(Arc::clone(&master_key)),
            ..Default::default()
        };

        let scheduler = SchedulerService::new(Arc::clone(&storage), sched_cfg);
        let handle = scheduler.handle();
        let grpc_service = scheduler.grpc_service();

        let bridge: Arc<dyn SchedulerBridge> = Arc::new(ConformanceBridge(handle));
        let app = build_router(
            AppState::new(Arc::clone(&storage), bridge).with_secret_master_key(Some(master_key)),
        );

        let server_shutdown = CancellationToken::new();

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

        let harness = Self {
            _tempdir: tempdir,
            base_url: format!("http://{http_addr}"),
            grpc_url: format!("http://{grpc_addr}"),
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("build reqwest client"),
            server_shutdown,
            scheduler_task,
            grpc_task,
            http_task,
        };
        harness.wait_for_ready().await;
        harness
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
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
            "GET {path} returned {}",
            resp.status()
        );
        resp.json().await.expect("parse GET JSON")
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
        let json_body: Value = resp.json().await.expect("parse POST JSON");
        (status, json_body)
    }

    async fn wait_for_ready(&self) {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            if let Ok(resp) = self.client.get(self.url("/readyz")).send().await {
                if resp.status().is_success() {
                    return;
                }
            }
            assert!(Instant::now() < deadline, "timed out waiting for /readyz");
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn wait_for_worker_online(&self, worker_key: &str) -> String {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            let body = self.get_json("/api/v1/workers").await;
            if let Some(items) = body["items"].as_array() {
                if let Some(w) = items.iter().find(|w| {
                    w["worker_key"].as_str() == Some(worker_key)
                        && w["status"].as_str() == Some("online")
                }) {
                    return w["id"].as_str().expect("worker id").to_string();
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for worker `{worker_key}` online; last response: {body}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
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

    async fn create_sdk_job(&self, name: &str, config: Value, secret_refs: Value) -> String {
        let (status, job) = self
            .post_json(
                "/api/v1/jobs",
                json!({
                    "name": name,
                    "schedule_kind": "none",
                    "executor_type": "sdk",
                    "executor_config": config,
                    "secret_refs": secret_refs,
                }),
            )
            .await;
        assert_eq!(status, reqwest::StatusCode::CREATED, "create job: {job}");
        job["id"].as_str().expect("job id").to_string()
    }

    async fn trigger_job(&self, job_id: &str, params: Value, traceparent: Option<&str>) -> String {
        let mut payload = json!({ "params": params });
        if let Some(tp) = traceparent {
            payload["traceparent"] = json!(tp);
        }
        let (status, exec) = self
            .post_json(&format!("/api/v1/jobs/{job_id}/trigger"), payload)
            .await;
        assert_eq!(status, reqwest::StatusCode::CREATED, "trigger job: {exec}");
        exec["id"].as_str().expect("exec id").to_string()
    }

    async fn shutdown(self) {
        self.server_shutdown.cancel();
        let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, self.scheduler_task).await;
        let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, self.grpc_task).await;
        let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, self.http_task).await;
    }
}

enum WorkerHandle {
    InProcess {
        shutdown: CancellationToken,
        task: JoinHandle<Result<(), schedar_sdk::SdkError>>,
    },
    Process(Child),
}

impl WorkerHandle {
    fn trigger_graceful_stop(&mut self) {
        match self {
            Self::InProcess { shutdown, .. } => shutdown.cancel(),
            Self::Process(child) => {
                #[cfg(unix)]
                unsafe {
                    libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
                }
                #[cfg(not(unix))]
                {
                    let _ = child.kill();
                }
            }
        }
    }

    async fn wait_exit(self) {
        match self {
            Self::InProcess { task, .. } => {
                let res = tokio::time::timeout(SHUTDOWN_TIMEOUT, task)
                    .await
                    .expect("in-process worker exit timeout")
                    .expect("in-process worker join");
                assert!(res.is_ok(), "in-process worker error: {res:?}");
            }
            Self::Process(mut child) => {
                let status = tokio::task::spawn_blocking(move || {
                    let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
                    loop {
                        match child.try_wait() {
                            Ok(Some(st)) => return st,
                            Ok(None) if Instant::now() < deadline => {
                                std::thread::sleep(Duration::from_millis(50));
                            }
                            Ok(None) => {
                                let _ = child.kill();
                                panic!(
                                    "external worker process did not exit cleanly within timeout"
                                );
                            }
                            Err(err) => panic!("wait worker process: {err}"),
                        }
                    }
                })
                .await
                .expect("wait blocking join");
                assert!(status.success(), "worker exited with status: {status}");
            }
        }
    }
}

async fn run_conformance_suite(
    harness: &ServerHarness,
    worker_key: &str,
    mut worker: WorkerHandle,
) {
    // 1. Register & Handler routing.
    let worker_id = harness.wait_for_worker_online(worker_key).await;

    let (sec_status, sec_body) = harness
        .post_json(
            "/api/v1/secrets",
            json!({
                "namespace": "default",
                "name": "API_SECRET",
                "value": SECRET_VALUE,
                "description": "conformance secret"
            }),
        )
        .await;
    assert_eq!(
        sec_status,
        reqwest::StatusCode::CREATED,
        "upsert secret: {sec_body}"
    );

    let missing_job = harness
        .create_sdk_job(
            "unregistered-handler-job",
            json!({ "handler": "unregistered_xyz" }),
            json!([]),
        )
        .await;
    let missing_exec = harness.trigger_job(&missing_job, json!({}), None).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    let missing_detail = harness
        .get_json(&format!("/api/v1/executions/{missing_exec}"))
        .await;
    assert_eq!(
        missing_detail["execution"]["status"].as_str(),
        Some("pending"),
        "task for unregistered handler must not be dispatched: {missing_detail}"
    );
    let _ = harness
        .post_json(
            &format!("/api/v1/executions/{missing_exec}/cancel"),
            json!({}),
        )
        .await;

    // 2. Execution, inputs, traceparent, secret injection, and structured output.
    let trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let echo_job = harness
        .create_sdk_job(
            "echo-job",
            json!({ "handler": "echo" }),
            json!(["API_SECRET"]),
        )
        .await;
    let echo_exec = harness
        .trigger_job(&echo_job, json!({ "hello": "world" }), Some(trace))
        .await;
    let echo_detail = harness
        .wait_for_execution_status(&echo_exec, "succeeded")
        .await;
    let echo_out = &echo_detail["tasks"][0]["output_json"];
    assert_eq!(
        echo_out["handler"],
        json!("echo"),
        "echo output: {echo_out}"
    );
    assert_eq!(echo_out["echo"], json!({ "hello": "world" }));
    assert_eq!(echo_out["traceparent"], json!(trace));
    assert_eq!(echo_out["secret_len"], json!(SECRET_VALUE.len()));

    // 3. Log streaming, secret redaction (raw + base64), and trailing log ordering.
    let echo_attempt_id = echo_detail["attempts"][0]["id"]
        .as_str()
        .expect("echo attempt id");
    let logs_body = harness
        .get_json(&format!("/api/v1/attempts/{echo_attempt_id}/logs"))
        .await;
    let combined_logs: String = logs_body["items"]
        .as_array()
        .expect("log items array")
        .iter()
        .filter_map(|c| c["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    let secret_b64 = STANDARD.encode(SECRET_VALUE.as_bytes());
    assert!(
        !combined_logs.contains(SECRET_VALUE),
        "raw secret leaked into logs: {combined_logs}"
    );
    assert!(
        !combined_logs.contains(&secret_b64),
        "base64 secret leaked into logs: {combined_logs}"
    );
    assert!(
        combined_logs.contains("***REDACTED***"),
        "expected ***REDACTED*** placeholder in logs: {combined_logs}"
    );
    assert!(
        combined_logs.contains("echo_trailing_line"),
        "expected trailing log line before TaskCompleted: {combined_logs}"
    );

    // 4. Progress reporting and cooperative cancellation.
    let prog_job = harness
        .create_sdk_job(
            "progress-cancel-job",
            json!({ "handler": "progress_cancel" }),
            json!([]),
        )
        .await;
    let prog_exec = harness.trigger_job(&prog_job, json!({}), None).await;
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let d = harness
            .get_json(&format!("/api/v1/executions/{prog_exec}"))
            .await;
        if d["tasks"][0]["progress_percent"].as_i64() == Some(42)
            && d["tasks"][0]["progress_message"].as_str() == Some("halfway")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for TaskProgress(42, halfway); last detail: {d}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    let (cancel_status, _) = harness
        .post_json(&format!("/api/v1/executions/{prog_exec}/cancel"), json!({}))
        .await;
    assert_eq!(cancel_status, reqwest::StatusCode::OK);
    harness
        .wait_for_execution_status(&prog_exec, "canceled")
        .await;

    // 5. Dynamic SpawnSubtasks (duplicate batch_id idempotency) & Reduce.
    let (mr_status, mr_job) = harness
        .post_json(
            "/api/v1/jobs",
            json!({
                "name": "sdk-map-reduce",
                "schedule_kind": "none",
                "dispatch_mode": "map_reduce",
                "executor_type": "sdk",
                "executor_config": {
                    "handler": "mr_split",
                    "reduce_config": {
                        "handler": "mr_reduce"
                    }
                }
            }),
        )
        .await;
    assert_eq!(
        mr_status,
        reqwest::StatusCode::CREATED,
        "create mr job: {mr_job}"
    );
    let mr_job_id = mr_job["id"].as_str().expect("mr job id");
    let mr_exec = harness.trigger_job(mr_job_id, json!({}), None).await;
    let mr_detail = harness
        .wait_for_execution_status(&mr_exec, "succeeded")
        .await;
    let mr_tasks = mr_detail["tasks"].as_array().expect("mr tasks");
    assert_eq!(
        mr_tasks
            .iter()
            .filter(|t| t["task_role"] == "map_subtask")
            .count(),
        3,
        "duplicate batch_id must create exactly 3 subtasks: {mr_tasks:?}"
    );
    let reduce_task = mr_tasks
        .iter()
        .find(|t| t["task_role"] == "reduce")
        .expect("reduce task");
    assert_eq!(reduce_task["output_json"]["total"], json!(12));
    assert_eq!(reduce_task["output_json"]["count"], json!(3));

    // 6. Online Drain & graceful exit preserving in-flight task.
    let slow_job = harness
        .create_sdk_job(
            "slow-drain-job",
            json!({ "handler": "slow_drain" }),
            json!([]),
        )
        .await;
    let slow_exec = harness.trigger_job(&slow_job, json!({}), None).await;
    let run_deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let d = harness
            .get_json(&format!("/api/v1/executions/{slow_exec}"))
            .await;
        if d["execution"]["status"].as_str() == Some("running") {
            break;
        }
        assert!(
            Instant::now() < run_deadline,
            "slow_drain never entered running"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    let (drain_status, _) = harness
        .post_json(&format!("/api/v1/workers/{worker_id}/drain"), json!({}))
        .await;
    assert_eq!(drain_status, reqwest::StatusCode::OK);
    worker.trigger_graceful_stop();

    let slow_detail = harness
        .wait_for_execution_status(&slow_exec, "succeeded")
        .await;
    assert_eq!(
        slow_detail["tasks"][0]["output_json"]["drained_ok"],
        json!(true)
    );
    worker.wait_exit().await;
}

#[tokio::test]
async fn rust_sdk_passes_conformance_suite() {
    let harness = ServerHarness::start().await;
    let worker_key = "conformance-rust";
    let shutdown = CancellationToken::new();

    let sdk_worker = WorkerBuilder::new(harness.grpc_url.clone(), worker_key)
        .group("default")
        .max_slots(4)
        .register_handler("echo", |ctx| async move {
            let params = ctx.params_json()?;
            let secret = ctx.secret("API_SECRET").unwrap_or("").to_string();
            ctx.log_stdout(&format!("params={params} trace={}", ctx.traceparent()));
            if !secret.is_empty() {
                let b64 = STANDARD.encode(secret.as_bytes());
                ctx.log_stdout(&format!("raw_secret={secret} b64_secret={b64}"));
            }
            ctx.log_stdout("echo_trailing_line");
            Ok(json!({
                "echo": params,
                "traceparent": ctx.traceparent(),
                "secret_len": secret.len(),
                "handler": "echo",
            }))
        })
        .register_handler("progress_cancel", |ctx| async move {
            ctx.report_progress(42, "halfway").await?;
            ctx.log_stdout("waiting for cancel");
            ctx.cancelled().await;
            Err(HandlerError::canceled("canceled by test"))
        })
        .register_handler("mr_split", |ctx| async move {
            let specs: Vec<SubtaskSpec> = [1, 2, 3]
                .into_iter()
                .enumerate()
                .map(|(i, v)| {
                    SubtaskSpec::new(format!("map_{i}"), json!({ "v": v }))
                        .with_executor_config(json!({ "handler": "mr_map" }))
                })
                .collect();
            let _ = ctx
                .spawn_subtasks("batch-idempotent", specs.clone())
                .await?;
            let _ = ctx.spawn_subtasks("batch-idempotent", specs).await?;
            Ok(json!({ "spawned": 3 }))
        })
        .register_handler("mr_map", |ctx| async move {
            let params = ctx.params_json()?;
            let v = params.get("v").and_then(Value::as_i64).unwrap_or(0);
            Ok(json!({ "doubled": v * 2 }))
        })
        .register_handler("mr_reduce", |ctx| async move {
            let params = ctx.params_json()?;
            let results = params
                .get("subtask_results")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let total: i64 = results
                .iter()
                .filter_map(|item| {
                    item.get("output")
                        .or_else(|| item.get("output_json"))
                        .and_then(|o| o.get("doubled"))
                        .or_else(|| item.get("doubled"))
                        .and_then(Value::as_i64)
                })
                .sum();
            Ok(json!({ "total": total, "count": results.len() }))
        })
        .register_handler("slow_drain", |ctx| async move {
            ctx.log_stdout("slow_drain_started");
            let _ = ctx.report_progress(10, "working").await;
            tokio::time::sleep(Duration::from_millis(1200)).await;
            ctx.log_stdout("slow_drain_finished");
            Ok(json!({ "drained_ok": true }))
        })
        .build()
        .expect("build rust sdk worker");

    let run_shutdown = shutdown.clone();
    let task = tokio::spawn(async move { sdk_worker.run(run_shutdown).await });

    run_conformance_suite(
        &harness,
        worker_key,
        WorkerHandle::InProcess { shutdown, task },
    )
    .await;
    harness.shutdown().await;
}

fn require_conformance() -> bool {
    std::env::var("SCHEDAR_REQUIRE_CONFORMANCE").as_deref() == Ok("1")
}

fn skip_or_fail(msg: &str) {
    if require_conformance() {
        panic!("SCHEDAR_REQUIRE_CONFORMANCE=1 but prerequisite failed: {msg}");
    }
    eprintln!("SKIP: {msg}");
}

fn resolve_explicit_bin(var: &str, repo_root: &Path) -> Option<PathBuf> {
    let raw = std::env::var(var).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = PathBuf::from(trimmed);
    if path.is_relative() {
        Some(repo_root.join(path))
    } else {
        Some(path)
    }
}

#[tokio::test]
async fn go_sdk_passes_conformance_suite() {
    if Command::new("go").arg("version").output().is_err() {
        skip_or_fail("`go` toolchain not available");
        return;
    }

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root");
    let go_dir = repo_root.join("sdks/go");
    let tempdir = tempfile::tempdir().expect("tempdir for go worker binary");
    let bin_path = tempdir.path().join("go-conformance-worker");

    let allow_network = std::env::var("SCHEDAR_ALLOW_NETWORK").as_deref() == Ok("1");
    let mut cmd = Command::new("go");
    cmd.current_dir(&go_dir);
    if !allow_network {
        cmd.env("GOPROXY", "off");
    }
    cmd.args(["build", "-buildvcs=false", "-o"])
        .arg(&bin_path)
        .arg("./cmd/conformance-worker");
    let build_out = cmd.output().expect("run go build");
    if !build_out.status.success() {
        let detail = format!(
            "go build failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&build_out.stdout),
            String::from_utf8_lossy(&build_out.stderr)
        );
        if !allow_network && !require_conformance() {
            skip_or_fail(&format!(
                "Go modules not cached for offline build ({})",
                String::from_utf8_lossy(&build_out.stderr).trim()
            ));
            return;
        }
        panic!("{detail}");
    }

    let harness = ServerHarness::start().await;
    let worker_key = "conformance-go";
    let child = Command::new(&bin_path)
        .args([
            "--server",
            &harness.grpc_url,
            "--worker-key",
            worker_key,
            "--group",
            "default",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn go conformance worker");

    run_conformance_suite(&harness, worker_key, WorkerHandle::Process(child)).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn python_sdk_passes_conformance_suite() {
    let check = Command::new("python3")
        .args(["-c", "import grpc, google.protobuf"])
        .output();
    if !check.map(|o| o.status.success()).unwrap_or(false) {
        skip_or_fail("python3 `grpc` / `protobuf` packages not installed locally");
        return;
    }

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root");
    let script = repo_root.join("sdks/python/conformance_worker.py");

    let harness = ServerHarness::start().await;
    let worker_key = "conformance-python";
    let child = Command::new("python3")
        .arg(&script)
        .args([
            "--server",
            &harness.grpc_url,
            "--worker-key",
            worker_key,
            "--group",
            "default",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn python conformance worker");

    run_conformance_suite(&harness, worker_key, WorkerHandle::Process(child)).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn java_sdk_passes_conformance_suite() {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root");
    let bin_path =
        if let Some(explicit) = resolve_explicit_bin("SCHEDAR_JAVA_CONFORMANCE_BIN", &repo_root) {
            explicit
        } else {
            if Command::new("gradle").arg("--version").output().is_err() {
                skip_or_fail("`gradle` toolchain not available");
                return;
            }
            let java_dir = repo_root.join("sdks/java");
            let allow_network = std::env::var("SCHEDAR_ALLOW_NETWORK").as_deref() == Ok("1");
            let mut cmd = Command::new("gradle");
            cmd.current_dir(&java_dir).arg("--no-daemon");
            if !allow_network {
                cmd.arg("--offline");
            }
            cmd.arg("installDist");
            let build_out = cmd.output().expect("run gradle installDist");
            if !build_out.status.success() {
                let detail = format!(
                    "gradle installDist failed:\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&build_out.stdout),
                    String::from_utf8_lossy(&build_out.stderr)
                );
                if !allow_network && !require_conformance() {
                    skip_or_fail(&format!(
                        "Java SDK Gradle dependencies not cached for offline build ({})",
                        String::from_utf8_lossy(&build_out.stderr).trim()
                    ));
                    return;
                }
                panic!("{detail}");
            }
            java_dir.join("build/install/schedar-sdk/bin/schedar-sdk")
        };

    let harness = ServerHarness::start().await;
    let worker_key = "conformance-java";
    let child = Command::new(&bin_path)
        .args([
            "--server",
            &harness.grpc_url,
            "--worker-key",
            worker_key,
            "--group",
            "default",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn java conformance worker");

    run_conformance_suite(&harness, worker_key, WorkerHandle::Process(child)).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn cpp_sdk_passes_conformance_suite() {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root");
    let bin_path =
        if let Some(explicit) = resolve_explicit_bin("SCHEDAR_CPP_CONFORMANCE_BIN", &repo_root) {
            explicit
        } else {
            let has_cmake = Command::new("cmake").arg("--version").output().is_ok();
            let has_plugin = Command::new("which")
                .arg("grpc_cpp_plugin")
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false);
            if !has_cmake || !has_plugin {
                skip_or_fail(
                    "C++ gRPC build tools (`cmake` + `grpc_cpp_plugin`) not available locally",
                );
                return;
            }
            let cpp_dir = repo_root.join("sdks/cpp");
            let build_dir = cpp_dir.join("build");
            let cfg = Command::new("cmake")
                .args(["-S"])
                .arg(&cpp_dir)
                .arg("-B")
                .arg(&build_dir)
                .output()
                .expect("run cmake configure");
            assert!(
                cfg.status.success(),
                "cmake configure failed: {}",
                String::from_utf8_lossy(&cfg.stderr)
            );
            let bld = Command::new("cmake")
                .args(["--build"])
                .arg(&build_dir)
                .output()
                .expect("run cmake build");
            assert!(
                bld.status.success(),
                "cmake build failed: {}",
                String::from_utf8_lossy(&bld.stderr)
            );
            build_dir.join("schedar_conformance_worker")
        };

    let harness = ServerHarness::start().await;
    let worker_key = "conformance-cpp";
    let child = Command::new(&bin_path)
        .args([
            "--server",
            &harness.grpc_url,
            "--worker-key",
            worker_key,
            "--group",
            "default",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn cpp conformance worker");

    run_conformance_suite(&harness, worker_key, WorkerHandle::Process(child)).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn csharp_sdk_passes_conformance_suite() {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root");
    let bin_path = if let Some(explicit) =
        resolve_explicit_bin("SCHEDAR_CSHARP_CONFORMANCE_BIN", &repo_root)
    {
        explicit
    } else {
        let proj =
            repo_root.join("sdks/csharp/examples/ConformanceWorker/ConformanceWorker.csproj");
        let out_dir = repo_root.join("sdks/csharp/out");
        let status = Command::new("dotnet")
            .args(["build", "--no-restore", "-c", "Release", "-o"])
            .arg(&out_dir)
            .arg(&proj)
            .output();
        if !status.map(|o| o.status.success()).unwrap_or(false) {
            skip_or_fail("C# SDK NuGet packages not restored locally (set SCHEDAR_CSHARP_CONFORMANCE_BIN or run dotnet restore)");
            return;
        }
        out_dir.join("ConformanceWorker")
    };

    let harness = ServerHarness::start().await;
    let worker_key = "conformance-csharp";
    let child = Command::new(&bin_path)
        .args([
            "--server",
            &harness.grpc_url,
            "--worker-key",
            worker_key,
            "--group",
            "default",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn csharp conformance worker");

    run_conformance_suite(&harness, worker_key, WorkerHandle::Process(child)).await;
    harness.shutdown().await;
}
