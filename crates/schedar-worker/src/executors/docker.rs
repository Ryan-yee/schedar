//! Docker container executor invoking `docker run --rm` with secret-safe env passing.

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use schedar_proto::v1;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};

use crate::executors::{ExecutionResult, ExecutorContext};
use crate::markers::MarkerCollector;

const READ_BUF_BYTES: usize = 8 * 1024;
const POST_KILL_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Parsed JSON configuration for the `docker` executor.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DockerConfig {
    /// Container image reference (required).
    pub image: String,
    #[serde(default)]
    pub entrypoint: Option<String>,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub volumes: Vec<String>,
    #[serde(default)]
    pub network: Option<String>,
    #[serde(default)]
    pub workdir: Option<String>,
    #[serde(default)]
    pub memory: Option<String>,
    #[serde(default)]
    pub cpus: Option<String>,
    #[serde(default)]
    pub pull: Option<String>,
    #[serde(default)]
    pub extra_args: Vec<String>,
    /// Docker CLI binary path (defaults to `"docker"`).
    #[serde(default)]
    pub docker_bin: Option<String>,
}

fn container_name_for_attempt(attempt_id: &str) -> String {
    let sanitized: String = attempt_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(48)
        .collect();
    format!("schedar-{sanitized}")
}

fn build_docker_args(
    config: &DockerConfig,
    container_name: &str,
    env_keys: &[String],
) -> Result<Vec<String>, String> {
    if config.image.trim().is_empty() {
        return Err("docker config requires a non-empty 'image'".to_string());
    }

    let mut args = vec![
        "run".to_string(),
        "--rm".to_string(),
        "--name".to_string(),
        container_name.to_string(),
    ];

    if let Some(ref pull) = config.pull {
        if !pull.trim().is_empty() {
            args.push("--pull".to_string());
            args.push(pull.trim().to_string());
        }
    }
    if let Some(ref network) = config.network {
        if !network.trim().is_empty() {
            args.push("--network".to_string());
            args.push(network.trim().to_string());
        }
    }
    if let Some(ref workdir) = config.workdir {
        if !workdir.trim().is_empty() {
            args.push("-w".to_string());
            args.push(workdir.trim().to_string());
        }
    }
    if let Some(ref memory) = config.memory {
        if !memory.trim().is_empty() {
            args.push("--memory".to_string());
            args.push(memory.trim().to_string());
        }
    }
    if let Some(ref cpus) = config.cpus {
        if !cpus.trim().is_empty() {
            args.push("--cpus".to_string());
            args.push(cpus.trim().to_string());
        }
    }
    for vol in &config.volumes {
        if !vol.trim().is_empty() {
            args.push("-v".to_string());
            args.push(vol.trim().to_string());
        }
    }
    if let Some(ref entry) = config.entrypoint {
        if !entry.trim().is_empty() {
            args.push("--entrypoint".to_string());
            args.push(entry.trim().to_string());
        }
    }

    // Pass only `-e KEY` so secret values stay in process environment, never in argv.
    for key in env_keys {
        args.push("-e".to_string());
        args.push(key.clone());
    }

    args.extend(config.extra_args.iter().cloned());
    args.push(config.image.trim().to_string());
    args.extend(config.command.iter().cloned());
    args.extend(config.args.iter().cloned());
    Ok(args)
}

/// Executes a task inside a Docker container via the local Docker CLI.
pub(crate) async fn execute(ctx: &ExecutorContext) -> ExecutionResult {
    let config: DockerConfig = match serde_json::from_str(&ctx.executor_config_json) {
        Ok(cfg) => cfg,
        Err(err) => {
            return ExecutionResult::failed(
                None,
                "INVALID_CONFIG",
                format!("invalid docker executor_config_json: {err}"),
                String::new(),
            );
        }
    };

    let docker_bin = config
        .docker_bin
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("docker")
        .to_string();
    let container_name = container_name_for_attempt(&ctx.attempt_id);

    let mut env_map = HashMap::new();
    env_map.insert(
        "SCHEDAR_TASK_INSTANCE_ID".to_string(),
        ctx.task_instance_id.clone(),
    );
    env_map.insert("SCHEDAR_EXECUTION_ID".to_string(), ctx.execution_id.clone());
    env_map.insert("SCHEDAR_ATTEMPT_ID".to_string(), ctx.attempt_id.clone());
    env_map.insert("SCHEDAR_ATTEMPT_NO".to_string(), ctx.attempt_no.to_string());
    env_map.insert(
        "SCHEDAR_IDEMPOTENCY_KEY".to_string(),
        ctx.idempotency_key.clone(),
    );
    env_map.insert("SCHEDAR_PARAMS_JSON".to_string(), ctx.params_json.clone());
    env_map.insert("SCHEDAR_TASK_ROLE".to_string(), ctx.task_role.clone());
    env_map.insert(
        "SCHEDAR_SHARD_INDEX".to_string(),
        ctx.shard_index.to_string(),
    );
    env_map.insert(
        "SCHEDAR_SHARD_TOTAL".to_string(),
        ctx.shard_total.to_string(),
    );
    if !ctx.traceparent.is_empty() {
        env_map.insert("SCHEDAR_TRACEPARENT".to_string(), ctx.traceparent.clone());
        env_map.insert("TRACEPARENT".to_string(), ctx.traceparent.clone());
    }
    for (k, v) in &config.env {
        env_map.insert(k.clone(), v.clone());
    }
    for (k, v) in &ctx.resolved_secrets {
        env_map.insert(k.clone(), v.clone());
    }

    let mut env_keys: Vec<String> = env_map.keys().cloned().collect();
    env_keys.sort();

    let args = match build_docker_args(&config, &container_name, &env_keys) {
        Ok(a) => a,
        Err(msg) => return ExecutionResult::failed(None, "INVALID_CONFIG", msg, String::new()),
    };

    let mut cmd = Command::new(&docker_bin);
    cmd.args(&args)
        .envs(&env_map)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    ctx.log_handle.write_system(&format!(
        "[schedar] docker run image={} container={}\n",
        config.image, container_name
    ));

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            let msg = ctx
                .log_handle
                .redact_str(&format!("failed to spawn docker CLI `{docker_bin}`: {err}"));
            ctx.log_handle.write_system(&format!("[schedar] {msg}\n"));
            return ExecutionResult::failed(None, "SPAWN_FAILED", msg, String::new());
        }
    };

    let pid = child.id();
    let markers = MarkerCollector::new();

    let stdout_task = child.stdout.take().map(|stdout| {
        let log = ctx.log_handle.clone();
        let markers = markers.clone();
        let spawn_client = ctx.spawn_client.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; READ_BUF_BYTES];
            let mut reader = stdout;
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        log.write(v1::LogStream::Stdout, &buf[..n]);
                        markers
                            .feed_bytes(&buf[..n], spawn_client.as_ref(), &log)
                            .await;
                    }
                    Err(_) => break,
                }
            }
            markers.finish(spawn_client.as_ref(), &log).await;
        })
    });
    let stderr_task = child.stderr.take().map(|stderr| {
        let log = ctx.log_handle.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; READ_BUF_BYTES];
            let mut reader = stderr;
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => log.write(v1::LogStream::Stderr, &buf[..n]),
                    Err(_) => break,
                }
            }
        })
    });

    let timeout_fut = async {
        if ctx.timeout_ms > 0 {
            tokio::time::sleep(Duration::from_millis(ctx.timeout_ms as u64)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(timeout_fut);

    let outcome = tokio::select! {
        status = child.wait() => WaitOutcome::Exited(status),
        _ = ctx.cancel_token.cancelled() => {
            let grace_ms = ctx.cancel_grace_period_ms();
            ctx.log_handle.write_system(&format!(
                "[schedar] canceling docker container {container_name} (grace={}ms)\n",
                grace_ms
            ));
            stop_container(&docker_bin, &container_name, grace_ms).await;
            terminate_child(&mut child, pid, Duration::from_millis(u64::from(grace_ms))).await;
            WaitOutcome::Canceled
        }
        _ = &mut timeout_fut => {
            let grace_ms = ctx.cancel_grace_period_ms();
            ctx.log_handle.write_system(&format!(
                "[schedar] docker task timed out after {}ms; stopping {container_name}\n",
                ctx.timeout_ms
            ));
            stop_container(&docker_bin, &container_name, grace_ms).await;
            terminate_child(&mut child, pid, Duration::from_millis(u64::from(grace_ms))).await;
            WaitOutcome::TimedOut
        }
    };

    let _ = tokio::time::timeout(POST_KILL_DRAIN_TIMEOUT, async {
        if let Some(t) = stdout_task {
            let _ = t.await;
        }
        if let Some(t) = stderr_task {
            let _ = t.await;
        }
    })
    .await;

    match outcome {
        WaitOutcome::Exited(Ok(status)) => {
            let exit_code = status.code();
            if let Some(err) = markers.spawn_error() {
                return ExecutionResult::failed(
                    exit_code,
                    "SPAWN_SUBTASKS_FAILED",
                    err,
                    markers.output_json(),
                );
            }
            if status.success() {
                ExecutionResult::succeeded(exit_code, markers.output_json())
            } else {
                let err_msg = match exit_code {
                    Some(c) => format!("docker exited with code {c}"),
                    None => "docker terminated unsuccessfully".to_string(),
                };
                ExecutionResult::failed(exit_code, "NON_ZERO_EXIT", err_msg, markers.output_json())
            }
        }
        WaitOutcome::Exited(Err(err)) => ExecutionResult::failed(
            None,
            "WAIT_FAILED",
            ctx.log_handle
                .redact_str(&format!("failed waiting for docker: {err}")),
            String::new(),
        ),
        WaitOutcome::Canceled => ExecutionResult::canceled("docker task canceled"),
        WaitOutcome::TimedOut => {
            ExecutionResult::timed_out(format!("docker task timed out after {}ms", ctx.timeout_ms))
        }
    }
}

enum WaitOutcome {
    Exited(std::io::Result<std::process::ExitStatus>),
    Canceled,
    TimedOut,
}

async fn stop_container(docker_bin: &str, container_name: &str, grace_ms: u32) {
    let grace_secs = (grace_ms / 1000).max(1).to_string();
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        Command::new(docker_bin)
            .args(["stop", "-t", &grace_secs, container_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status(),
    )
    .await;
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(docker_bin)
            .args(["rm", "-f", container_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status(),
    )
    .await;
}

async fn terminate_child(child: &mut Child, pid: Option<u32>, grace: Duration) {
    #[cfg(unix)]
    {
        if let Some(pid) = pid {
            unsafe {
                libc::killpg(pid as libc::pid_t, libc::SIGTERM);
            }
        } else {
            let _ = child.start_kill();
        }
        if tokio::time::timeout(grace, child.wait()).await.is_err() {
            if let Some(pid) = pid {
                unsafe {
                    libc::killpg(pid as libc::pid_t, libc::SIGKILL);
                }
            } else {
                let _ = child.start_kill();
            }
            let _ = tokio::time::timeout(POST_KILL_DRAIN_TIMEOUT, child.wait()).await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, grace);
        let _ = child.kill().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn make_ctx(config: serde_json::Value, secrets: HashMap<String, String>) -> ExecutorContext {
        let (tx, _rx) = mpsc::channel(64);
        let redactor = SecretRedactor::from_secrets(&secrets);
        let log_handle = AttemptLogHandle::new(
            "docker-att-123".to_string(),
            redactor,
            LogBufferConfig::new(64 * 1024),
            tx,
        );
        ExecutorContext {
            task_instance_id: "ti-docker".to_string(),
            execution_id: "ex-docker".to_string(),
            attempt_id: "docker-att-123".to_string(),
            attempt_no: 1,
            namespace: "default".to_string(),
            node_key: "docker".to_string(),
            task_role: "normal".to_string(),
            shard_index: 0,
            shard_total: 1,
            idempotency_key: "ti-docker:1".to_string(),
            params_json: "{}".to_string(),
            executor_config_json: config.to_string(),
            resolved_secrets: secrets,
            timeout_ms: 5_000,
            traceparent: String::new(),
            cancel_token: CancellationToken::new(),
            cancel_grace_period_ms: Arc::new(AtomicU32::new(500)),
            spawn_client: None,
            progress_reporter: None,
            log_handle,
        }
    }

    #[test]
    fn docker_args_never_embed_secret_values_in_argv() {
        let cfg = DockerConfig {
            image: "alpine:3.20".to_string(),
            command: vec!["echo".to_string(), "ok".to_string()],
            memory: Some("256m".to_string()),
            ..Default::default()
        };
        let keys = vec!["API_TOKEN".to_string(), "SCHEDAR_TASK_ROLE".to_string()];
        let args = build_docker_args(&cfg, "schedar-test", &keys).unwrap();
        assert!(args.contains(&"--rm".to_string()));
        assert!(args.contains(&"API_TOKEN".to_string()));
        assert!(!args.iter().any(|a| a.contains('=')));
        assert!(args.ends_with(&[
            "alpine:3.20".to_string(),
            "echo".to_string(),
            "ok".to_string()
        ]));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn docker_executor_runs_mock_cli_and_captures_output_marker() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("schedar-docker-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let bin = dir.join("mock-docker");
        std::fs::write(
            &bin,
            "#!/bin/sh\necho '::schedar:output::{\"ok\":true,\"token_len\":'${#MY_TOK}'}'\nexit 0\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&bin).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&bin, perms).unwrap();

        let mut secrets = HashMap::new();
        secrets.insert("MY_TOK".to_string(), "super-secret".to_string());
        let ctx = make_ctx(
            serde_json::json!({
                "image": "alpine:latest",
                "docker_bin": bin.to_string_lossy(),
            }),
            secrets,
        );
        let res = execute(&ctx).await;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(res.status, v1::TaskTerminalStatus::Succeeded, "{res:?}");
        assert_eq!(res.output_json, r#"{"ok":true,"token_len":12}"#);
    }
}
