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

/// Parsed JSON configuration for the `shell` executor.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ShellConfig {
    /// Executable path or command string.
    #[serde(default)]
    pub command: Option<String>,
    /// Arguments passed to `command` (or positional args to `script`).
    #[serde(default)]
    pub args: Vec<String>,
    /// Shell binary used for `script` mode (defaults to `/bin/sh`).
    #[serde(default)]
    pub shell: Option<String>,
    /// Inline script body executed via `<shell> -c <script>`.
    #[serde(default)]
    pub script: Option<String>,
    /// Extra environment variables.
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Optional working directory.
    #[serde(default)]
    pub cwd: Option<String>,
}

pub(crate) struct ShellEnv<'a> {
    pub task_instance_id: &'a str,
    pub execution_id: &'a str,
    pub attempt_id: &'a str,
    pub attempt_no: u32,
    pub idempotency_key: &'a str,
    pub params_json: &'a str,
    pub task_role: &'a str,
    pub shard_index: u32,
    pub shard_total: u32,
    pub traceparent: &'a str,
    pub resolved_secrets: &'a HashMap<String, String>,
}

/// Executes a shell command or script with streaming logs, timeout, and process-group cancellation.
pub(crate) async fn execute(env_meta: ShellEnv<'_>, ctx: &ExecutorContext) -> ExecutionResult {
    let config: ShellConfig = match serde_json::from_str(&ctx.executor_config_json) {
        Ok(cfg) => cfg,
        Err(err) => {
            return ExecutionResult::failed(
                None,
                "INVALID_CONFIG",
                format!("invalid shell executor_config_json: {err}"),
                String::new(),
            );
        }
    };

    let mut cmd = match build_command(&config) {
        Ok(cmd) => cmd,
        Err(err) => {
            return ExecutionResult::failed(None, "INVALID_CONFIG", err, String::new());
        }
    };

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if let Some(ref cwd) = config.cwd {
        if !cwd.trim().is_empty() {
            cmd.current_dir(cwd);
        }
    }

    // Standard Schedar runtime environment variables.
    cmd.env("SCHEDAR_TASK_INSTANCE_ID", env_meta.task_instance_id);
    cmd.env("SCHEDAR_EXECUTION_ID", env_meta.execution_id);
    cmd.env("SCHEDAR_ATTEMPT_ID", env_meta.attempt_id);
    cmd.env("SCHEDAR_ATTEMPT_NO", env_meta.attempt_no.to_string());
    cmd.env("SCHEDAR_IDEMPOTENCY_KEY", env_meta.idempotency_key);
    cmd.env("SCHEDAR_PARAMS_JSON", env_meta.params_json);
    cmd.env("SCHEDAR_TASK_ROLE", env_meta.task_role);
    cmd.env("SCHEDAR_SHARD_INDEX", env_meta.shard_index.to_string());
    cmd.env("SCHEDAR_SHARD_TOTAL", env_meta.shard_total.to_string());
    if !env_meta.traceparent.is_empty() {
        cmd.env("SCHEDAR_TRACEPARENT", env_meta.traceparent);
        cmd.env("TRACEPARENT", env_meta.traceparent);
    }

    for (k, v) in &config.env {
        cmd.env(k, v);
    }
    for (k, v) in env_meta.resolved_secrets {
        cmd.env(k, v);
    }

    // Isolate into its own process group so two-stage cancellation kills grandchildren too.
    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            let msg = ctx
                .log_handle
                .redact_str(&format!("failed to spawn shell process: {err}"));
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
        tokio::spawn(pump_stdout(stdout, log, markers, spawn_client))
    });
    let stderr_task = child.stderr.take().map(|stderr| {
        let log = ctx.log_handle.clone();
        tokio::spawn(pump_stream(stderr, v1::LogStream::Stderr, log))
    });

    let timeout_future = async {
        if ctx.timeout_ms > 0 {
            tokio::time::sleep(Duration::from_millis(ctx.timeout_ms as u64)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(timeout_future);

    let outcome = tokio::select! {
        status = child.wait() => {
            WaitOutcome::Exited(status)
        }
        _ = ctx.cancel_token.cancelled() => {
            let grace_ms = ctx.cancel_grace_period_ms();
            ctx.log_handle.write_system(&format!(
                "[schedar] canceling task (two-stage SIGTERM -> SIGKILL, grace={}ms)\n",
                grace_ms
            ));
            let forced = two_stage_terminate(&mut child, pid, Duration::from_millis(u64::from(grace_ms))).await;
            WaitOutcome::Canceled { forced }
        }
        _ = &mut timeout_future => {
            let grace_ms = ctx.cancel_grace_period_ms();
            ctx.log_handle.write_system(&format!(
                "[schedar] task timed out after {}ms (two-stage SIGTERM -> SIGKILL, grace={}ms)\n",
                ctx.timeout_ms, grace_ms
            ));
            let forced = two_stage_terminate(&mut child, pid, Duration::from_millis(u64::from(grace_ms))).await;
            WaitOutcome::TimedOut { forced }
        }
    };

    // Drain stdout/stderr readers with a bounded safety timeout after process exit/kill.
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
                    Some(code) => format!("process exited with code {code}"),
                    None => describe_signal(&status),
                };
                ExecutionResult::failed(exit_code, "NON_ZERO_EXIT", err_msg, markers.output_json())
            }
        }
        WaitOutcome::Exited(Err(err)) => ExecutionResult::failed(
            None,
            "WAIT_FAILED",
            ctx.log_handle
                .redact_str(&format!("failed waiting for process: {err}")),
            String::new(),
        ),
        WaitOutcome::Canceled { forced } => {
            let suffix = if forced { " (killed via SIGKILL)" } else { "" };
            ExecutionResult::canceled(format!("task canceled{suffix}"))
        }
        WaitOutcome::TimedOut { forced } => {
            let suffix = if forced { " (killed via SIGKILL)" } else { "" };
            ExecutionResult::timed_out(format!("task timed out after {}ms{suffix}", ctx.timeout_ms))
        }
    }
}

enum WaitOutcome {
    Exited(std::io::Result<std::process::ExitStatus>),
    Canceled { forced: bool },
    TimedOut { forced: bool },
}

fn build_command(config: &ShellConfig) -> Result<Command, String> {
    let default_shell = config
        .shell
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("/bin/sh");

    if let Some(ref script) = config.script {
        let mut cmd = Command::new(default_shell);
        cmd.arg("-c").arg(script);
        if !config.args.is_empty() {
            cmd.arg("--").args(&config.args);
        }
        return Ok(cmd);
    }

    let command = config
        .command
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "shell config requires either 'script' or 'command'".to_string())?;

    // If no explicit args are supplied and either a shell is specified or the command looks like
    // a shell command line (e.g. `"echo hi"` or pipes/redirects), run through `<shell> -c`.
    let use_shell = config.args.is_empty()
        && (config
            .shell
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || needs_shell_interpretation(command));

    if use_shell {
        let mut cmd = Command::new(default_shell);
        cmd.arg("-c").arg(command);
        Ok(cmd)
    } else {
        let mut cmd = Command::new(command);
        cmd.args(&config.args);
        Ok(cmd)
    }
}

fn needs_shell_interpretation(command: &str) -> bool {
    command.chars().any(|c| {
        matches!(
            c,
            ' ' | '\t' | '\n' | '|' | '>' | '<' | ';' | '&' | '$' | '`' | '*' | '?' | '\'' | '"'
        )
    })
}

async fn pump_stdout<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    log: crate::log_buffer::AttemptLogHandle,
    markers: MarkerCollector,
    spawn_client: Option<crate::executors::SpawnSubtasksClient>,
) {
    let mut buf = [0u8; READ_BUF_BYTES];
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
}

async fn pump_stream<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    stream: v1::LogStream,
    log: crate::log_buffer::AttemptLogHandle,
) {
    let mut buf = [0u8; READ_BUF_BYTES];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => log.write(stream, &buf[..n]),
            Err(_) => break,
        }
    }
}

/// Sends `SIGTERM` to the entire process group, waits `grace`, then sends `SIGKILL` if still alive.
/// Returns `true` if `SIGKILL` was required.
async fn two_stage_terminate(child: &mut Child, pid: Option<u32>, grace: Duration) -> bool {
    #[cfg(unix)]
    {
        if let Some(pid) = pid {
            send_signal_pgid(pid, libc::SIGTERM);
        } else {
            let _ = child.start_kill();
        }

        match tokio::time::timeout(grace, child.wait()).await {
            Ok(_) => false,
            Err(_) => {
                if let Some(pid) = pid {
                    send_signal_pgid(pid, libc::SIGKILL);
                } else {
                    let _ = child.start_kill();
                }
                let _ = tokio::time::timeout(POST_KILL_DRAIN_TIMEOUT, child.wait()).await;
                true
            }
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (pid, grace);
        let _ = child.kill().await;
        true
    }
}

#[cfg(unix)]
fn send_signal_pgid(pid: u32, signal: libc::c_int) {
    if pid == 0 {
        return;
    }
    // SAFETY: `pid` is a child process spawned with `process_group(0)`, so `killpg(pid, sig)` targets its group.
    let rc = unsafe { libc::killpg(pid as libc::pid_t, signal) };
    if rc != 0 {
        // Fallback if process group was already torn down or not yet registered.
        unsafe {
            libc::kill(pid as libc::pid_t, signal);
        }
    }
}

fn describe_signal(status: &std::process::ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return format!("process terminated by signal {sig}");
        }
    }
    let _ = status;
    "process exited unsuccessfully".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_buffer::{AttemptLogHandle, LogBufferConfig, SecretRedactor};
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn make_ctx(
        config_json: serde_json::Value,
        timeout_ms: i64,
        grace_ms: u32,
        secrets: HashMap<String, String>,
    ) -> (ExecutorContext, mpsc::Receiver<v1::LogBatch>) {
        let (tx, rx) = mpsc::channel(128);
        let redactor = SecretRedactor::from_secrets(&secrets);
        let log_handle = AttemptLogHandle::new(
            "attempt-test".to_string(),
            redactor,
            LogBufferConfig::new(1024 * 1024),
            tx,
        );
        let ctx = ExecutorContext {
            task_instance_id: "ti-123".to_string(),
            execution_id: "ex-456".to_string(),
            attempt_id: "attempt-test".to_string(),
            attempt_no: 2,
            namespace: "default".to_string(),
            node_key: "main".to_string(),
            task_role: "normal".to_string(),
            shard_index: 1,
            shard_total: 4,
            idempotency_key: "ti-123:2".to_string(),
            params_json: r#"{"k":"v"}"#.to_string(),
            executor_config_json: config_json.to_string(),
            resolved_secrets: secrets,
            timeout_ms,
            traceparent: String::new(),
            cancel_token: CancellationToken::new(),
            cancel_grace_period_ms: Arc::new(AtomicU32::new(grace_ms)),
            spawn_client: None,
            progress_reporter: None,
            log_handle,
        };
        (ctx, rx)
    }

    fn collect_logs(rx: &mut mpsc::Receiver<v1::LogBatch>) -> (String, String, String) {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut system = Vec::new();
        while let Ok(batch) = rx.try_recv() {
            for chunk in batch.chunks {
                match v1::LogStream::try_from(chunk.stream).ok() {
                    Some(v1::LogStream::Stdout) => stdout.extend(chunk.data),
                    Some(v1::LogStream::Stderr) => stderr.extend(chunk.data),
                    Some(v1::LogStream::System) => system.extend(chunk.data),
                    _ => {}
                }
            }
        }
        (
            String::from_utf8_lossy(&stdout).into_owned(),
            String::from_utf8_lossy(&stderr).into_owned(),
            String::from_utf8_lossy(&system).into_owned(),
        )
    }

    #[tokio::test]
    async fn streams_stdout_stderr_env_vars_and_redacts_secrets() {
        let mut secrets = HashMap::new();
        secrets.insert("MY_SECRET".to_string(), "ultra-secret-pw".to_string());

        let (ctx, mut rx) = make_ctx(
            serde_json::json!({
                "script": "echo out:$SCHEDAR_TASK_INSTANCE_ID:$SCHEDAR_SHARD_INDEX/$SCHEDAR_SHARD_TOTAL:$MY_SECRET; echo err:boom >&2"
            }),
            5_000,
            500,
            secrets,
        );

        let result = crate::executors::execute_task(schedar_core::ExecutorType::Shell, ctx).await;
        assert_eq!(result.status, v1::TaskTerminalStatus::Succeeded);
        assert_eq!(result.exit_code, Some(0));

        let (stdout, stderr, _) = collect_logs(&mut rx);
        assert!(
            stdout.contains("out:ti-123:1/4:***REDACTED***"),
            "stdout was: {stdout}"
        );
        assert!(!stdout.contains("ultra-secret-pw"));
        assert!(stderr.contains("err:boom"), "stderr was: {stderr}");
    }

    #[tokio::test]
    async fn returns_non_zero_exit_code_on_failure() {
        let (ctx, _rx) = make_ctx(
            serde_json::json!({ "command": "exit 7" }),
            5_000,
            500,
            HashMap::new(),
        );
        let result = crate::executors::execute_task(schedar_core::ExecutorType::Shell, ctx).await;
        assert_eq!(result.status, v1::TaskTerminalStatus::Failed);
        assert_eq!(result.exit_code, Some(7));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn two_stage_cancel_kills_process_group_grandchildren() {
        let pid_file =
            std::env::temp_dir().join(format!("schedar-worker-pgid-{}.pid", uuid::Uuid::now_v7()));
        let pid_path = pid_file.to_string_lossy().to_string();

        // Spawn a grandchild that ignores SIGTERM so SIGKILL is required to kill it.
        let script = format!("trap '' TERM; (trap '' TERM; sleep 60) & echo $! > {pid_path}; wait");
        let (ctx, _rx) = make_ctx(
            serde_json::json!({ "script": script }),
            30_000,
            150,
            HashMap::new(),
        );
        let cancel = ctx.cancel_token.clone();

        let task = tokio::spawn(crate::executors::execute_task(
            schedar_core::ExecutorType::Shell,
            ctx,
        ));

        // Wait until grandchild PID file is populated.
        let grandchild_pid: i32 = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(text) = tokio::fs::read_to_string(&pid_file).await {
                    if let Ok(pid) = text.trim().parse::<i32>() {
                        return pid;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("grandchild pid should be written");

        cancel.cancel();
        let result = task.await.unwrap();
        assert_eq!(result.status, v1::TaskTerminalStatus::Canceled);
        assert!(
            result.error_message.contains("SIGKILL"),
            "msg: {}",
            result.error_message
        );

        // Confirm grandchild process no longer exists (kill(pid, 0) fails with ESRCH).
        tokio::time::sleep(Duration::from_millis(50)).await;
        let alive = unsafe { libc::kill(grandchild_pid, 0) };
        let _ = tokio::fs::remove_file(&pid_file).await;
        assert_eq!(
            alive, -1,
            "grandchild process {grandchild_pid} should be gone"
        );
    }

    #[tokio::test]
    async fn enforces_local_timeout() {
        let (ctx, _rx) = make_ctx(
            serde_json::json!({ "script": "sleep 10" }),
            150,
            150,
            HashMap::new(),
        );
        let result = crate::executors::execute_task(schedar_core::ExecutorType::Shell, ctx).await;
        assert_eq!(result.status, v1::TaskTerminalStatus::TimedOut);
        assert_eq!(result.error_code, "TIMED_OUT");
    }
}
