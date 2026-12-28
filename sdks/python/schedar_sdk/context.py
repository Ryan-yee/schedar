"""Per-attempt execution context, errors, and subtask specification."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from .redactor import SecretRedactor

LOG_CHUNK_MAX_BYTES = 32 * 1024
LOG_BATCH_MAX_ITEMS = 16
LOG_STREAM_STDOUT = 1
LOG_STREAM_STDERR = 2
LOG_STREAM_SYSTEM = 3


class HandlerError(Exception):
    """Structured error returned from an SDK task handler."""

    def __init__(
        self,
        code: str,
        message: str,
        exit_code: Optional[int] = None,
    ) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.exit_code = exit_code


@dataclass
class SubtaskSpec:
    node_key: str
    params: Any = field(default_factory=dict)
    executor_config: Optional[Any] = None
    priority: int = 0


class LogBuffer:
    """Thread-safe secret-redacting log buffer with bounded per-attempt byte cap."""

    def __init__(
        self,
        attempt_id: str,
        redactor: SecretRedactor,
        max_bytes: int,
        send_batch: Callable[[str, int, List[Tuple[int, int, int, bytes]]], None],
    ) -> None:
        self._attempt_id = attempt_id
        self._redactor = redactor
        self._max_bytes = max_bytes
        self._send_batch = send_batch
        self._lock = threading.Lock()
        self._seq = 0
        self._total_bytes = 0
        self._truncated = False
        self._pending: List[Tuple[int, int, int, bytes]] = []
        self.stdout_bytes = 0
        self.stderr_bytes = 0
        self.dropped_chunks = 0

    def write(self, stream: int, line: str) -> None:
        if not line.endswith("\n"):
            line = f"{line}\n"
        redacted = self._redactor.redact(line)
        data = redacted.encode("utf-8", errors="replace")

        batch: Optional[List[Tuple[int, int, int, bytes]]] = None
        seq_start = 0
        with self._lock:
            if stream == LOG_STREAM_STDOUT:
                self.stdout_bytes += len(data)
            elif stream == LOG_STREAM_STDERR:
                self.stderr_bytes += len(data)

            if self._total_bytes + len(data) > self._max_bytes:
                if not self._truncated:
                    self._truncated = True
                    self._seq += 1
                    notice = b"[schedar] log truncated at per-attempt byte limit\n"
                    self._pending.append(
                        (self._seq, LOG_STREAM_SYSTEM, int(time.time() * 1000), notice)
                    )
                self.dropped_chunks += 1
                if len(self._pending) >= LOG_BATCH_MAX_ITEMS:
                    batch = self._pending
                    seq_start = batch[0][0]
                    self._pending = []
            else:
                self._total_bytes += len(data)
                offset = 0
                while offset < len(data):
                    chunk = data[offset : offset + LOG_CHUNK_MAX_BYTES]
                    self._seq += 1
                    self._pending.append(
                        (self._seq, stream, int(time.time() * 1000), chunk)
                    )
                    offset += len(chunk)
                if len(self._pending) >= LOG_BATCH_MAX_ITEMS:
                    batch = self._pending
                    seq_start = batch[0][0]
                    self._pending = []

        if batch:
            self._send_batch(self._attempt_id, seq_start, batch)

    def flush(self) -> None:
        with self._lock:
            if not self._pending:
                return
            batch = self._pending
            seq_start = batch[0][0]
            self._pending = []
        self._send_batch(self._attempt_id, seq_start, batch)


class TaskContext:
    """Execution context injected into every Python SDK handler."""

    def __init__(
        self,
        *,
        task_instance_id: str,
        execution_id: str,
        attempt_id: str,
        attempt_no: int,
        namespace: str,
        node_key: str,
        task_role: str,
        shard_index: int,
        shard_total: int,
        idempotency_key: str,
        params_json: str,
        executor_config_json: str,
        resolved_secrets: Dict[str, str],
        timeout_ms: int,
        traceparent: str,
        cancel_event: threading.Event,
        log_buffer: LogBuffer,
        report_fn: Optional[Callable[[int, str], None]] = None,
        spawn_fn: Optional[Callable[[str, List[SubtaskSpec]], List[str]]] = None,
    ) -> None:
        self.task_instance_id = task_instance_id
        self.execution_id = execution_id
        self.attempt_id = attempt_id
        self.attempt_no = attempt_no
        self.namespace = namespace
        self.node_key = node_key
        self.task_role = task_role
        self.shard_index = shard_index
        self.shard_total = shard_total
        self.idempotency_key = idempotency_key
        self.params_raw = params_json or "{}"
        self.executor_config_raw = executor_config_json or "{}"
        self._secrets = dict(resolved_secrets or {})
        self.timeout_ms = timeout_ms
        self.traceparent = traceparent or ""
        self._cancel_event = cancel_event
        self._logs = log_buffer
        self._report_fn = report_fn
        self._spawn_fn = spawn_fn

    @property
    def params(self) -> Any:
        raw = self.params_raw.strip()
        return json.loads(raw) if raw else {}

    @property
    def config(self) -> Any:
        raw = self.executor_config_raw.strip()
        if not raw:
            return {}
        full = json.loads(raw)
        if isinstance(full, dict):
            return full.get("config", {})
        return {}

    def secret(self, name: str) -> Optional[str]:
        return self._secrets.get(name)

    @property
    def secrets(self) -> Dict[str, str]:
        return dict(self._secrets)

    def log_stdout(self, line: str) -> None:
        self._logs.write(LOG_STREAM_STDOUT, line)

    def log_stderr(self, line: str) -> None:
        self._logs.write(LOG_STREAM_STDERR, line)

    def log_system(self, line: str) -> None:
        self._logs.write(LOG_STREAM_SYSTEM, line)

    def report_progress(self, percent: int, message: str = "") -> None:
        clamped = max(0, min(100, int(percent)))
        if self._report_fn is not None:
            self._report_fn(clamped, message)

    @property
    def is_cancelled(self) -> bool:
        return self._cancel_event.is_set()

    def wait_cancelled(self, timeout: Optional[float] = None) -> bool:
        return self._cancel_event.wait(timeout=timeout)

    async def wait_cancelled_async(self, poll_interval: float = 0.05) -> None:
        while not self._cancel_event.is_set():
            await asyncio.sleep(poll_interval)

    def spawn_subtasks(self, batch_id: str, subtasks: List[SubtaskSpec]) -> List[str]:
        if self._spawn_fn is None:
            raise HandlerError("SPAWN_UNAVAILABLE", "spawn_subtasks is not available")
        return self._spawn_fn(batch_id, subtasks)
