"""Schedar Python SDK worker runtime over persistent bidirectional gRPC."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import queue
import random
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Tuple

from .config import PROTOCOL_VERSION, SDK_VERSION, WorkerConfig
from .context import HandlerError, LogBuffer, SubtaskSpec, TaskContext
from .redactor import SecretRedactor

HandlerCallable = Callable[[TaskContext], Any]

_BACKOFF_INITIAL_S = 0.2
_BACKOFF_MAX_S = 10.0


class _ActiveAttempt:
    def __init__(self) -> None:
        self.cancel_event = threading.Event()
        self.cancel_reason = ""


class _PendingSpawn:
    def __init__(self) -> None:
        self.event = threading.Event()
        self.accepted = False
        self.error_message = ""
        self.created_ids: List[str] = []


def invoke_handler_callable(handler: HandlerCallable, ctx: TaskContext) -> Any:
    """Runs either a synchronous or async handler callable."""
    result = handler(ctx)
    if inspect.iscoroutine(result):
        return asyncio.run(result)
    return result


class SchedarWorker:
    """Connects to a Schedar scheduler via gRPC and executes registered SDK handlers."""

    def __init__(self, config: WorkerConfig) -> None:
        config.validate()
        self._config = config
        self._hostname = socket.gethostname() or "localhost"
        self._handlers: Dict[str, HandlerCallable] = {}
        self._lock = threading.Lock()
        self._active: Dict[str, _ActiveAttempt] = {}
        self._pending_spawns: Dict[str, _PendingSpawn] = {}
        self._draining = threading.Event()
        self._stop_event = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=max(1, config.max_slots))

    def handler(self, name: str) -> Callable[[HandlerCallable], HandlerCallable]:
        """Decorator registering a sync or async handler under `name`."""

        def _decorator(fn: HandlerCallable) -> HandlerCallable:
            self.register_handler(name, fn)
            return fn

        return _decorator

    def register_handler(self, name: str, fn: HandlerCallable) -> None:
        trimmed = name.strip()
        if not trimmed:
            raise ValueError("handler name must not be empty")
        with self._lock:
            self._handlers[trimmed] = fn

    def drain(self) -> None:
        self._draining.set()

    def stop(self) -> None:
        self._draining.set()
        self._stop_event.set()

    def _capabilities(self) -> List[str]:
        with self._lock:
            names = sorted(self._handlers.keys())
        return ["exec:sdk"] + [f"handler:{n}" for n in names]

    def _active_snapshot(self) -> Tuple[int, List[str]]:
        with self._lock:
            ids = list(self._active.keys())
        return len(ids), ids

    def _active_count(self) -> int:
        with self._lock:
            return len(self._active)

    def _dial_target(self) -> Tuple[str, bool]:
        addr = self._config.server_addr.strip()
        use_tls = self._config.tls is not None
        if addr.startswith("https://"):
            use_tls = True
            addr = addr[len("https://") :]
        elif addr.startswith("http://"):
            addr = addr[len("http://") :]
        return addr.rstrip("/"), use_tls

    def _create_channel(self, grpc_mod):
        target, use_tls = self._dial_target()
        if not use_tls:
            return grpc_mod.insecure_channel(target)
        root_certs = None
        private_key = None
        cert_chain = None
        tls = self._config.tls
        if tls is not None:
            if tls.ca_cert_path:
                with open(tls.ca_cert_path, "rb") as fh:
                    root_certs = fh.read()
            if tls.client_cert_path and tls.client_key_path:
                with open(tls.client_cert_path, "rb") as fh:
                    cert_chain = fh.read()
                with open(tls.client_key_path, "rb") as fh:
                    private_key = fh.read()
        creds = grpc_mod.ssl_channel_credentials(
            root_certificates=root_certs,
            private_key=private_key,
            certificate_chain=cert_chain,
        )
        return grpc_mod.secure_channel(target, creds)

    def run(self) -> None:
        """Runs the worker loop until drained and stopped."""
        with self._lock:
            if not self._handlers:
                raise ValueError("at least one handler must be registered")

        import grpc  # type: ignore
        from .proto import worker_pb2, worker_pb2_grpc

        backoff_s = _BACKOFF_INITIAL_S
        try:
            while True:
                if self._draining.is_set() and self._active_count() == 0:
                    return
                registered, go_away_delay_s = self._run_session(grpc, worker_pb2, worker_pb2_grpc)
                if self._draining.is_set() and self._active_count() == 0:
                    return
                if go_away_delay_s is not None:
                    backoff_s = _BACKOFF_INITIAL_S
                    self._sleep_jittered(go_away_delay_s)
                    continue
                if registered:
                    backoff_s = _BACKOFF_INITIAL_S
                self._sleep_jittered(backoff_s)
                if not registered:
                    backoff_s = min(backoff_s * 2.0, _BACKOFF_MAX_S)
        finally:
            self._executor.shutdown(wait=True)

    def _sleep_jittered(self, base_s: float) -> None:
        delay = max(0.05, base_s * random.uniform(0.75, 1.25))
        deadline = time.monotonic() + delay
        while time.monotonic() < deadline:
            if self._draining.is_set() and self._active_count() == 0:
                return
            time.sleep(min(0.05, max(0.01, deadline - time.monotonic())))

    def _run_session(self, grpc_mod, pb, pb_grpc) -> Tuple[bool, Optional[float]]:
        channel = self._create_channel(grpc_mod)
        stub = pb_grpc.WorkerServiceStub(channel)
        out_queue: "queue.Queue[Optional[Any]]" = queue.Queue()

        def _wrap(field_name: str, payload: Any) -> Any:
            msg = pb.WorkerMessage(
                message_id=str(uuid.uuid4()),
                timestamp_ms=int(time.time() * 1000),
            )
            getattr(msg, field_name).CopyFrom(payload)
            return msg

        def _enqueue(field_name: str, payload: Any) -> None:
            out_queue.put(_wrap(field_name, payload))

        def _request_iter():
            while True:
                item = out_queue.get()
                if item is None:
                    return
                yield item

        metadata = ()
        if self._config.auth_token and self._config.auth_token.strip():
            metadata = (("authorization", f"Bearer {self._config.auth_token.strip()}"),)

        used_slots, active_ids = self._active_snapshot()
        _enqueue(
            "register",
            pb.RegisterRequest(
                protocol_version=PROTOCOL_VERSION,
                worker_key=self._config.worker_key,
                worker_group=self._config.worker_group,
                hostname=self._hostname,
                version=SDK_VERSION,
                tags=list(self._config.tags),
                executors=[pb.EXECUTOR_TYPE_SDK],
                capabilities=self._capabilities(),
                max_slots=self._config.max_slots,
                used_slots=used_slots,
                active_attempt_ids=active_ids,
            ),
        )

        hb_stop = threading.Event()
        hb_thread: Optional[threading.Thread] = None
        registered = False
        go_away_delay_s: Optional[float] = None
        drain_sent = False

        try:
            call = stub.Connect(_request_iter(), metadata=metadata)
            ack_msg = next(call)
            if ack_msg.WhichOneof("payload") != "register_ack":
                return False, None
            reg_ack = ack_msg.register_ack
            if not reg_ack.accepted:
                raise RuntimeError(f"registration rejected: {reg_ack.reject_reason}")
            registered = True
            self._revoke_attempts(list(reg_ack.revoke_attempt_ids))

            hb_interval_s = max(0.2, (reg_ack.heartbeat_interval_ms or 10000) / 1000.0)

            def _hb_loop() -> None:
                nonlocal drain_sent
                drain_deadline: Optional[float] = None
                while not hb_stop.is_set():
                    if self._draining.is_set():
                        if not drain_sent:
                            drain_sent = True
                            _enqueue("drain", pb.DrainRequest(reason="worker shutting down"))
                            drain_deadline = time.monotonic() + self._config.shutdown_grace_period_s
                        if self._active_count() == 0:
                            out_queue.put(None)
                            return
                        if drain_deadline is not None and time.monotonic() >= drain_deadline:
                            self._cancel_all("canceled")
                            out_queue.put(None)
                            return
                    if hb_stop.wait(timeout=min(0.1, hb_interval_s)):
                        return
                    if int(time.monotonic() * 10) % max(1, int(hb_interval_s * 10)) == 0:
                        u, ids = self._active_snapshot()
                        _enqueue(
                            "heartbeat",
                            pb.Heartbeat(
                                used_slots=u,
                                max_slots=self._config.max_slots,
                                active_attempt_ids=ids,
                            ),
                        )

            hb_thread = threading.Thread(target=_hb_loop, daemon=True)
            hb_thread.start()

            for msg in call:
                which = msg.WhichOneof("payload")
                if which == "heartbeat_ack":
                    self._revoke_attempts(list(msg.heartbeat_ack.revoke_attempt_ids))
                elif which == "dispatch_task":
                    self._handle_dispatch(msg.dispatch_task, pb, _enqueue)
                elif which == "cancel_task":
                    self._cancel_attempt(msg.cancel_task.attempt_id, "canceled")
                elif which == "spawn_subtasks_ack":
                    self._deliver_spawn_ack(msg.spawn_subtasks_ack)
                elif which == "go_away":
                    delay_ms = msg.go_away.reconnect_delay_ms or 250
                    go_away_delay_s = max(0.1, delay_ms / 1000.0)
                    break
                if self._draining.is_set() and self._active_count() == 0:
                    break
        except Exception as exc:
            if "registration rejected:" in str(exc):
                raise
        finally:
            hb_stop.set()
            out_queue.put(None)
            if hb_thread is not None:
                hb_thread.join(timeout=1.0)
            channel.close()

        return registered, go_away_delay_s

    def _handle_dispatch(self, task, pb, enqueue) -> None:
        if self._draining.is_set():
            enqueue(
                "dispatch_ack",
                pb.DispatchAck(
                    attempt_id=task.attempt_id,
                    task_instance_id=task.task_instance_id,
                    accepted=False,
                    reason=pb.DISPATCH_REJECT_REASON_DRAINING,
                    detail="worker is draining",
                ),
            )
            return

        if task.executor_type != pb.EXECUTOR_TYPE_SDK:
            enqueue(
                "dispatch_ack",
                pb.DispatchAck(
                    attempt_id=task.attempt_id,
                    task_instance_id=task.task_instance_id,
                    accepted=False,
                    reason=pb.DISPATCH_REJECT_REASON_UNSUPPORTED_EXECUTOR,
                    detail="only sdk executor is supported",
                ),
            )
            return

        active = _ActiveAttempt()
        with self._lock:
            if task.attempt_id in self._active:
                enqueue(
                    "dispatch_ack",
                    pb.DispatchAck(
                        attempt_id=task.attempt_id,
                        task_instance_id=task.task_instance_id,
                        accepted=False,
                        reason=pb.DISPATCH_REJECT_REASON_DUPLICATE_ATTEMPT,
                        detail="duplicate attempt",
                    ),
                )
                return
            if len(self._active) >= self._config.max_slots:
                enqueue(
                    "dispatch_ack",
                    pb.DispatchAck(
                        attempt_id=task.attempt_id,
                        task_instance_id=task.task_instance_id,
                        accepted=False,
                        reason=pb.DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS,
                        detail="no available slots",
                    ),
                )
                return
            self._active[task.attempt_id] = active

        enqueue(
            "dispatch_ack",
            pb.DispatchAck(
                attempt_id=task.attempt_id,
                task_instance_id=task.task_instance_id,
                accepted=True,
            ),
        )
        self._executor.submit(self._execute_attempt, task, active, pb, enqueue)

    def _execute_attempt(self, task, active: _ActiveAttempt, pb, enqueue) -> None:
        start = time.monotonic()
        enqueue(
            "task_started",
            pb.TaskStarted(
                attempt_id=task.attempt_id,
                task_instance_id=task.task_instance_id,
                started_at_ms=int(time.time() * 1000),
            ),
        )

        secrets = dict(task.resolved_secrets)
        redactor = SecretRedactor(secrets)

        def _send_batch(attempt_id: str, seq_start: int, chunks) -> None:
            pb_chunks = [
                pb.LogChunk(seq=seq, stream=stream, timestamp_ms=ts, data=data)
                for seq, stream, ts, data in chunks
            ]
            enqueue(
                "log_batch",
                pb.LogBatch(attempt_id=attempt_id, seq_start=seq_start, chunks=pb_chunks),
            )

        log_buffer = LogBuffer(
            task.attempt_id,
            redactor,
            self._config.max_log_bytes_per_attempt,
            _send_batch,
        )

        def _report(percent: int, message: str) -> None:
            enqueue(
                "task_progress",
                pb.TaskProgress(
                    attempt_id=task.attempt_id,
                    task_instance_id=task.task_instance_id,
                    percent=percent,
                    message=redactor.redact(message),
                ),
            )

        def _spawn(batch_id: str, specs: List[SubtaskSpec]) -> List[str]:
            pending = _PendingSpawn()
            with self._lock:
                self._pending_spawns[batch_id] = pending
            try:
                pb_specs = [
                    pb.SubtaskSpec(
                        node_key=s.node_key,
                        params_json=json.dumps(s.params),
                        executor_config_json=(
                            json.dumps(s.executor_config) if s.executor_config is not None else ""
                        ),
                        priority=s.priority,
                    )
                    for s in specs
                ]
                enqueue(
                    "spawn_subtasks",
                    pb.SpawnSubtasks(
                        parent_task_instance_id=task.task_instance_id,
                        parent_attempt_id=task.attempt_id,
                        batch_id=batch_id,
                        subtasks=pb_specs,
                    ),
                )
                if not pending.event.wait(timeout=15.0):
                    raise HandlerError("SPAWN_TIMEOUT", "timed out waiting for SpawnSubtasksAck")
                if not pending.accepted:
                    raise HandlerError("SPAWN_REJECTED", pending.error_message)
                return pending.created_ids
            finally:
                with self._lock:
                    self._pending_spawns.pop(batch_id, None)

        ctx = TaskContext(
            task_instance_id=task.task_instance_id,
            execution_id=task.execution_id,
            attempt_id=task.attempt_id,
            attempt_no=task.attempt_no,
            namespace=task.namespace,
            node_key=task.node_key,
            task_role=str(task.task_role),
            shard_index=task.shard_index,
            shard_total=task.shard_total,
            idempotency_key=task.idempotency_key,
            params_json=task.params_json,
            executor_config_json=task.executor_config_json,
            resolved_secrets=secrets,
            timeout_ms=task.timeout_ms,
            traceparent=task.traceparent,
            cancel_event=active.cancel_event,
            log_buffer=log_buffer,
            report_fn=_report,
            spawn_fn=_spawn,
        )

        status = pb.TASK_TERMINAL_STATUS_FAILED
        exit_code: Optional[int] = None
        err_code = ""
        err_msg = ""
        output_json = ""

        try:
            cfg = json.loads(task.executor_config_json or "{}")
            handler_name = str(cfg.get("handler") or "").strip() if isinstance(cfg, dict) else ""
            if not handler_name:
                err_code = "INVALID_CONFIG"
                err_msg = "sdk executor_config requires non-empty 'handler'"
            else:
                with self._lock:
                    fn = self._handlers.get(handler_name)
                if fn is None:
                    err_code = "UNKNOWN_HANDLER"
                    err_msg = f"handler '{handler_name}' is not registered"
                else:
                    raw_out = invoke_handler_callable(fn, ctx)
                    output_json = json.dumps({} if raw_out is None else raw_out)
                    status = pb.TASK_TERMINAL_STATUS_SUCCEEDED
                    exit_code = 0
        except HandlerError as exc:
            err_code = exc.code
            err_msg = exc.message
            exit_code = exc.exit_code
            if exc.code == "CANCELED" and active.cancel_event.is_set():
                status = pb.TASK_TERMINAL_STATUS_CANCELED
            else:
                status = pb.TASK_TERMINAL_STATUS_FAILED
        except Exception as exc:
            if active.cancel_event.is_set():
                status = pb.TASK_TERMINAL_STATUS_CANCELED
                err_code = "CANCELED"
                err_msg = str(exc) or "handler canceled"
            else:
                status = pb.TASK_TERMINAL_STATUS_FAILED
                err_code = "HANDLER_ERROR"
                err_msg = str(exc)
        finally:
            log_buffer.flush()
            metrics = pb.TaskExecutionMetrics(
                duration_ms=int((time.monotonic() - start) * 1000),
                stdout_bytes=log_buffer.stdout_bytes,
                stderr_bytes=log_buffer.stderr_bytes,
                dropped_log_chunks=log_buffer.dropped_chunks,
            )
            completed_kwargs: Dict[str, Any] = {
                "attempt_id": task.attempt_id,
                "task_instance_id": task.task_instance_id,
                "status": status,
                "error_code": err_code,
                "error_message": redactor.redact(err_msg),
                "output_json": output_json,
                "finished_at_ms": int(time.time() * 1000),
                "metrics": metrics,
            }
            if exit_code is not None:
                completed_kwargs["exit_code"] = exit_code
            enqueue("task_completed", pb.TaskCompleted(**completed_kwargs))
            with self._lock:
                self._active.pop(task.attempt_id, None)

    def _deliver_spawn_ack(self, ack) -> None:
        with self._lock:
            pending = self._pending_spawns.get(ack.batch_id)
        if pending is None:
            return
        pending.accepted = bool(ack.accepted)
        pending.error_message = str(ack.error_message)
        pending.created_ids = list(ack.created_task_instance_ids)
        pending.event.set()

    def _revoke_attempts(self, ids: List[str]) -> None:
        for attempt_id in ids:
            self._cancel_attempt(attempt_id, "canceled")

    def _cancel_attempt(self, attempt_id: str, reason: str) -> None:
        with self._lock:
            active = self._active.get(attempt_id)
        if active is not None:
            active.cancel_reason = reason
            active.cancel_event.set()

    def _cancel_all(self, reason: str) -> None:
        with self._lock:
            items = list(self._active.values())
        for active in items:
            active.cancel_reason = reason
            active.cancel_event.set()
