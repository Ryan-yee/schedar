"""Unit tests for the Schedar Python SDK (pure stdlib; no grpcio required)."""

from __future__ import annotations

import base64
import threading
import unittest

from schedar_sdk.config import TLSConfig, WorkerConfig
from schedar_sdk.context import HandlerError, LogBuffer, TaskContext
from schedar_sdk.redactor import REDACTED_PLACEHOLDER, SecretRedactor
from schedar_sdk.worker import invoke_handler_callable


class PythonSdkUnitTests(unittest.TestCase):
    def test_secret_redactor_plain_and_base64(self) -> None:
        secret = "super-secret-value-42"
        b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
        redactor = SecretRedactor({"API_SECRET": secret})
        out = redactor.redact(f"raw={secret} b64={b64}")
        self.assertNotIn(secret, out)
        self.assertNotIn(b64, out)
        self.assertEqual(out.count(REDACTED_PLACEHOLDER), 2)

    def test_config_validation_mtls(self) -> None:
        cfg = WorkerConfig(server_addr="http://127.0.0.1:50051", worker_key="py-w1")
        cfg.validate()
        cfg.tls = TLSConfig(client_cert_path="/tmp/cert.pem")
        with self.assertRaises(ValueError):
            cfg.validate()

    def test_log_buffer_redacts_and_flushes(self) -> None:
        batches = []
        redactor = SecretRedactor({"TOKEN": "tok-123"})
        buf = LogBuffer("att-1", redactor, 4096, lambda aid, start, ch: batches.append((aid, start, ch)))
        buf.write(1, "hello tok-123")
        buf.flush()
        self.assertEqual(len(batches), 1)
        data = batches[0][2][0][3].decode("utf-8")
        self.assertNotIn("tok-123", data)
        self.assertIn(REDACTED_PLACEHOLDER, data)

    def test_sync_and_async_handlers(self) -> None:
        redactor = SecretRedactor({})
        buf = LogBuffer("att-2", redactor, 4096, lambda *_: None)
        ctx = TaskContext(
            task_instance_id="ti-1",
            execution_id="ex-1",
            attempt_id="att-2",
            attempt_no=1,
            namespace="default",
            node_key="n",
            task_role="normal",
            shard_index=0,
            shard_total=1,
            idempotency_key="ti-1:1",
            params_json='{"a": 20, "b": 22}',
            executor_config_json='{"handler": "add", "config": {"mode": "fast"}}',
            resolved_secrets={"K": "V"},
            timeout_ms=5000,
            traceparent="00-abc",
            cancel_event=threading.Event(),
            log_buffer=buf,
        )

        self.assertEqual(ctx.config, {"mode": "fast"})
        self.assertEqual(ctx.secret("K"), "V")

        self.assertEqual(invoke_handler_callable(lambda c: c.params["a"] + c.params["b"], ctx), 42)

        async def _async_handler(c: TaskContext):
            return c.params["a"] * 2

        self.assertEqual(invoke_handler_callable(_async_handler, ctx), 40)

        err = HandlerError("BOOM", "failed", exit_code=9)
        self.assertEqual(err.code, "BOOM")
        self.assertEqual(err.exit_code, 9)


if __name__ == "__main__":
    unittest.main()
