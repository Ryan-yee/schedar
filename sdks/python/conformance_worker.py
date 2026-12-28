#!/usr/bin/env python3
"""Python SDK conformance worker for tests/sdk-conformance/."""

from __future__ import annotations

import argparse
import base64
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from schedar_sdk import HandlerError, SchedarWorker, SubtaskSpec, TaskContext, WorkerConfig


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", default=os.environ.get("SCHEDAR_SERVER", "http://127.0.0.1:50051"))
    parser.add_argument("--worker-key", default=os.environ.get("SCHEDAR_WORKER_KEY", "conformance-python"))
    parser.add_argument("--group", default=os.environ.get("SCHEDAR_GROUP", "default"))
    parser.add_argument("--token", default=os.environ.get("SCHEDAR_TOKEN", ""))
    args = parser.parse_args()

    cfg = WorkerConfig(
        server_addr=args.server,
        worker_key=args.worker_key,
        worker_group=args.group,
        max_slots=4,
        auth_token=args.token or None,
    )
    worker = SchedarWorker(cfg)

    @worker.handler("echo")
    def echo(ctx: TaskContext):
        params = ctx.params
        secret = ctx.secret("API_SECRET") or ""
        ctx.log_stdout(f"params={params} trace={ctx.traceparent}")
        if secret:
            b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
            ctx.log_stdout(f"raw_secret={secret} b64_secret={b64}")
        ctx.log_stdout("echo_trailing_line")
        return {
            "echo": params,
            "traceparent": ctx.traceparent,
            "secret_len": len(secret),
            "handler": "echo",
        }

    @worker.handler("progress_cancel")
    def progress_cancel(ctx: TaskContext):
        ctx.report_progress(42, "halfway")
        ctx.log_stdout("waiting for cancel")
        ctx.wait_cancelled()
        raise HandlerError("CANCELED", "canceled by test")

    @worker.handler("mr_split")
    def mr_split(ctx: TaskContext):
        specs = [
            SubtaskSpec(node_key=f"map_{i}", params={"v": v}, executor_config={"handler": "mr_map"})
            for i, v in enumerate([1, 2, 3])
        ]
        # Duplicate batch_id verifies idempotency.
        ctx.spawn_subtasks("batch-idempotent", specs)
        ctx.spawn_subtasks("batch-idempotent", specs)
        return {"spawned": 3}

    @worker.handler("mr_map")
    def mr_map(ctx: TaskContext):
        return {"doubled": int(ctx.params.get("v", 0)) * 2}

    @worker.handler("mr_reduce")
    def mr_reduce(ctx: TaskContext):
        results = ctx.params.get("subtask_results") or []
        total = 0
        for item in results:
            if isinstance(item, dict):
                out = item.get("output") or item.get("output_json")
                if isinstance(out, dict) and "doubled" in out:
                    total += int(out["doubled"])
                elif "doubled" in item:
                    total += int(item["doubled"])
        return {"total": total, "count": len(results)}

    @worker.handler("slow_drain")
    def slow_drain(ctx: TaskContext):
        ctx.log_stdout("slow_drain_started")
        ctx.report_progress(10, "working")
        time.sleep(1.2)
        ctx.log_stdout("slow_drain_finished")
        return {"drained_ok": True}

    def _handle_sig(_signum, _frame):
        worker.drain()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)
    worker.run()


if __name__ == "__main__":
    main()
