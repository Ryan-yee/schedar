# Schedar Python SDK

Lightweight Python worker SDK (`>= 3.9`) for registering synchronous or `asyncio` handlers and executing Schedar `sdk` tasks over the persistent bidirectional gRPC stream.

## Install

```bash
pip install ./sdks/python
```

## Quickstart

```python
from schedar_sdk import SchedarWorker, TaskContext, WorkerConfig

worker = SchedarWorker(WorkerConfig(
    server_addr="http://127.0.0.1:50051",
    worker_key="billing-worker-1",
))

@worker.handler("billing.reconcile")
def reconcile(ctx: TaskContext):
    ctx.report_progress(50, "reconciling")
    ctx.log_stdout("reconciliation completed")
    return {"ok": True, "input": ctx.params}

worker.run()
```
