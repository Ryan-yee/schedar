# schedar-sdk (Rust)

Lightweight Rust worker SDK for executing Schedar `sdk` tasks over the persistent bidirectional gRPC stream.

## Quickstart

```rust
use schedar_sdk::{HandlerError, WorkerBuilder};
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker = WorkerBuilder::new("http://127.0.0.1:50051", "billing-worker-1")
        .group("default")
        .max_slots(8)
        .register_handler("billing.reconcile", |ctx| async move {
            let params = ctx.params_json()?;
            ctx.report_progress(50, "reconciling").await?;
            ctx.log_stdout("reconciliation completed");
            Ok(json!({ "ok": true, "input": params }))
        })
        .build()?;

    worker.run(CancellationToken::new()).await?;
    Ok(())
}
```
