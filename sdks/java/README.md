# Schedar Java SDK

Lightweight Java 17+ worker SDK for registering and executing Schedar `sdk` handlers over the persistent bidirectional gRPC stream.

## Quickstart

```java
import dev.schedar.sdk.SchedarWorker;
import java.util.Map;

SchedarWorker worker = SchedarWorker.builder("http://127.0.0.1:50051", "billing-worker-1")
    .group("default")
    .maxSlots(8)
    .registerHandler("billing.reconcile", ctx -> {
        ctx.reportProgress(50, "reconciling");
        ctx.logStdout("reconciliation completed");
        return Map.of("ok", true, "input", ctx.paramsAsMap());
    })
    .build();

Runtime.getRuntime().addShutdownHook(new Thread(worker::drain));
worker.run();
```

## Build & Test

```bash
gradle -p sdks/java check installDist
```
