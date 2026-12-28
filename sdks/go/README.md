# Schedar Go SDK

Official Go worker SDK (`go 1.24+`) for registering and executing Schedar `sdk` handlers over the persistent bidirectional gRPC stream.

## Quickstart

```go
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	schedar "github.com/schedar-io/schedar/sdks/go"
)

func main() {
	cfg := schedar.DefaultConfig("http://127.0.0.1:50051", "billing-worker-1")
	w, err := schedar.NewWorker(cfg)
	if err != nil {
		log.Fatal(err)
	}

	w.RegisterHandler("billing.reconcile", func(ctx *schedar.TaskContext) (any, error) {
		var params map[string]any
		if err := ctx.DecodeParams(&params); err != nil {
			return nil, schedar.NewHandlerError("INVALID_INPUT", err.Error())
		}
		_ = ctx.ReportProgress(50, "reconciling")
		ctx.LogStdout("reconciliation completed")
		return map[string]any{"ok": true, "input": params}, nil
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
```
