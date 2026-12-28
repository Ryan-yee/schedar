package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	schedar "github.com/schedar-io/schedar/sdks/go"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	server := flag.String("server", envOr("SCHEDAR_SERVER", "http://127.0.0.1:50051"), "scheduler gRPC address")
	workerKey := flag.String("worker-key", envOr("SCHEDAR_WORKER_KEY", "conformance-go"), "worker key")
	group := flag.String("group", envOr("SCHEDAR_GROUP", "default"), "worker group")
	token := flag.String("token", envOr("SCHEDAR_TOKEN", ""), "optional auth token")
	flag.Parse()

	cfg := schedar.DefaultConfig(*server, *workerKey)
	cfg.WorkerGroup = *group
	cfg.MaxSlots = 4
	cfg.AuthToken = *token

	w, err := schedar.NewWorker(cfg)
	if err != nil {
		log.Fatalf("new worker: %v", err)
	}

	w.RegisterHandler("echo", func(ctx *schedar.TaskContext) (any, error) {
		var params any
		if err := ctx.DecodeParams(&params); err != nil {
			return nil, schedar.NewHandlerError("INVALID_INPUT", err.Error())
		}
		secret, _ := ctx.Secret("API_SECRET")
		ctx.LogStdout(fmt.Sprintf("params=%v trace=%s", params, ctx.Traceparent()))
		if secret != "" {
			b64 := base64.StdEncoding.EncodeToString([]byte(secret))
			ctx.LogStdout(fmt.Sprintf("raw_secret=%s b64_secret=%s", secret, b64))
		}
		ctx.LogStdout("echo_trailing_line")
		return map[string]any{
			"echo":        params,
			"traceparent": ctx.Traceparent(),
			"secret_len":  len(secret),
			"handler":     "echo",
		}, nil
	})

	w.RegisterHandler("progress_cancel", func(ctx *schedar.TaskContext) (any, error) {
		if err := ctx.ReportProgress(42, "halfway"); err != nil {
			return nil, err
		}
		ctx.LogStdout("waiting for cancel")
		<-ctx.Context().Done()
		return nil, schedar.NewHandlerError("CANCELED", "canceled by test")
	})

	w.RegisterHandler("mr_split", func(ctx *schedar.TaskContext) (any, error) {
		specs := []schedar.SubtaskSpec{
			{NodeKey: "map_0", Params: map[string]any{"v": 1}, ExecutorConfig: map[string]any{"handler": "mr_map"}},
			{NodeKey: "map_1", Params: map[string]any{"v": 2}, ExecutorConfig: map[string]any{"handler": "mr_map"}},
			{NodeKey: "map_2", Params: map[string]any{"v": 3}, ExecutorConfig: map[string]any{"handler": "mr_map"}},
		}
		if _, err := ctx.SpawnSubtasks(ctx.Context(), "batch-idempotent", specs); err != nil {
			return nil, schedar.NewHandlerError("SPAWN_FAILED", err.Error())
		}
		// Duplicate batch_id call verifies idempotency.
		if _, err := ctx.SpawnSubtasks(ctx.Context(), "batch-idempotent", specs); err != nil {
			return nil, schedar.NewHandlerError("SPAWN_FAILED", err.Error())
		}
		return map[string]any{"spawned": 3}, nil
	})

	w.RegisterHandler("mr_map", func(ctx *schedar.TaskContext) (any, error) {
		var p struct {
			V int64 `json:"v"`
		}
		if err := ctx.DecodeParams(&p); err != nil {
			return nil, schedar.NewHandlerError("INVALID_INPUT", err.Error())
		}
		return map[string]any{"doubled": p.V * 2}, nil
	})

	w.RegisterHandler("mr_reduce", func(ctx *schedar.TaskContext) (any, error) {
		var p struct {
			SubtaskResults []struct {
				Output struct {
					Doubled int64 `json:"doubled"`
				} `json:"output"`
				OutputJSON struct {
					Doubled int64 `json:"doubled"`
				} `json:"output_json"`
				Doubled int64 `json:"doubled"`
			} `json:"subtask_results"`
		}
		if err := ctx.DecodeParams(&p); err != nil {
			return nil, schedar.NewHandlerError("INVALID_INPUT", err.Error())
		}
		var total int64
		for _, item := range p.SubtaskResults {
			if item.Output.Doubled != 0 {
				total += item.Output.Doubled
			} else if item.OutputJSON.Doubled != 0 {
				total += item.OutputJSON.Doubled
			} else {
				total += item.Doubled
			}
		}
		return map[string]any{"total": total, "count": len(p.SubtaskResults)}, nil
	})

	w.RegisterHandler("slow_drain", func(ctx *schedar.TaskContext) (any, error) {
		ctx.LogStdout("slow_drain_started")
		_ = ctx.ReportProgress(10, "working")
		time.Sleep(1200 * time.Millisecond)
		ctx.LogStdout("slow_drain_finished")
		return map[string]any{"drained_ok": true}, nil
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := w.Run(ctx); err != nil {
		log.Fatalf("worker exited with error: %v", err)
	}
}
