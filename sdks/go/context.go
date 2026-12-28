package schedar

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	workerv1 "github.com/schedar-io/schedar/sdks/go/proto/workerv1"
)

const (
	logChunkMaxBytes = 32 * 1024
	logBatchMaxItems = 16
	logFlushInterval = 200 * time.Millisecond
)

type logBuffer struct {
	attemptID string
	redactor  *SecretRedactor
	maxBytes  int
	sendFn    func(*workerv1.LogBatch) error

	mu          sync.Mutex
	seq         int64
	totalBytes  int
	truncated   bool
	pending     []*workerv1.LogChunk
	stdoutBytes uint64
	stderrBytes uint64
	dropped     uint64
}

func newLogBuffer(attemptID string, redactor *SecretRedactor, maxBytes int, sendFn func(*workerv1.LogBatch) error) *logBuffer {
	return &logBuffer{
		attemptID: attemptID,
		redactor:  redactor,
		maxBytes:  maxBytes,
		sendFn:    sendFn,
	}
}

func (b *logBuffer) write(stream workerv1.LogStream, line string) {
	if !strings.HasSuffix(line, "\n") {
		line += "\n"
	}
	redacted := b.redactor.Redact(line)
	data := []byte(redacted)

	var batchToFlush *workerv1.LogBatch
	b.mu.Lock()
	switch stream {
	case workerv1.LogStream_LOG_STREAM_STDOUT:
		b.stdoutBytes += uint64(len(data))
	case workerv1.LogStream_LOG_STREAM_STDERR:
		b.stderrBytes += uint64(len(data))
	}

	if b.totalBytes+len(data) > b.maxBytes {
		if !b.truncated {
			b.truncated = true
			b.seq++
			notice := []byte("[schedar] log truncated at per-attempt byte limit\n")
			b.pending = append(b.pending, &workerv1.LogChunk{
				Seq:         b.seq,
				Stream:      workerv1.LogStream_LOG_STREAM_SYSTEM,
				TimestampMs: time.Now().UnixMilli(),
				Data:        notice,
			})
		}
		b.dropped++
		batchToFlush = b.drainLocked(false)
		b.mu.Unlock()
		if batchToFlush != nil {
			_ = b.sendFn(batchToFlush)
		}
		return
	}

	b.totalBytes += len(data)
	for len(data) > 0 {
		n := min(len(data), logChunkMaxBytes)
		b.seq++
		chunk := make([]byte, n)
		copy(chunk, data[:n])
		b.pending = append(b.pending, &workerv1.LogChunk{
			Seq:         b.seq,
			Stream:      stream,
			TimestampMs: time.Now().UnixMilli(),
			Data:        chunk,
		})
		data = data[n:]
	}
	if len(b.pending) >= logBatchMaxItems {
		batchToFlush = b.drainLocked(true)
	}
	b.mu.Unlock()

	if batchToFlush != nil {
		if err := b.sendFn(batchToFlush); err != nil {
			b.mu.Lock()
			b.dropped += uint64(len(batchToFlush.Chunks))
			b.mu.Unlock()
		}
	}
}

func (b *logBuffer) drainLocked(force bool) *workerv1.LogBatch {
	if len(b.pending) == 0 {
		return nil
	}
	if !force && len(b.pending) < logBatchMaxItems {
		return nil
	}
	chunks := b.pending
	b.pending = nil
	return &workerv1.LogBatch{
		AttemptId: b.attemptID,
		SeqStart:  chunks[0].Seq,
		Chunks:    chunks,
	}
}

func (b *logBuffer) flush() {
	b.mu.Lock()
	batch := b.drainLocked(true)
	b.mu.Unlock()
	if batch != nil {
		if err := b.sendFn(batch); err != nil {
			b.mu.Lock()
			b.dropped += uint64(len(batch.Chunks))
			b.mu.Unlock()
		}
	}
}

func (b *logBuffer) metrics() (stdoutBytes, stderrBytes, dropped uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stdoutBytes, b.stderrBytes, b.dropped
}

// TaskContext provides metadata, inputs, secrets, logging, progress reporting, and subtask spawning to a handler.
type TaskContext struct {
	task        *workerv1.DispatchTask
	ctx         context.Context
	redactor    *SecretRedactor
	logs        *logBuffer
	reportFn    func(percent uint32, message string) error
	spawnFn     func(ctx context.Context, batchID string, specs []*workerv1.SubtaskSpec) ([]string, error)
	cancelCause atomic.Value
}

func (c *TaskContext) Context() context.Context { return c.ctx }
func (c *TaskContext) TaskInstanceID() string   { return c.task.TaskInstanceId }
func (c *TaskContext) ExecutionID() string      { return c.task.ExecutionId }
func (c *TaskContext) AttemptID() string        { return c.task.AttemptId }
func (c *TaskContext) AttemptNo() uint32        { return c.task.AttemptNo }
func (c *TaskContext) Namespace() string        { return c.task.Namespace }
func (c *TaskContext) NodeKey() string          { return c.task.NodeKey }
func (c *TaskContext) TaskRole() string         { return c.task.TaskRole.String() }
func (c *TaskContext) ShardIndex() uint32       { return c.task.ShardIndex }
func (c *TaskContext) ShardTotal() uint32       { return c.task.ShardTotal }
func (c *TaskContext) IdempotencyKey() string   { return c.task.IdempotencyKey }
func (c *TaskContext) Traceparent() string      { return c.task.Traceparent }
func (c *TaskContext) ParamsRaw() string        { return c.task.ParamsJson }
func (c *TaskContext) Timeout() time.Duration {
	return time.Duration(c.task.TimeoutMs) * time.Millisecond
}

// DecodeParams decodes params_json into dst (treating empty string as {}).
func (c *TaskContext) DecodeParams(dst any) error {
	raw := strings.TrimSpace(c.task.ParamsJson)
	if raw == "" {
		raw = "{}"
	}
	return json.Unmarshal([]byte(raw), dst)
}

// ConfigRaw returns the JSON string under executor_config.config (or "{}" when absent).
func (c *TaskContext) ConfigRaw() string {
	raw := strings.TrimSpace(c.task.ExecutorConfigJson)
	if raw == "" {
		return "{}"
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return "{}"
	}
	if sub, ok := obj["config"]; ok && len(sub) > 0 {
		return string(sub)
	}
	return "{}"
}

// DecodeConfig decodes executor_config.config into dst.
func (c *TaskContext) DecodeConfig(dst any) error {
	return json.Unmarshal([]byte(c.ConfigRaw()), dst)
}

// Secret returns a resolved secret value from memory (never log raw secrets).
func (c *TaskContext) Secret(name string) (string, bool) {
	if c.task.ResolvedSecrets == nil {
		return "", false
	}
	v, ok := c.task.ResolvedSecrets[name]
	return v, ok
}

// Secrets returns a shallow copy of all resolved secrets for this attempt.
func (c *TaskContext) Secrets() map[string]string {
	out := make(map[string]string, len(c.task.ResolvedSecrets))
	for k, v := range c.task.ResolvedSecrets {
		out[k] = v
	}
	return out
}

// LogStdout writes a stdout log line (secrets are automatically redacted).
func (c *TaskContext) LogStdout(line string) {
	c.logs.write(workerv1.LogStream_LOG_STREAM_STDOUT, line)
}

// LogStderr writes a stderr log line (secrets are automatically redacted).
func (c *TaskContext) LogStderr(line string) {
	c.logs.write(workerv1.LogStream_LOG_STREAM_STDERR, line)
}

// LogSystem writes a system log line (secrets are automatically redacted).
func (c *TaskContext) LogSystem(line string) {
	c.logs.write(workerv1.LogStream_LOG_STREAM_SYSTEM, line)
}

// ReportProgress emits a TaskProgress update clamped to 0..100.
func (c *TaskContext) ReportProgress(percent uint32, message string) error {
	if percent > 100 {
		percent = 100
	}
	if c.reportFn == nil {
		return nil
	}
	return c.reportFn(percent, message)
}

// SpawnSubtasks dynamically creates idempotent child subtasks under batchID.
func (c *TaskContext) SpawnSubtasks(ctx context.Context, batchID string, specs []SubtaskSpec) ([]string, error) {
	if c.spawnFn == nil {
		return nil, errors.New("spawn_subtasks is not available in this context")
	}
	protoSpecs := make([]*workerv1.SubtaskSpec, 0, len(specs))
	for _, s := range specs {
		paramsBytes, err := json.Marshal(s.Params)
		if err != nil {
			return nil, err
		}
		execCfg := ""
		if s.ExecutorConfig != nil {
			cfgBytes, err := json.Marshal(s.ExecutorConfig)
			if err != nil {
				return nil, err
			}
			execCfg = string(cfgBytes)
		}
		protoSpecs = append(protoSpecs, &workerv1.SubtaskSpec{
			NodeKey:            s.NodeKey,
			ParamsJson:         string(paramsBytes),
			ExecutorConfigJson: execCfg,
			Priority:           s.Priority,
		})
	}
	return c.spawnFn(ctx, batchID, protoSpecs)
}
