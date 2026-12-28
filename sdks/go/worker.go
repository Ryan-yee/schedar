package schedar

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	workerv1 "github.com/schedar-io/schedar/sdks/go/proto/workerv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	backoffInitial = 200 * time.Millisecond
	backoffMax     = 10 * time.Second
)

type activeTask struct {
	cancel context.CancelFunc
	cause  *atomic.Value // stores string: "canceled" or "timed_out"
}

// Worker connects to a Schedar scheduler over bidirectional gRPC and executes SDK handlers.
type Worker struct {
	cfg      Config
	hostname string

	mu            sync.Mutex
	handlers      map[string]HandlerFunc
	active        map[string]*activeTask
	pendingSpawns map[string]chan *workerv1.SpawnSubtasksAck
	draining      atomic.Bool
	drainOnce     sync.Once
	drainNotify   chan struct{}
	tasksDone     chan struct{}
}

// NewWorker validates cfg and constructs a new Worker.
func NewWorker(cfg Config) (*Worker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "localhost"
	}
	return &Worker{
		cfg:           cfg,
		hostname:      hostname,
		handlers:      make(map[string]HandlerFunc),
		active:        make(map[string]*activeTask),
		pendingSpawns: make(map[string]chan *workerv1.SpawnSubtasksAck),
		drainNotify:   make(chan struct{}),
		tasksDone:     make(chan struct{}, 1),
	}, nil
}

// RegisterHandler binds a handler name to its execution function.
func (w *Worker) RegisterHandler(name string, fn HandlerFunc) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || fn == nil {
		return
	}
	w.mu.Lock()
	w.handlers[trimmed] = fn
	w.mu.Unlock()
}

// Drain stops accepting new tasks and waits for in-flight tasks during Run.
func (w *Worker) Drain() {
	w.drainOnce.Do(func() {
		w.draining.Store(true)
		close(w.drainNotify)
	})
}

func (w *Worker) capabilities() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	caps := make([]string, 0, len(w.handlers)+1)
	caps = append(caps, "exec:sdk")
	names := make([]string, 0, len(w.handlers))
	for name := range w.handlers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		caps = append(caps, "handler:"+name)
	}
	return caps
}

func (w *Worker) activeSnapshot() (uint32, []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ids := make([]string, 0, len(w.active))
	for id := range w.active {
		ids = append(ids, id)
	}
	return uint32(len(ids)), ids
}

func (w *Worker) activeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.active)
}

func (w *Worker) dialTarget() (string, bool) {
	addr := strings.TrimSpace(w.cfg.ServerAddr)
	useTLS := w.cfg.TLS != nil
	if strings.HasPrefix(addr, "https://") {
		useTLS = true
		addr = strings.TrimPrefix(addr, "https://")
	} else if strings.HasPrefix(addr, "http://") {
		addr = strings.TrimPrefix(addr, "http://")
	}
	addr = strings.TrimSuffix(addr, "/")
	return addr, useTLS
}

func (w *Worker) dialCredentials(useTLS bool) (credentials.TransportCredentials, error) {
	if !useTLS {
		return insecure.NewCredentials(), nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if w.cfg.TLS != nil {
		if strings.TrimSpace(w.cfg.TLS.ServerName) != "" {
			tlsCfg.ServerName = w.cfg.TLS.ServerName
		}
		if strings.TrimSpace(w.cfg.TLS.CACertPath) != "" {
			pem, err := os.ReadFile(w.cfg.TLS.CACertPath)
			if err != nil {
				return nil, fmt.Errorf("read CA cert: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errors.New("failed to parse CA certificate PEM")
			}
			tlsCfg.RootCAs = pool
		}
		if strings.TrimSpace(w.cfg.TLS.ClientCertPath) != "" {
			cert, err := tls.LoadX509KeyPair(w.cfg.TLS.ClientCertPath, w.cfg.TLS.ClientKeyPath)
			if err != nil {
				return nil, fmt.Errorf("load client keypair: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
	}
	return credentials.NewTLS(tlsCfg), nil
}

// Run maintains the worker gRPC session until ctx is canceled and draining completes.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	handlerCount := len(w.handlers)
	w.mu.Unlock()
	if handlerCount == 0 {
		return errors.New("at least one handler must be registered")
	}

	backoff := backoffInitial
	for {
		if ctx.Err() != nil {
			w.Drain()
		}
		if w.draining.Load() && w.activeCount() == 0 {
			return nil
		}

		registered, goAwayDelay, err := w.runSession(ctx)
		if err != nil && strings.Contains(err.Error(), "registration rejected:") {
			return err
		}
		if w.draining.Load() && w.activeCount() == 0 {
			return nil
		}
		if goAwayDelay > 0 {
			backoff = backoffInitial
			if w.sleepOrDone(ctx, goAwayDelay) {
				return nil
			}
			continue
		}
		if registered {
			backoff = backoffInitial
		}
		delay := jitteredDuration(backoff)
		if !registered {
			backoff *= 2
			if backoff > backoffMax {
				backoff = backoffMax
			}
		}
		if w.sleepOrDone(ctx, delay) {
			return nil
		}
	}
}

func (w *Worker) sleepOrDone(ctx context.Context, d time.Duration) bool {
	if w.draining.Load() && w.activeCount() == 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		w.Drain()
		if w.activeCount() == 0 {
			return true
		}
		w.waitForDrain()
		return true
	case <-w.drainNotify:
		if w.activeCount() == 0 {
			return true
		}
		w.waitForDrain()
		return true
	case <-timer.C:
		return false
	}
}

func (w *Worker) waitForDrain() {
	deadline := time.NewTimer(w.cfg.ShutdownGracePeriod)
	defer deadline.Stop()
	for w.activeCount() > 0 {
		select {
		case <-w.tasksDone:
		case <-deadline.C:
			w.mu.Lock()
			for _, task := range w.active {
				task.cause.Store("canceled")
				task.cancel()
			}
			w.mu.Unlock()
			return
		}
	}
}

func (w *Worker) runSession(parentCtx context.Context) (bool, time.Duration, error) {
	target, useTLS := w.dialTarget()
	creds, err := w.dialCredentials(useTLS)
	if err != nil {
		return false, 0, err
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds))
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = conn.Close() }()

	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	if strings.TrimSpace(w.cfg.AuthToken) != "" {
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, "authorization", "Bearer "+w.cfg.AuthToken)
	}

	client := workerv1.NewWorkerServiceClient(conn)
	stream, err := client.Connect(streamCtx)
	if err != nil {
		return false, 0, err
	}

	var sendMu sync.Mutex
	sendMsg := func(payload isWorkerPayload) error {
		msg := wrapWorkerMsg(payload)
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(msg)
	}

	used, activeIDs := w.activeSnapshot()
	regReq := &workerv1.WorkerMessage_Register{
		Register: &workerv1.RegisterRequest{
			ProtocolVersion:  ProtocolVersion,
			WorkerKey:        w.cfg.WorkerKey,
			WorkerGroup:      w.cfg.WorkerGroup,
			Hostname:         w.hostname,
			Version:          SDKVersion,
			Tags:             w.cfg.Tags,
			Executors:        []workerv1.ExecutorType{workerv1.ExecutorType_EXECUTOR_TYPE_SDK},
			Capabilities:     w.capabilities(),
			MaxSlots:         uint32(w.cfg.MaxSlots),
			UsedSlots:        used,
			ActiveAttemptIds: activeIDs,
		},
	}
	if err := sendMsg(regReq); err != nil {
		return false, 0, err
	}

	ackMsg, err := stream.Recv()
	if err != nil {
		return false, 0, err
	}
	regAck := ackMsg.GetRegisterAck()
	if regAck == nil {
		return false, 0, errors.New("expected RegisterAck from scheduler")
	}
	if !regAck.Accepted {
		return false, 0, fmt.Errorf("registration rejected: %s", regAck.RejectReason)
	}
	w.revokeAttempts(regAck.RevokeAttemptIds)

	hbInterval := time.Duration(regAck.HeartbeatIntervalMs) * time.Millisecond
	if hbInterval < 100*time.Millisecond {
		hbInterval = 10 * time.Second
	}

	recvCh := make(chan *workerv1.SchedulerMessage, 32)
	recvErrCh := make(chan error, 1)
	go func() {
		for {
			msg, rerr := stream.Recv()
			if rerr != nil {
				recvErrCh <- rerr
				return
			}
			recvCh <- msg
		}
	}()

	hbTicker := time.NewTicker(hbInterval)
	defer hbTicker.Stop()

	drainSent := false
	var drainDeadline <-chan time.Time
	sendDrainIfNeeded := func() {
		if !drainSent {
			drainSent = true
			_ = sendMsg(&workerv1.WorkerMessage_Drain{
				Drain: &workerv1.DrainRequest{Reason: "worker shutting down"},
			})
			drainDeadline = time.After(w.cfg.ShutdownGracePeriod)
		}
	}

	if w.draining.Load() {
		sendDrainIfNeeded()
	}

	for {
		if w.draining.Load() && w.activeCount() == 0 {
			sendDrainIfNeeded()
			_ = stream.CloseSend()
			return true, 0, nil
		}

		select {
		case <-parentCtx.Done():
			w.Drain()
			sendDrainIfNeeded()
		case <-w.drainNotify:
			sendDrainIfNeeded()
		case <-drainDeadline:
			w.mu.Lock()
			for _, task := range w.active {
				task.cause.Store("canceled")
				task.cancel()
			}
			w.mu.Unlock()
			_ = stream.CloseSend()
			return true, 0, nil
		case <-w.tasksDone:
			if w.draining.Load() && w.activeCount() == 0 {
				_ = stream.CloseSend()
				return true, 0, nil
			}
		case <-hbTicker.C:
			u, ids := w.activeSnapshot()
			if err := sendMsg(&workerv1.WorkerMessage_Heartbeat{
				Heartbeat: &workerv1.Heartbeat{
					UsedSlots:        u,
					MaxSlots:         uint32(w.cfg.MaxSlots),
					ActiveAttemptIds: ids,
				},
			}); err != nil {
				return true, 0, err
			}
		case msg := <-recvCh:
			switch p := msg.Payload.(type) {
			case *workerv1.SchedulerMessage_HeartbeatAck:
				w.revokeAttempts(p.HeartbeatAck.RevokeAttemptIds)
			case *workerv1.SchedulerMessage_DispatchTask:
				w.handleDispatch(p.DispatchTask, sendMsg)
			case *workerv1.SchedulerMessage_CancelTask:
				w.cancelAttempt(p.CancelTask.AttemptId, "canceled")
			case *workerv1.SchedulerMessage_SpawnSubtasksAck:
				w.deliverSpawnAck(p.SpawnSubtasksAck)
			case *workerv1.SchedulerMessage_GoAway:
				delay := time.Duration(p.GoAway.ReconnectDelayMs) * time.Millisecond
				if delay < 100*time.Millisecond {
					delay = 250 * time.Millisecond
				}
				return true, jitteredDuration(delay), nil
			}
		case rerr := <-recvErrCh:
			return true, 0, rerr
		}
	}
}

func (w *Worker) handleDispatch(task *workerv1.DispatchTask, sendMsg func(isWorkerPayload) error) {
	if w.draining.Load() {
		_ = sendMsg(rejectAck(task, workerv1.DispatchRejectReason_DISPATCH_REJECT_REASON_DRAINING, "worker is draining"))
		return
	}
	if task.ExecutorType != workerv1.ExecutorType_EXECUTOR_TYPE_SDK {
		_ = sendMsg(rejectAck(task, workerv1.DispatchRejectReason_DISPATCH_REJECT_REASON_UNSUPPORTED_EXECUTOR, "only sdk executor is supported"))
		return
	}

	var cause atomic.Value
	cause.Store("")
	baseCtx, cancelBase := context.WithCancel(context.Background())

	w.mu.Lock()
	if _, exists := w.active[task.AttemptId]; exists {
		w.mu.Unlock()
		cancelBase()
		_ = sendMsg(rejectAck(task, workerv1.DispatchRejectReason_DISPATCH_REJECT_REASON_DUPLICATE_ATTEMPT, "duplicate attempt"))
		return
	}
	if len(w.active) >= w.cfg.MaxSlots {
		w.mu.Unlock()
		cancelBase()
		_ = sendMsg(rejectAck(task, workerv1.DispatchRejectReason_DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS, "no available slots"))
		return
	}
	w.active[task.AttemptId] = &activeTask{cancel: cancelBase, cause: &cause}
	w.mu.Unlock()

	_ = sendMsg(&workerv1.WorkerMessage_DispatchAck{
		DispatchAck: &workerv1.DispatchAck{
			AttemptId:      task.AttemptId,
			TaskInstanceId: task.TaskInstanceId,
			Accepted:       true,
		},
	})

	go w.executeAttempt(task, baseCtx, cancelBase, &cause, sendMsg)
}

func (w *Worker) executeAttempt(
	task *workerv1.DispatchTask,
	baseCtx context.Context,
	cancelBase context.CancelFunc,
	cause *atomic.Value,
	sendMsg func(isWorkerPayload) error,
) {
	defer func() {
		cancelBase()
		w.mu.Lock()
		delete(w.active, task.AttemptId)
		w.mu.Unlock()
		select {
		case w.tasksDone <- struct{}{}:
		default:
		}
	}()

	start := time.Now()
	_ = sendMsg(&workerv1.WorkerMessage_TaskStarted{
		TaskStarted: &workerv1.TaskStarted{
			AttemptId:      task.AttemptId,
			TaskInstanceId: task.TaskInstanceId,
			StartedAtMs:    start.UnixMilli(),
		},
	})

	redactor := NewSecretRedactor(task.ResolvedSecrets)
	logs := newLogBuffer(task.AttemptId, redactor, w.cfg.MaxLogBytesPerAttempt, func(batch *workerv1.LogBatch) error {
		return sendMsg(&workerv1.WorkerMessage_LogBatch{LogBatch: batch})
	})

	stopFlush := make(chan struct{})
	flushDone := make(chan struct{})
	go func() {
		defer close(flushDone)
		ticker := time.NewTicker(logFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				logs.flush()
			case <-stopFlush:
				logs.flush()
				return
			}
		}
	}()

	runCtx := baseCtx
	var cancelTimeout context.CancelFunc
	if task.TimeoutMs > 0 {
		runCtx, cancelTimeout = context.WithTimeout(baseCtx, time.Duration(task.TimeoutMs)*time.Millisecond)
		defer cancelTimeout()
	}

	tctx := &TaskContext{
		task:     task,
		ctx:      runCtx,
		redactor: redactor,
		logs:     logs,
		reportFn: func(percent uint32, message string) error {
			return sendMsg(&workerv1.WorkerMessage_TaskProgress{
				TaskProgress: &workerv1.TaskProgress{
					AttemptId:      task.AttemptId,
					TaskInstanceId: task.TaskInstanceId,
					Percent:        percent,
					Message:        redactor.Redact(message),
				},
			})
		},
		spawnFn: func(ctx context.Context, batchID string, specs []*workerv1.SubtaskSpec) ([]string, error) {
			return w.spawnSubtasks(ctx, task.TaskInstanceId, task.AttemptId, batchID, specs, sendMsg)
		},
	}

	status, exitCode, errCode, errMsg, outputJSON := w.invokeHandler(task, tctx, runCtx, cause)

	close(stopFlush)
	<-flushDone
	logs.flush()

	stdoutBytes, stderrBytes, dropped := logs.metrics()
	_ = sendMsg(&workerv1.WorkerMessage_TaskCompleted{
		TaskCompleted: &workerv1.TaskCompleted{
			AttemptId:      task.AttemptId,
			TaskInstanceId: task.TaskInstanceId,
			Status:         status,
			ExitCode:       exitCode,
			ErrorCode:      errCode,
			ErrorMessage:   redactor.Redact(errMsg),
			OutputJson:     outputJSON,
			FinishedAtMs:   time.Now().UnixMilli(),
			Metrics: &workerv1.TaskExecutionMetrics{
				DurationMs:       time.Since(start).Milliseconds(),
				StdoutBytes:      stdoutBytes,
				StderrBytes:      stderrBytes,
				DroppedLogChunks: dropped,
			},
		},
	})
}

func (w *Worker) invokeHandler(
	task *workerv1.DispatchTask,
	tctx *TaskContext,
	runCtx context.Context,
	cause *atomic.Value,
) (workerv1.TaskTerminalStatus, *int32, string, string, string) {
	var cfgObj map[string]any
	if err := json.Unmarshal([]byte(task.ExecutorConfigJson), &cfgObj); err != nil {
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, nil, "INVALID_CONFIG", "invalid executor_config_json: " + err.Error(), ""
	}
	handlerName, _ := cfgObj["handler"].(string)
	handlerName = strings.TrimSpace(handlerName)
	if handlerName == "" {
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, nil, "INVALID_CONFIG", "sdk executor_config requires non-empty handler", ""
	}

	w.mu.Lock()
	fn, ok := w.handlers[handlerName]
	w.mu.Unlock()
	if !ok {
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, nil, "UNKNOWN_HANDLER", fmt.Sprintf("handler %q is not registered", handlerName), ""
	}

	type result struct {
		val any
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				resCh <- result{err: NewHandlerError("HANDLER_PANIC", fmt.Sprint(rec))}
			}
		}()
		v, err := fn(tctx)
		resCh <- result{val: v, err: err}
	}()

	select {
	case res := <-resCh:
		return mapHandlerResult(res.val, res.err, runCtx, cause)
	case <-runCtx.Done():
		// Give the handler a short window to finish cleanup cleanly.
		select {
		case res := <-resCh:
			return mapHandlerResult(res.val, res.err, runCtx, cause)
		case <-time.After(150 * time.Millisecond):
			if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
				return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_TIMED_OUT, nil, "TIMED_OUT", "handler timed out", ""
			}
			return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_CANCELED, nil, "CANCELED", "handler canceled", ""
		}
	}
}

func mapHandlerResult(
	val any,
	err error,
	runCtx context.Context,
	cause *atomic.Value,
) (workerv1.TaskTerminalStatus, *int32, string, string, string) {
	if err == nil {
		if val == nil {
			val = map[string]any{}
		}
		bytes, merr := json.Marshal(val)
		if merr != nil {
			return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, nil, "OUTPUT_SERIALIZATION_FAILED", merr.Error(), ""
		}
		zero := int32(0)
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_SUCCEEDED, &zero, "", "", string(bytes)
	}

	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_TIMED_OUT, nil, "TIMED_OUT", err.Error(), ""
	}
	var herr *HandlerError
	if errors.As(err, &herr) {
		if herr.Code == "CANCELED" && (runCtx.Err() != nil || cause.Load() == "canceled") {
			return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_CANCELED, herr.ExitCode, "CANCELED", herr.Message, ""
		}
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, herr.ExitCode, herr.Code, herr.Message, ""
	}
	if runCtx.Err() != nil || cause.Load() == "canceled" {
		return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_CANCELED, nil, "CANCELED", err.Error(), ""
	}
	return workerv1.TaskTerminalStatus_TASK_TERMINAL_STATUS_FAILED, nil, "HANDLER_ERROR", err.Error(), ""
}

func (w *Worker) spawnSubtasks(
	ctx context.Context,
	parentTaskID, parentAttemptID, batchID string,
	specs []*workerv1.SubtaskSpec,
	sendMsg func(isWorkerPayload) error,
) ([]string, error) {
	ackCh := make(chan *workerv1.SpawnSubtasksAck, 1)
	w.mu.Lock()
	w.pendingSpawns[batchID] = ackCh
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		delete(w.pendingSpawns, batchID)
		w.mu.Unlock()
	}()

	err := sendMsg(&workerv1.WorkerMessage_SpawnSubtasks{
		SpawnSubtasks: &workerv1.SpawnSubtasks{
			ParentTaskInstanceId: parentTaskID,
			ParentAttemptId:      parentAttemptID,
			BatchId:              batchID,
			Subtasks:             specs,
		},
	})
	if err != nil {
		return nil, err
	}

	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	select {
	case ack := <-ackCh:
		if !ack.Accepted {
			return nil, fmt.Errorf("SpawnSubtasks rejected: %s", ack.ErrorMessage)
		}
		return ack.CreatedTaskInstanceIds, nil
	case <-waitCtx.Done():
		return nil, waitCtx.Err()
	}
}

func (w *Worker) deliverSpawnAck(ack *workerv1.SpawnSubtasksAck) {
	if ack == nil {
		return
	}
	w.mu.Lock()
	ch, ok := w.pendingSpawns[ack.BatchId]
	w.mu.Unlock()
	if ok {
		select {
		case ch <- ack:
		default:
		}
	}
}

func (w *Worker) revokeAttempts(ids []string) {
	for _, id := range ids {
		w.cancelAttempt(id, "canceled")
	}
}

func (w *Worker) cancelAttempt(attemptID, reason string) {
	w.mu.Lock()
	task, ok := w.active[attemptID]
	w.mu.Unlock()
	if ok {
		task.cause.Store(reason)
		task.cancel()
	}
}

type isWorkerPayload = any

func wrapWorkerMsg(payload isWorkerPayload) *workerv1.WorkerMessage {
	// Type-assert via switch to match generated proto wrapper interface.
	msg := &workerv1.WorkerMessage{
		MessageId:   uuid.Must(uuid.NewV7()).String(),
		TimestampMs: time.Now().UnixMilli(),
	}
	switch p := payload.(type) {
	case *workerv1.WorkerMessage_Register:
		msg.Payload = p
	case *workerv1.WorkerMessage_Heartbeat:
		msg.Payload = p
	case *workerv1.WorkerMessage_DispatchAck:
		msg.Payload = p
	case *workerv1.WorkerMessage_TaskStarted:
		msg.Payload = p
	case *workerv1.WorkerMessage_TaskProgress:
		msg.Payload = p
	case *workerv1.WorkerMessage_LogBatch:
		msg.Payload = p
	case *workerv1.WorkerMessage_TaskCompleted:
		msg.Payload = p
	case *workerv1.WorkerMessage_SpawnSubtasks:
		msg.Payload = p
	case *workerv1.WorkerMessage_Drain:
		msg.Payload = p
	}
	return msg
}

func rejectAck(task *workerv1.DispatchTask, reason workerv1.DispatchRejectReason, detail string) *workerv1.WorkerMessage_DispatchAck {
	return &workerv1.WorkerMessage_DispatchAck{
		DispatchAck: &workerv1.DispatchAck{
			AttemptId:      task.AttemptId,
			TaskInstanceId: task.TaskInstanceId,
			Accepted:       false,
			Reason:         reason,
			Detail:         detail,
		},
	}
}

func jitteredDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return 50 * time.Millisecond
	}
	factor := 0.75 + rand.Float64()*0.5
	d := time.Duration(float64(base) * factor)
	if d < 50*time.Millisecond {
		return 50 * time.Millisecond
	}
	return d
}
