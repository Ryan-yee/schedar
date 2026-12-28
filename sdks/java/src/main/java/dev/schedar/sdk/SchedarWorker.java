package dev.schedar.sdk;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.netty.handler.ssl.SslContextBuilder;
import dev.schedar.sdk.proto.WorkerProto;
import dev.schedar.sdk.proto.WorkerServiceGrpc;
import java.io.File;
import java.net.InetAddress;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Bidirectional gRPC worker executing registered Java {@code sdk} handlers.
 */
public final class SchedarWorker implements AutoCloseable {
    private static final Gson GSON = new Gson();
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final long BACKOFF_INITIAL_MS = 200;
    private static final long BACKOFF_MAX_MS = 10_000;

    private final WorkerConfig config;
    private final String hostname;
    private final Map<String, TaskHandler> handlers;
    private final ConcurrentHashMap<String, ActiveAttempt> active = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<WorkerProto.SpawnSubtasksAck>>
            pendingSpawns = new ConcurrentHashMap<>();
    private final AtomicBoolean draining = new AtomicBoolean(false);
    private final CountDownLatch drainLatch = new CountDownLatch(1);
    private final ExecutorService executor;
    private final ScheduledExecutorService scheduler;

    private static final class ActiveAttempt {
        final AtomicBoolean cancelled = new AtomicBoolean(false);
        final CountDownLatch cancelLatch = new CountDownLatch(1);

        void cancel() {
            cancelled.set(true);
            cancelLatch.countDown();
        }
    }

    private SchedarWorker(WorkerConfig config, Map<String, TaskHandler> handlers) {
        config.validate();
        this.config = config;
        this.handlers = Collections.unmodifiableMap(handlers);
        this.hostname = detectHostname();
        this.executor = Executors.newFixedThreadPool(config.maxSlots());
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "schedar-heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    public static Builder builder(String serverAddr, String workerKey) {
        return new Builder(serverAddr, workerKey);
    }

    public static final class Builder {
        private final String serverAddr;
        private final String workerKey;
        private String workerGroup = WorkerConfig.DEFAULT_WORKER_GROUP;
        private List<String> tags = new ArrayList<>();
        private int maxSlots = WorkerConfig.DEFAULT_MAX_SLOTS;
        private String authToken;
        private TlsConfig tls;
        private Duration shutdownGracePeriod = WorkerConfig.DEFAULT_SHUTDOWN_GRACE_PERIOD;
        private Duration cancelGracePeriod = WorkerConfig.DEFAULT_CANCEL_GRACE_PERIOD;
        private int maxLogBytesPerAttempt = WorkerConfig.DEFAULT_MAX_LOG_BYTES_PER_ATTEMPT;
        private final Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

        private Builder(String serverAddr, String workerKey) {
            this.serverAddr = serverAddr;
            this.workerKey = workerKey;
        }

        public Builder group(String group) {
            this.workerGroup = group;
            return this;
        }

        public Builder tags(List<String> tags) {
            this.tags = new ArrayList<>(tags);
            return this;
        }

        public Builder maxSlots(int maxSlots) {
            this.maxSlots = maxSlots;
            return this;
        }

        public Builder authToken(String authToken) {
            this.authToken = authToken;
            return this;
        }

        public Builder tls(TlsConfig tls) {
            this.tls = tls;
            return this;
        }

        public Builder shutdownGracePeriod(Duration duration) {
            this.shutdownGracePeriod = duration;
            return this;
        }

        public Builder cancelGracePeriod(Duration duration) {
            this.cancelGracePeriod = duration;
            return this;
        }

        public Builder maxLogBytesPerAttempt(int maxBytes) {
            this.maxLogBytesPerAttempt = maxBytes;
            return this;
        }

        public Builder registerHandler(String name, TaskHandler handler) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("handler name must not be empty");
            }
            handlers.put(name.trim(), handler);
            return this;
        }

        public SchedarWorker build() {
            if (handlers.isEmpty()) {
                throw new IllegalStateException("at least one handler must be registered");
            }
            WorkerConfig cfg = new WorkerConfig(
                    serverAddr,
                    workerKey,
                    workerGroup,
                    tags,
                    maxSlots,
                    authToken,
                    tls,
                    shutdownGracePeriod,
                    cancelGracePeriod,
                    maxLogBytesPerAttempt);
            return new SchedarWorker(cfg, handlers);
        }
    }

    public void drain() {
        draining.set(true);
        drainLatch.countDown();
    }

    @Override
    public void close() {
        drain();
        long deadlineNanos = System.nanoTime() + config.shutdownGracePeriod().toNanos();
        while (!active.isEmpty() && System.nanoTime() < deadlineNanos) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        executor.shutdownNow();
        scheduler.shutdownNow();
    }

    public void run() {
        long backoffMs = BACKOFF_INITIAL_MS;
        try {
            while (true) {
                if (draining.get() && active.isEmpty()) {
                    return;
                }
                SessionResult result = runSession();
                if (result.registrationRejected != null) {
                    throw new IllegalStateException(
                            "registration rejected: " + result.registrationRejected);
                }
                if (draining.get() && active.isEmpty()) {
                    return;
                }
                if (result.goAwayDelayMs > 0) {
                    backoffMs = BACKOFF_INITIAL_MS;
                    sleepOrDone(jitter(result.goAwayDelayMs));
                    continue;
                }
                if (result.registered) {
                    backoffMs = BACKOFF_INITIAL_MS;
                }
                sleepOrDone(jitter(backoffMs));
                if (!result.registered) {
                    backoffMs = Math.min(backoffMs * 2, BACKOFF_MAX_MS);
                }
            }
        } finally {
            executor.shutdown();
            scheduler.shutdownNow();
        }
    }

    private void sleepOrDone(long delayMs) {
        if (draining.get() && active.isEmpty()) {
            return;
        }
        try {
            drainLatch.await(delayMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            drain();
        }
    }

    private static final class SessionResult {
        boolean registered;
        long goAwayDelayMs;
        String registrationRejected;
    }

    private ManagedChannel buildChannel() throws Exception {
        String raw = config.serverAddr().trim();
        boolean useTls = config.tls() != null;
        if (raw.startsWith("https://")) {
            useTls = true;
            raw = raw.substring("https://".length());
        } else if (raw.startsWith("http://")) {
            raw = raw.substring("http://".length());
        }
        while (raw.endsWith("/")) {
            raw = raw.substring(0, raw.length() - 1);
        }
        URI uri = URI.create("http://" + raw);
        String host = uri.getHost();
        int port = uri.getPort() > 0 ? uri.getPort() : (useTls ? 443 : 50051);
        NettyChannelBuilder builder = NettyChannelBuilder.forAddress(host, port);
        if (useTls) {
            SslContextBuilder ssl = GrpcSslContexts.forClient();
            if (config.tls() != null) {
                if (config.tls().caCertPath() != null && !config.tls().caCertPath().isBlank()) {
                    ssl.trustManager(new File(config.tls().caCertPath()));
                }
                if (config.tls().clientCertPath() != null
                        && !config.tls().clientCertPath().isBlank()) {
                    ssl.keyManager(
                            new File(config.tls().clientCertPath()),
                            new File(config.tls().clientKeyPath()));
                }
                if (config.tls().serverName() != null && !config.tls().serverName().isBlank()) {
                    builder.overrideAuthority(config.tls().serverName());
                }
            }
            builder.sslContext(ssl.build());
        } else {
            builder.usePlaintext();
        }
        return builder.build();
    }

    private SessionResult runSession() {
        SessionResult result = new SessionResult();
        ManagedChannel managedChannel;
        try {
            managedChannel = buildChannel();
        } catch (Exception e) {
            return result;
        }

        Channel channel = managedChannel;
        if (config.authToken() != null && !config.authToken().isBlank()) {
            Metadata headers = new Metadata();
            headers.put(AUTHORIZATION_KEY, "Bearer " + config.authToken().trim());
            channel = ClientInterceptors.intercept(
                    managedChannel, MetadataUtils.newAttachHeadersInterceptor(headers));
        }

        CountDownLatch closedLatch = new CountDownLatch(1);
        AtomicReference<StreamObserver<WorkerProto.WorkerMessage>> reqRef = new AtomicReference<>();
        Object sendLock = new Object();
        AtomicBoolean streamClosed = new AtomicBoolean(false);
        AtomicReference<ScheduledFuture<?>> hbFutureRef = new AtomicReference<>();
        AtomicBoolean drainSent = new AtomicBoolean(false);

        Runnable sendDrainIfNeeded = () -> {
            if (drainSent.compareAndSet(false, true)) {
                WorkerProto.WorkerMessage msg = newMsg();
                msg.drain = new WorkerProto.DrainRequest("worker shutting down");
                sendSafe(reqRef.get(), sendLock, streamClosed, msg);
            }
        };

        StreamObserver<WorkerProto.SchedulerMessage> respObserver = new StreamObserver<>() {
            @Override
            public void onNext(WorkerProto.SchedulerMessage msg) {
                if (msg.registerAck != null) {
                    if (!msg.registerAck.accepted) {
                        result.registrationRejected = msg.registerAck.rejectReason;
                        closedLatch.countDown();
                        return;
                    }
                    result.registered = true;
                    revokeAttempts(msg.registerAck.revokeAttemptIds);
                    long hbMs = msg.registerAck.heartbeatIntervalMs > 0
                            ? msg.registerAck.heartbeatIntervalMs
                            : 10_000L;
                    ScheduledFuture<?> prev = hbFutureRef.getAndSet(scheduler.scheduleAtFixedRate(
                            () -> {
                                if (streamClosed.get()) {
                                    return;
                                }
                                WorkerProto.Heartbeat hb = new WorkerProto.Heartbeat();
                                hb.activeAttemptIds = new ArrayList<>(active.keySet());
                                hb.usedSlots = hb.activeAttemptIds.size();
                                hb.maxSlots = config.maxSlots();
                                WorkerProto.WorkerMessage hbMsg = newMsg();
                                hbMsg.heartbeat = hb;
                                sendSafe(reqRef.get(), sendLock, streamClosed, hbMsg);
                            },
                            hbMs,
                            hbMs,
                            TimeUnit.MILLISECONDS));
                    if (prev != null) {
                        prev.cancel(false);
                    }
                } else if (msg.heartbeatAck != null) {
                    revokeAttempts(msg.heartbeatAck.revokeAttemptIds);
                } else if (msg.dispatchTask != null) {
                    handleDispatch(msg.dispatchTask, reqRef.get(), sendLock, streamClosed);
                } else if (msg.cancelTask != null) {
                    cancelAttempt(msg.cancelTask.attemptId);
                } else if (msg.spawnSubtasksAck != null) {
                    CompletableFuture<WorkerProto.SpawnSubtasksAck> fut =
                            pendingSpawns.remove(msg.spawnSubtasksAck.batchId);
                    if (fut != null) {
                        fut.complete(msg.spawnSubtasksAck);
                    }
                } else if (msg.goAway != null) {
                    result.goAwayDelayMs = Math.max(100, msg.goAway.reconnectDelayMs);
                    closedLatch.countDown();
                }
            }

            @Override
            public void onError(Throwable t) {
                closedLatch.countDown();
            }

            @Override
            public void onCompleted() {
                closedLatch.countDown();
            }
        };

        try {
            StreamObserver<WorkerProto.WorkerMessage> reqObserver =
                    WorkerServiceGrpc.connect(channel, CallOptions.DEFAULT, respObserver);
            reqRef.set(reqObserver);

            WorkerProto.RegisterRequest reg = new WorkerProto.RegisterRequest();
            reg.protocolVersion = WorkerConfig.PROTOCOL_VERSION;
            reg.workerKey = config.workerKey();
            reg.workerGroup = config.workerGroup();
            reg.hostname = hostname;
            reg.version = WorkerConfig.SDK_VERSION;
            reg.tags = new ArrayList<>(config.tags());
            reg.executors = List.of(WorkerProto.EXECUTOR_TYPE_SDK);
            reg.capabilities = buildCapabilities();
            reg.maxSlots = config.maxSlots();
            reg.activeAttemptIds = new ArrayList<>(active.keySet());
            reg.usedSlots = reg.activeAttemptIds.size();

            WorkerProto.WorkerMessage regMsg = newMsg();
            regMsg.register = reg;
            sendSafe(reqObserver, sendLock, streamClosed, regMsg);

            long drainDeadline = Long.MAX_VALUE;
            while (closedLatch.getCount() > 0) {
                if (draining.get()) {
                    sendDrainIfNeeded.run();
                    if (drainDeadline == Long.MAX_VALUE) {
                        drainDeadline = System.nanoTime() + config.shutdownGracePeriod().toNanos();
                    }
                    if (active.isEmpty()) {
                        // Half-close outbound stream and wait briefly for server to finish processing.
                        completeSafe(reqObserver, sendLock, streamClosed);
                        closedLatch.await(1500, TimeUnit.MILLISECONDS);
                        break;
                    }
                    if (System.nanoTime() >= drainDeadline) {
                        for (ActiveAttempt attempt : active.values()) {
                            attempt.cancel();
                        }
                        completeSafe(reqObserver, sendLock, streamClosed);
                        closedLatch.await(1500, TimeUnit.MILLISECONDS);
                        break;
                    }
                }
                closedLatch.await(100, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            drain();
        } finally {
            ScheduledFuture<?> hb = hbFutureRef.getAndSet(null);
            if (hb != null) {
                hb.cancel(false);
            }
            StreamObserver<WorkerProto.WorkerMessage> req = reqRef.get();
            if (req != null) {
                completeSafe(req, sendLock, streamClosed);
            }
            managedChannel.shutdown();
            try {
                managedChannel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                managedChannel.shutdownNow();
            }
        }
        return result;
    }

    private void handleDispatch(
            WorkerProto.DispatchTask task,
            StreamObserver<WorkerProto.WorkerMessage> reqObserver,
            Object sendLock,
            AtomicBoolean streamClosed) {
        if (draining.get()) {
            sendReject(task, WorkerProto.DISPATCH_REJECT_REASON_DRAINING, "worker is draining",
                    reqObserver, sendLock, streamClosed);
            return;
        }
        if (task.executorType != WorkerProto.EXECUTOR_TYPE_SDK) {
            sendReject(task, WorkerProto.DISPATCH_REJECT_REASON_UNSUPPORTED_EXECUTOR,
                    "only sdk executor is supported", reqObserver, sendLock, streamClosed);
            return;
        }
        if (active.size() >= config.maxSlots()) {
            sendReject(task, WorkerProto.DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS,
                    "no available slots", reqObserver, sendLock, streamClosed);
            return;
        }
        ActiveAttempt attempt = new ActiveAttempt();
        if (active.putIfAbsent(task.attemptId, attempt) != null) {
            sendReject(task, WorkerProto.DISPATCH_REJECT_REASON_DUPLICATE_ATTEMPT,
                    "duplicate attempt", reqObserver, sendLock, streamClosed);
            return;
        }

        WorkerProto.DispatchAck ack = new WorkerProto.DispatchAck();
        ack.attemptId = task.attemptId;
        ack.taskInstanceId = task.taskInstanceId;
        ack.accepted = true;
        WorkerProto.WorkerMessage ackMsg = newMsg();
        ackMsg.dispatchAck = ack;
        sendSafe(reqObserver, sendLock, streamClosed, ackMsg);

        executor.submit(() -> executeAttempt(task, attempt, reqObserver, sendLock, streamClosed));
    }

    private void executeAttempt(
            WorkerProto.DispatchTask task,
            ActiveAttempt attempt,
            StreamObserver<WorkerProto.WorkerMessage> reqObserver,
            Object sendLock,
            AtomicBoolean streamClosed) {
        long startMs = System.currentTimeMillis();
        WorkerProto.TaskStarted started = new WorkerProto.TaskStarted();
        started.attemptId = task.attemptId;
        started.taskInstanceId = task.taskInstanceId;
        started.startedAtMs = startMs;
        WorkerProto.WorkerMessage startedMsg = newMsg();
        startedMsg.taskStarted = started;
        sendSafe(reqObserver, sendLock, streamClosed, startedMsg);

        SecretRedactor redactor = new SecretRedactor(task.resolvedSecrets);
        LogBuffer logs = new LogBuffer(
                task.attemptId,
                redactor,
                config.maxLogBytesPerAttempt(),
                batch -> {
                    WorkerProto.WorkerMessage logMsg = newMsg();
                    logMsg.logBatch = batch;
                    sendSafe(reqObserver, sendLock, streamClosed, logMsg);
                });

        int status = WorkerProto.TASK_TERMINAL_STATUS_FAILED;
        Integer exitCode = null;
        String errCode = "";
        String errMsg = "";
        String outputJson = "";

        try {
            String handlerName = extractHandlerName(task.executorConfigJson);
            if (handlerName == null || handlerName.isBlank()) {
                errCode = "INVALID_CONFIG";
                errMsg = "sdk executor_config requires non-empty handler";
            } else {
                TaskHandler handler = handlers.get(handlerName);
                if (handler == null) {
                    errCode = "UNKNOWN_HANDLER";
                    errMsg = "handler '" + handlerName + "' is not registered";
                } else {
                    TaskContext ctx = new TaskContext(
                            task,
                            logs,
                            attempt.cancelled,
                            attempt.cancelLatch,
                            (pct, message) -> {
                                WorkerProto.TaskProgress p = new WorkerProto.TaskProgress();
                                p.attemptId = task.attemptId;
                                p.taskInstanceId = task.taskInstanceId;
                                p.percent = pct;
                                p.message = redactor.redact(message);
                                WorkerProto.WorkerMessage pMsg = newMsg();
                                pMsg.taskProgress = p;
                                sendSafe(reqObserver, sendLock, streamClosed, pMsg);
                            },
                            (batchId, specs) -> spawnSubtasks(
                                    task, batchId, specs, reqObserver, sendLock, streamClosed));
                    Object result = handler.handle(ctx);
                    outputJson = result == null ? "{}" : GSON.toJson(result);
                    status = WorkerProto.TASK_TERMINAL_STATUS_SUCCEEDED;
                    exitCode = 0;
                }
            }
        } catch (HandlerException e) {
            errCode = e.code();
            errMsg = e.detail();
            exitCode = e.exitCode();
            if ("CANCELED".equals(e.code()) && attempt.cancelled.get()) {
                status = WorkerProto.TASK_TERMINAL_STATUS_CANCELED;
            } else {
                status = WorkerProto.TASK_TERMINAL_STATUS_FAILED;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            status = WorkerProto.TASK_TERMINAL_STATUS_CANCELED;
            errCode = "CANCELED";
            errMsg = "handler interrupted";
        } catch (Exception e) {
            if (attempt.cancelled.get()) {
                status = WorkerProto.TASK_TERMINAL_STATUS_CANCELED;
                errCode = "CANCELED";
                errMsg = e.getMessage() == null ? "handler canceled" : e.getMessage();
            } else {
                status = WorkerProto.TASK_TERMINAL_STATUS_FAILED;
                errCode = "HANDLER_ERROR";
                errMsg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            }
        } finally {
            // Always flush tail logs BEFORE emitting TaskCompleted.
            logs.flush();

            WorkerProto.TaskExecutionMetrics metrics = new WorkerProto.TaskExecutionMetrics();
            metrics.durationMs = Math.max(0, System.currentTimeMillis() - startMs);
            metrics.stdoutBytes = logs.stdoutBytes();
            metrics.stderrBytes = logs.stderrBytes();
            metrics.droppedLogChunks = logs.droppedChunks();

            WorkerProto.TaskCompleted completed = new WorkerProto.TaskCompleted();
            completed.attemptId = task.attemptId;
            completed.taskInstanceId = task.taskInstanceId;
            completed.status = status;
            completed.exitCode = exitCode;
            completed.errorCode = errCode;
            completed.errorMessage = redactor.redact(errMsg);
            completed.outputJson = outputJson;
            completed.finishedAtMs = System.currentTimeMillis();
            completed.metrics = metrics;

            WorkerProto.WorkerMessage doneMsg = newMsg();
            doneMsg.taskCompleted = completed;
            sendSafe(reqObserver, sendLock, streamClosed, doneMsg);

            active.remove(task.attemptId);
        }
    }

    private List<String> spawnSubtasks(
            WorkerProto.DispatchTask task,
            String batchId,
            List<WorkerProto.SubtaskSpecMsg> specs,
            StreamObserver<WorkerProto.WorkerMessage> reqObserver,
            Object sendLock,
            AtomicBoolean streamClosed) {
        CompletableFuture<WorkerProto.SpawnSubtasksAck> fut = new CompletableFuture<>();
        pendingSpawns.put(batchId, fut);
        try {
            WorkerProto.SpawnSubtasks spawn = new WorkerProto.SpawnSubtasks();
            spawn.parentTaskInstanceId = task.taskInstanceId;
            spawn.parentAttemptId = task.attemptId;
            spawn.batchId = batchId;
            spawn.subtasks = specs;
            WorkerProto.WorkerMessage msg = newMsg();
            msg.spawnSubtasks = spawn;
            sendSafe(reqObserver, sendLock, streamClosed, msg);

            WorkerProto.SpawnSubtasksAck ack = fut.get(15, TimeUnit.SECONDS);
            if (!ack.accepted) {
                throw new HandlerException("SPAWN_REJECTED", ack.errorMessage);
            }
            return ack.createdTaskInstanceIds;
        } catch (HandlerException e) {
            throw e;
        } catch (Exception e) {
            throw new HandlerException("SPAWN_FAILED", String.valueOf(e.getMessage()));
        } finally {
            pendingSpawns.remove(batchId);
        }
    }

    private void sendReject(
            WorkerProto.DispatchTask task,
            int reason,
            String detail,
            StreamObserver<WorkerProto.WorkerMessage> reqObserver,
            Object sendLock,
            AtomicBoolean streamClosed) {
        WorkerProto.DispatchAck ack = new WorkerProto.DispatchAck();
        ack.attemptId = task.attemptId;
        ack.taskInstanceId = task.taskInstanceId;
        ack.accepted = false;
        ack.reason = reason;
        ack.detail = detail;
        WorkerProto.WorkerMessage msg = newMsg();
        msg.dispatchAck = ack;
        sendSafe(reqObserver, sendLock, streamClosed, msg);
    }

    private static String extractHandlerName(String configJson) {
        if (configJson == null || configJson.isBlank()) {
            return null;
        }
        JsonElement el = JsonParser.parseString(configJson);
        if (!el.isJsonObject()) {
            return null;
        }
        JsonObject obj = el.getAsJsonObject();
        if (!obj.has("handler") || !obj.get("handler").isJsonPrimitive()) {
            return null;
        }
        return obj.get("handler").getAsString().trim();
    }

    private List<String> buildCapabilities() {
        List<String> caps = new ArrayList<>();
        caps.add("exec:sdk");
        List<String> names = new ArrayList<>(handlers.keySet());
        Collections.sort(names);
        for (String name : names) {
            caps.add("handler:" + name);
        }
        return caps;
    }

    private void revokeAttempts(List<String> ids) {
        if (ids == null) {
            return;
        }
        for (String id : ids) {
            cancelAttempt(id);
        }
    }

    private void cancelAttempt(String attemptId) {
        ActiveAttempt attempt = active.get(attemptId);
        if (attempt != null) {
            attempt.cancel();
        }
    }

    private static void sendSafe(
            StreamObserver<WorkerProto.WorkerMessage> observer,
            Object lock,
            AtomicBoolean closed,
            WorkerProto.WorkerMessage msg) {
        if (observer == null || closed.get()) {
            return;
        }
        synchronized (lock) {
            if (!closed.get()) {
                try {
                    observer.onNext(msg);
                } catch (RuntimeException ignored) {
                    closed.set(true);
                }
            }
        }
    }

    private static void completeSafe(
            StreamObserver<WorkerProto.WorkerMessage> observer,
            Object lock,
            AtomicBoolean closed) {
        synchronized (lock) {
            if (closed.compareAndSet(false, true)) {
                try {
                    observer.onCompleted();
                } catch (RuntimeException ignored) {
                    // Stream already closed.
                }
            }
        }
    }

    private static WorkerProto.WorkerMessage newMsg() {
        WorkerProto.WorkerMessage m = new WorkerProto.WorkerMessage();
        m.messageId = UUID.randomUUID().toString();
        m.timestampMs = System.currentTimeMillis();
        return m;
    }

    private static long jitter(long baseMs) {
        double factor = 0.75 + ThreadLocalRandom.current().nextDouble() * 0.5;
        return Math.max(50, (long) (baseMs * factor));
    }

    private static String detectHostname() {
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return (host == null || host.isBlank()) ? "localhost" : host;
        } catch (Exception e) {
            return "localhost";
        }
    }
}
