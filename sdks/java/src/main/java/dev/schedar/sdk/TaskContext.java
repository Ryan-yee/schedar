package dev.schedar.sdk;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;
import dev.schedar.sdk.proto.WorkerProto;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/** Execution context injected into every Java SDK handler invocation. */
public final class TaskContext {
    private static final Gson GSON = new Gson();
    private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {}.getType();

    private final WorkerProto.DispatchTask task;
    private final LogBuffer logs;
    private final AtomicBoolean cancelled;
    private final CountDownLatch cancelLatch;
    private final BiConsumer<Integer, String> progressReporter;
    private final BiFunction<String, List<WorkerProto.SubtaskSpecMsg>, List<String>> spawner;

    TaskContext(
            WorkerProto.DispatchTask task,
            LogBuffer logs,
            AtomicBoolean cancelled,
            CountDownLatch cancelLatch,
            BiConsumer<Integer, String> progressReporter,
            BiFunction<String, List<WorkerProto.SubtaskSpecMsg>, List<String>> spawner) {
        this.task = task;
        this.logs = logs;
        this.cancelled = cancelled;
        this.cancelLatch = cancelLatch;
        this.progressReporter = progressReporter;
        this.spawner = spawner;
    }

    public String taskInstanceId() { return task.taskInstanceId; }
    public String executionId() { return task.executionId; }
    public String attemptId() { return task.attemptId; }
    public int attemptNo() { return task.attemptNo; }
    public String namespace() { return task.namespace; }
    public String nodeKey() { return task.nodeKey; }
    public int taskRole() { return task.taskRole; }
    public int shardIndex() { return task.shardIndex; }
    public int shardTotal() { return task.shardTotal; }
    public String idempotencyKey() { return task.idempotencyKey; }
    public String traceparent() { return task.traceparent; }
    public long timeoutMs() { return task.timeoutMs; }
    public String paramsRaw() { return task.paramsJson; }

    public <T> T decodeParams(Class<T> type) {
        String raw = task.paramsJson == null || task.paramsJson.isBlank() ? "{}" : task.paramsJson;
        return GSON.fromJson(raw, type);
    }

    public Map<String, Object> paramsAsMap() {
        String raw = task.paramsJson == null || task.paramsJson.isBlank() ? "{}" : task.paramsJson;
        Map<String, Object> parsed = GSON.fromJson(raw, MAP_TYPE);
        return parsed == null ? Collections.emptyMap() : parsed;
    }

    public <T> T decodeConfig(Class<T> type) {
        String raw = task.executorConfigJson == null || task.executorConfigJson.isBlank()
                ? "{}"
                : task.executorConfigJson;
        JsonElement el = JsonParser.parseString(raw);
        if (el.isJsonObject()) {
            JsonObject obj = el.getAsJsonObject();
            if (obj.has("config")) {
                return GSON.fromJson(obj.get("config"), type);
            }
        }
        return GSON.fromJson("{}", type);
    }

    public String secret(String name) {
        return task.resolvedSecrets.get(name);
    }

    public Map<String, String> secrets() {
        return Collections.unmodifiableMap(task.resolvedSecrets);
    }

    public void logStdout(String line) {
        logs.write(WorkerProto.LOG_STREAM_STDOUT, line);
    }

    public void logStderr(String line) {
        logs.write(WorkerProto.LOG_STREAM_STDERR, line);
    }

    public void logSystem(String line) {
        logs.write(WorkerProto.LOG_STREAM_SYSTEM, line);
    }

    public void reportProgress(int percent, String message) {
        int clamped = Math.max(0, Math.min(100, percent));
        if (progressReporter != null) {
            progressReporter.accept(clamped, message == null ? "" : message);
        }
    }

    public boolean isCancelled() {
        return cancelled.get();
    }

    public void awaitCancelled() throws InterruptedException {
        cancelLatch.await();
    }

    public boolean awaitCancelled(long timeout, TimeUnit unit) throws InterruptedException {
        return cancelLatch.await(timeout, unit);
    }

    public List<String> spawnSubtasks(String batchId, List<SubtaskSpec> specs) {
        if (spawner == null) {
            throw new HandlerException("SPAWN_UNAVAILABLE", "spawnSubtasks is not available");
        }
        List<WorkerProto.SubtaskSpecMsg> protoSpecs = new ArrayList<>(specs.size());
        for (SubtaskSpec spec : specs) {
            WorkerProto.SubtaskSpecMsg msg = new WorkerProto.SubtaskSpecMsg();
            msg.nodeKey = spec.nodeKey();
            msg.paramsJson = spec.params() == null ? "{}" : GSON.toJson(spec.params());
            msg.executorConfigJson =
                    spec.executorConfig() == null ? "" : GSON.toJson(spec.executorConfig());
            msg.priority = spec.priority();
            protoSpecs.add(msg);
        }
        return spawner.apply(batchId, protoSpecs);
    }
}
