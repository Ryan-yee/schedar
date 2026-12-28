package dev.schedar.sdk.examples;

import dev.schedar.sdk.HandlerException;
import dev.schedar.sdk.SchedarWorker;
import dev.schedar.sdk.SubtaskSpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** Java SDK conformance worker for {@code tests/sdk-conformance/}. */
public final class ConformanceWorker {
    private ConformanceWorker() {}

    private static String argOrEnv(String[] args, String flag, String env, String fallback) {
        for (int i = 0; i < args.length - 1; i++) {
            if (flag.equals(args[i])) {
                return args[i + 1];
            }
        }
        String val = System.getenv(env);
        return (val == null || val.isBlank()) ? fallback : val;
    }

    @SuppressWarnings("unchecked")
    public static void main(String[] args) {
        String server = argOrEnv(args, "--server", "SCHEDAR_SERVER", "http://127.0.0.1:50051");
        String workerKey = argOrEnv(args, "--worker-key", "SCHEDAR_WORKER_KEY", "conformance-java");
        String group = argOrEnv(args, "--group", "SCHEDAR_GROUP", "default");
        String token = argOrEnv(args, "--token", "SCHEDAR_TOKEN", "");

        SchedarWorker worker = SchedarWorker.builder(server, workerKey)
                .group(group)
                .maxSlots(4)
                .authToken(token.isBlank() ? null : token)
                .registerHandler("echo", ctx -> {
                    Map<String, Object> params = ctx.paramsAsMap();
                    String secret = ctx.secret("API_SECRET");
                    if (secret == null) {
                        secret = "";
                    }
                    ctx.logStdout("params=" + params + " trace=" + ctx.traceparent());
                    if (!secret.isEmpty()) {
                        String b64 = Base64.getEncoder()
                                .encodeToString(secret.getBytes(StandardCharsets.UTF_8));
                        ctx.logStdout("raw_secret=" + secret + " b64_secret=" + b64);
                    }
                    ctx.logStdout("echo_trailing_line");
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("echo", params);
                    out.put("traceparent", ctx.traceparent());
                    out.put("secret_len", secret.length());
                    out.put("handler", "echo");
                    return out;
                })
                .registerHandler("progress_cancel", ctx -> {
                    ctx.reportProgress(42, "halfway");
                    ctx.logStdout("waiting for cancel");
                    ctx.awaitCancelled();
                    throw HandlerException.canceled("canceled by test");
                })
                .registerHandler("mr_split", ctx -> {
                    List<SubtaskSpec> specs = List.of(
                            new SubtaskSpec("map_0", Map.of("v", 1), Map.of("handler", "mr_map")),
                            new SubtaskSpec("map_1", Map.of("v", 2), Map.of("handler", "mr_map")),
                            new SubtaskSpec("map_2", Map.of("v", 3), Map.of("handler", "mr_map")));
                    // Duplicate batch_id verifies idempotency.
                    ctx.spawnSubtasks("batch-idempotent", specs);
                    ctx.spawnSubtasks("batch-idempotent", specs);
                    return Map.of("spawned", 3);
                })
                .registerHandler("mr_map", ctx -> {
                    Map<String, Object> params = ctx.paramsAsMap();
                    double v = params.get("v") instanceof Number n ? n.doubleValue() : 0.0;
                    return Map.of("doubled", (long) (v * 2));
                })
                .registerHandler("mr_reduce", ctx -> {
                    Map<String, Object> params = ctx.paramsAsMap();
                    List<Map<String, Object>> results =
                            (List<Map<String, Object>>) params.getOrDefault("subtask_results", List.of());
                    long total = 0;
                    for (Map<String, Object> item : results) {
                        Object outObj = item.get("output");
                        if (outObj instanceof Map<?, ?> outMap
                                && outMap.get("doubled") instanceof Number n) {
                            total += n.longValue();
                        } else if (item.get("doubled") instanceof Number n) {
                            total += n.longValue();
                        }
                    }
                    return Map.of("total", total, "count", results.size());
                })
                .registerHandler("slow_drain", ctx -> {
                    ctx.logStdout("slow_drain_started");
                    ctx.reportProgress(10, "working");
                    Thread.sleep(1200);
                    ctx.logStdout("slow_drain_finished");
                    return Map.of("drained_ok", true);
                })
                .build();

        Thread mainThread = Thread.currentThread();
        AtomicBoolean cleanExit = new AtomicBoolean(false);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            worker.drain();
            try {
                mainThread.join(10_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (cleanExit.get()) {
                Runtime.getRuntime().halt(0);
            }
        }, "schedar-drain-hook"));
        worker.run();
        cleanExit.set(true);
    }
}
