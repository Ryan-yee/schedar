package dev.schedar.sdk;

import dev.schedar.sdk.proto.WorkerProto;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/** Dependency-free self-test verifying wire codec, secret redaction, config, and log buffer. */
public final class SdkSelfTest {
    private SdkSelfTest() {}

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        // 1. Secret redaction (raw + base64).
        String secret = "super-secret-value-42";
        String b64 = Base64.getEncoder().encodeToString(secret.getBytes(StandardCharsets.UTF_8));
        SecretRedactor redactor = new SecretRedactor(Map.of("API_SECRET", secret));
        String redacted = redactor.redact("raw=" + secret + " b64=" + b64);
        check(!redacted.contains(secret), "raw secret leaked");
        check(!redacted.contains(b64), "base64 secret leaked");
        check(redacted.contains(SecretRedactor.PLACEHOLDER), "placeholder missing");

        // 2. WorkerConfig validation (including mTLS pair check).
        WorkerConfig valid = new WorkerConfig(
                "http://127.0.0.1:50051",
                "java-w1",
                "default",
                List.of("jvm"),
                4,
                null,
                null,
                Duration.ofSeconds(10),
                Duration.ofSeconds(5),
                4096);
        valid.validate();

        boolean threw = false;
        try {
            new WorkerConfig(
                            "http://127.0.0.1:50051",
                            "java-w1",
                            "default",
                            List.of(),
                            4,
                            null,
                            new TlsConfig(null, "/tmp/cert.pem", null, null),
                            null,
                            null,
                            4096)
                    .validate();
        } catch (IllegalArgumentException expected) {
            threw = true;
        }
        check(threw, "expected mTLS validation failure");

        // 3. LogBuffer redaction and flushing.
        List<WorkerProto.LogBatch> batches = new ArrayList<>();
        LogBuffer buf = new LogBuffer("att-1", redactor, 4096, batches::add);
        buf.write(WorkerProto.LOG_STREAM_STDOUT, "hello " + secret);
        buf.flush();
        check(batches.size() == 1 && batches.get(0).chunks.size() == 1, "expected 1 flushed chunk");
        String logText = new String(batches.get(0).chunks.get(0).data, StandardCharsets.UTF_8);
        check(!logText.contains(secret) && logText.contains(SecretRedactor.PLACEHOLDER), "log not redacted");

        // 4. Proto wire roundtrip for DispatchTask including map<string,string> resolved_secrets.
        WorkerProto.DispatchTask task = new WorkerProto.DispatchTask();
        task.taskInstanceId = "ti-1";
        task.attemptId = "att-1";
        task.executorType = WorkerProto.EXECUTOR_TYPE_SDK;
        task.executorConfigJson = "{\"handler\":\"echo\"}";
        task.paramsJson = "{\"k\":1}";
        task.resolvedSecrets.put("API_SECRET", secret);
        WorkerProto.SchedulerMessage sm = new WorkerProto.SchedulerMessage();
        sm.messageId = "msg-1";
        sm.dispatchTask = task;
        WorkerProto.SchedulerMessage decoded = WorkerProto.SchedulerMessage.parseFrom(sm.toByteArray());
        check(decoded.dispatchTask != null, "dispatchTask missing");
        check(secret.equals(decoded.dispatchTask.resolvedSecrets.get("API_SECRET")), "secret mismatch");
        check(decoded.dispatchTask.executorType == WorkerProto.EXECUTOR_TYPE_SDK, "executor mismatch");

        System.out.println("Java SDK self-tests passed (4/4)");
    }
}
