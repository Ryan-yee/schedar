package dev.schedar.sdk.proto;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Wire-compatible protobuf messages matching {@code proto/schedar/worker/v1/worker.proto}.
 *
 * <p>Uses {@link CodedInputStream} and {@link CodedOutputStream} directly so the SDK stays
 * compatible across protobuf-java 3.x and 4.x without protoc gencode version skew.
 */
public final class WorkerProto {
    private WorkerProto() {}

    // ExecutorType
    public static final int EXECUTOR_TYPE_UNSPECIFIED = 0;
    public static final int EXECUTOR_TYPE_SHELL = 1;
    public static final int EXECUTOR_TYPE_HTTP = 2;
    public static final int EXECUTOR_TYPE_GRPC = 3;
    public static final int EXECUTOR_TYPE_DOCKER = 4;
    public static final int EXECUTOR_TYPE_K8S_JOB = 5;
    public static final int EXECUTOR_TYPE_SDK = 6;

    // TaskTerminalStatus
    public static final int TASK_TERMINAL_STATUS_UNSPECIFIED = 0;
    public static final int TASK_TERMINAL_STATUS_SUCCEEDED = 1;
    public static final int TASK_TERMINAL_STATUS_FAILED = 2;
    public static final int TASK_TERMINAL_STATUS_CANCELED = 3;
    public static final int TASK_TERMINAL_STATUS_TIMED_OUT = 4;

    // DispatchRejectReason
    public static final int DISPATCH_REJECT_REASON_UNSPECIFIED = 0;
    public static final int DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS = 1;
    public static final int DISPATCH_REJECT_REASON_DRAINING = 2;
    public static final int DISPATCH_REJECT_REASON_UNSUPPORTED_EXECUTOR = 3;
    public static final int DISPATCH_REJECT_REASON_DUPLICATE_ATTEMPT = 4;
    public static final int DISPATCH_REJECT_REASON_INTERNAL_ERROR = 5;

    // LogStream
    public static final int LOG_STREAM_UNSPECIFIED = 0;
    public static final int LOG_STREAM_STDOUT = 1;
    public static final int LOG_STREAM_STDERR = 2;
    public static final int LOG_STREAM_SYSTEM = 3;

    private static void writeSubMessage(CodedOutputStream out, int fieldNo, byte[] nested)
            throws IOException {
        out.writeTag(fieldNo, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        out.writeUInt32NoTag(nested.length);
        out.writeRawBytes(nested);
    }

    private static byte[] encode(WriterFn fn) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        CodedOutputStream cos = CodedOutputStream.newInstance(bos);
        fn.write(cos);
        cos.flush();
        return bos.toByteArray();
    }

    @FunctionalInterface
    private interface WriterFn {
        void write(CodedOutputStream out) throws IOException;
    }

    private static String readSubString(CodedInputStream in) throws IOException {
        return in.readStringRequireUtf8();
    }

    private static byte[] readSubBytes(CodedInputStream in) throws IOException {
        return in.readByteArray();
    }

    private static void writeStringIfNonEmpty(CodedOutputStream out, int fieldNo, String val)
            throws IOException {
        if (val != null && !val.isEmpty()) {
            out.writeString(fieldNo, val);
        }
    }

    private static void writeMapEntry(CodedOutputStream out, int fieldNo, String k, String v)
            throws IOException {
        byte[] entry = encode(eo -> {
            writeStringIfNonEmpty(eo, 1, k);
            writeStringIfNonEmpty(eo, 2, v);
        });
        writeSubMessage(out, fieldNo, entry);
    }

    private static void readMapEntry(byte[] data, Map<String, String> target) throws IOException {
        CodedInputStream in = CodedInputStream.newInstance(data);
        String k = "";
        String v = "";
        int tag;
        while ((tag = in.readTag()) != 0) {
            int field = WireFormat.getTagFieldNumber(tag);
            switch (field) {
                case 1 -> k = readSubString(in);
                case 2 -> v = readSubString(in);
                default -> in.skipField(tag);
            }
        }
        target.put(k, v);
    }

    public static final class RegisterRequest {
        public String protocolVersion = "";
        public String workerKey = "";
        public String workerGroup = "";
        public String hostname = "";
        public String ipAddr = "";
        public String version = "";
        public List<String> tags = new ArrayList<>();
        public List<Integer> executors = new ArrayList<>();
        public List<String> capabilities = new ArrayList<>();
        public int maxSlots;
        public int usedSlots;
        public List<String> activeAttemptIds = new ArrayList<>();

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, protocolVersion);
                writeStringIfNonEmpty(out, 2, workerKey);
                writeStringIfNonEmpty(out, 3, workerGroup);
                writeStringIfNonEmpty(out, 4, hostname);
                writeStringIfNonEmpty(out, 5, ipAddr);
                writeStringIfNonEmpty(out, 6, version);
                for (String t : tags) out.writeString(7, t);
                for (int e : executors) out.writeEnum(8, e);
                for (String c : capabilities) out.writeString(9, c);
                if (maxSlots != 0) out.writeUInt32(10, maxSlots);
                if (usedSlots != 0) out.writeUInt32(11, usedSlots);
                for (String a : activeAttemptIds) out.writeString(12, a);
            });
        }
    }

    public static final class RegisterAck {
        public boolean accepted;
        public String rejectReason = "";
        public String workerId = "";
        public String schedulerId = "";
        public int heartbeatIntervalMs;
        public int leaseTtlMs;
        public List<String> revokeAttemptIds = new ArrayList<>();

        public static RegisterAck parseFrom(byte[] data) throws IOException {
            RegisterAck m = new RegisterAck();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.accepted = in.readBool();
                    case 2 -> m.rejectReason = readSubString(in);
                    case 3 -> m.workerId = readSubString(in);
                    case 4 -> m.schedulerId = readSubString(in);
                    case 5 -> m.heartbeatIntervalMs = in.readUInt32();
                    case 6 -> m.leaseTtlMs = in.readUInt32();
                    case 7 -> m.revokeAttemptIds.add(readSubString(in));
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class Heartbeat {
        public int usedSlots;
        public int maxSlots;
        public List<String> activeAttemptIds = new ArrayList<>();

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                if (usedSlots != 0) out.writeUInt32(1, usedSlots);
                if (maxSlots != 0) out.writeUInt32(2, maxSlots);
                for (String a : activeAttemptIds) out.writeString(3, a);
            });
        }
    }

    public static final class HeartbeatAck {
        public long serverTimeMs;
        public List<String> revokeAttemptIds = new ArrayList<>();

        public static HeartbeatAck parseFrom(byte[] data) throws IOException {
            HeartbeatAck m = new HeartbeatAck();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.serverTimeMs = in.readInt64();
                    case 2 -> m.revokeAttemptIds.add(readSubString(in));
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class DrainRequest {
        public String reason = "";

        public DrainRequest(String reason) {
            this.reason = reason == null ? "" : reason;
        }

        public byte[] toByteArray() throws IOException {
            return encode(out -> writeStringIfNonEmpty(out, 1, reason));
        }
    }

    public static final class DrainAck {
        public boolean accepted;

        public static DrainAck parseFrom(byte[] data) throws IOException {
            DrainAck m = new DrainAck();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                if (WireFormat.getTagFieldNumber(tag) == 1) {
                    m.accepted = in.readBool();
                } else {
                    in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class GoAway {
        public String reason = "";
        public int reconnectDelayMs;

        public static GoAway parseFrom(byte[] data) throws IOException {
            GoAway m = new GoAway();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.reason = readSubString(in);
                    case 2 -> m.reconnectDelayMs = in.readUInt32();
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class DispatchTask {
        public String taskInstanceId = "";
        public String executionId = "";
        public String attemptId = "";
        public int attemptNo;
        public String namespace = "";
        public String nodeKey = "";
        public int taskRole;
        public int shardIndex;
        public int shardTotal;
        public int executorType;
        public String executorConfigJson = "";
        public String paramsJson = "";
        public Map<String, String> resolvedSecrets = new LinkedHashMap<>();
        public long timeoutMs;
        public String traceparent = "";
        public String idempotencyKey = "";

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, taskInstanceId);
                writeStringIfNonEmpty(out, 2, executionId);
                writeStringIfNonEmpty(out, 3, attemptId);
                if (attemptNo != 0) out.writeUInt32(4, attemptNo);
                writeStringIfNonEmpty(out, 5, namespace);
                writeStringIfNonEmpty(out, 6, nodeKey);
                if (taskRole != 0) out.writeEnum(7, taskRole);
                if (shardIndex != 0) out.writeUInt32(8, shardIndex);
                if (shardTotal != 0) out.writeUInt32(9, shardTotal);
                if (executorType != 0) out.writeEnum(10, executorType);
                writeStringIfNonEmpty(out, 11, executorConfigJson);
                writeStringIfNonEmpty(out, 12, paramsJson);
                for (Map.Entry<String, String> e : resolvedSecrets.entrySet()) {
                    writeMapEntry(out, 13, e.getKey(), e.getValue());
                }
                if (timeoutMs != 0) out.writeInt64(14, timeoutMs);
                writeStringIfNonEmpty(out, 15, traceparent);
                writeStringIfNonEmpty(out, 16, idempotencyKey);
            });
        }

        public static DispatchTask parseFrom(byte[] data) throws IOException {
            DispatchTask m = new DispatchTask();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.taskInstanceId = readSubString(in);
                    case 2 -> m.executionId = readSubString(in);
                    case 3 -> m.attemptId = readSubString(in);
                    case 4 -> m.attemptNo = in.readUInt32();
                    case 5 -> m.namespace = readSubString(in);
                    case 6 -> m.nodeKey = readSubString(in);
                    case 7 -> m.taskRole = in.readEnum();
                    case 8 -> m.shardIndex = in.readUInt32();
                    case 9 -> m.shardTotal = in.readUInt32();
                    case 10 -> m.executorType = in.readEnum();
                    case 11 -> m.executorConfigJson = readSubString(in);
                    case 12 -> m.paramsJson = readSubString(in);
                    case 13 -> readMapEntry(readSubBytes(in), m.resolvedSecrets);
                    case 14 -> m.timeoutMs = in.readInt64();
                    case 15 -> m.traceparent = readSubString(in);
                    case 16 -> m.idempotencyKey = readSubString(in);
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class DispatchAck {
        public String attemptId = "";
        public String taskInstanceId = "";
        public boolean accepted;
        public int reason;
        public String detail = "";

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, attemptId);
                writeStringIfNonEmpty(out, 2, taskInstanceId);
                if (accepted) out.writeBool(3, true);
                if (reason != 0) out.writeEnum(4, reason);
                writeStringIfNonEmpty(out, 5, detail);
            });
        }
    }

    public static final class TaskStarted {
        public String attemptId = "";
        public String taskInstanceId = "";
        public long startedAtMs;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, attemptId);
                writeStringIfNonEmpty(out, 2, taskInstanceId);
                if (startedAtMs != 0) out.writeInt64(3, startedAtMs);
            });
        }
    }

    public static final class TaskProgress {
        public String attemptId = "";
        public String taskInstanceId = "";
        public int percent;
        public String message = "";

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, attemptId);
                writeStringIfNonEmpty(out, 2, taskInstanceId);
                if (percent != 0) out.writeUInt32(3, percent);
                writeStringIfNonEmpty(out, 4, message);
            });
        }
    }

    public static final class TaskExecutionMetrics {
        public long durationMs;
        public long stdoutBytes;
        public long stderrBytes;
        public long droppedLogChunks;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                if (durationMs != 0) out.writeInt64(1, durationMs);
                if (stdoutBytes != 0) out.writeUInt64(2, stdoutBytes);
                if (stderrBytes != 0) out.writeUInt64(3, stderrBytes);
                if (droppedLogChunks != 0) out.writeUInt64(4, droppedLogChunks);
            });
        }
    }

    public static final class TaskCompleted {
        public String attemptId = "";
        public String taskInstanceId = "";
        public int status;
        public Integer exitCode;
        public String errorCode = "";
        public String errorMessage = "";
        public String outputJson = "";
        public long finishedAtMs;
        public TaskExecutionMetrics metrics;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, attemptId);
                writeStringIfNonEmpty(out, 2, taskInstanceId);
                if (status != 0) out.writeEnum(3, status);
                // optional int32 exit_code must be written whenever present, even if 0.
                if (exitCode != null) out.writeInt32(4, exitCode);
                writeStringIfNonEmpty(out, 5, errorCode);
                writeStringIfNonEmpty(out, 6, errorMessage);
                writeStringIfNonEmpty(out, 7, outputJson);
                if (finishedAtMs != 0) out.writeInt64(8, finishedAtMs);
                if (metrics != null) writeSubMessage(out, 9, metrics.toByteArray());
            });
        }
    }

    public static final class CancelTask {
        public String attemptId = "";
        public String taskInstanceId = "";
        public int reason;
        public int gracePeriodMs;

        public static CancelTask parseFrom(byte[] data) throws IOException {
            CancelTask m = new CancelTask();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.attemptId = readSubString(in);
                    case 2 -> m.taskInstanceId = readSubString(in);
                    case 3 -> m.reason = in.readEnum();
                    case 4 -> m.gracePeriodMs = in.readUInt32();
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class LogChunk {
        public long seq;
        public int stream;
        public long timestampMs;
        public byte[] data = new byte[0];

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                if (seq != 0) out.writeInt64(1, seq);
                if (stream != 0) out.writeEnum(2, stream);
                if (timestampMs != 0) out.writeInt64(3, timestampMs);
                if (data != null && data.length > 0) out.writeByteArray(4, data);
            });
        }
    }

    public static final class LogBatch {
        public String attemptId = "";
        public long seqStart;
        public List<LogChunk> chunks = new ArrayList<>();

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, attemptId);
                if (seqStart != 0) out.writeInt64(2, seqStart);
                for (LogChunk chunk : chunks) {
                    writeSubMessage(out, 3, chunk.toByteArray());
                }
            });
        }
    }

    public static final class LogAck {
        public String attemptId = "";
        public long ackedSeq;

        public static LogAck parseFrom(byte[] data) throws IOException {
            LogAck m = new LogAck();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.attemptId = readSubString(in);
                    case 2 -> m.ackedSeq = in.readInt64();
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class SubtaskSpecMsg {
        public String nodeKey = "";
        public String paramsJson = "";
        public String executorConfigJson = "";
        public int priority;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, nodeKey);
                writeStringIfNonEmpty(out, 2, paramsJson);
                writeStringIfNonEmpty(out, 3, executorConfigJson);
                if (priority != 0) out.writeInt32(4, priority);
            });
        }
    }

    public static final class SpawnSubtasks {
        public String parentTaskInstanceId = "";
        public String parentAttemptId = "";
        public String batchId = "";
        public List<SubtaskSpecMsg> subtasks = new ArrayList<>();

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, parentTaskInstanceId);
                writeStringIfNonEmpty(out, 2, parentAttemptId);
                writeStringIfNonEmpty(out, 3, batchId);
                for (SubtaskSpecMsg spec : subtasks) {
                    writeSubMessage(out, 4, spec.toByteArray());
                }
            });
        }
    }

    public static final class SpawnSubtasksAck {
        public String batchId = "";
        public boolean accepted;
        public String errorMessage = "";
        public List<String> createdTaskInstanceIds = new ArrayList<>();

        public static SpawnSubtasksAck parseFrom(byte[] data) throws IOException {
            SpawnSubtasksAck m = new SpawnSubtasksAck();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.batchId = readSubString(in);
                    case 2 -> m.accepted = in.readBool();
                    case 3 -> m.errorMessage = readSubString(in);
                    case 4 -> m.createdTaskInstanceIds.add(readSubString(in));
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class WorkerMessage {
        public String messageId = "";
        public long timestampMs;
        public RegisterRequest register;
        public Heartbeat heartbeat;
        public DispatchAck dispatchAck;
        public TaskStarted taskStarted;
        public TaskProgress taskProgress;
        public LogBatch logBatch;
        public TaskCompleted taskCompleted;
        public SpawnSubtasks spawnSubtasks;
        public DrainRequest drain;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, messageId);
                if (timestampMs != 0) out.writeInt64(2, timestampMs);
                if (register != null) writeSubMessage(out, 10, register.toByteArray());
                if (heartbeat != null) writeSubMessage(out, 11, heartbeat.toByteArray());
                if (dispatchAck != null) writeSubMessage(out, 12, dispatchAck.toByteArray());
                if (taskStarted != null) writeSubMessage(out, 13, taskStarted.toByteArray());
                if (taskProgress != null) writeSubMessage(out, 14, taskProgress.toByteArray());
                if (logBatch != null) writeSubMessage(out, 15, logBatch.toByteArray());
                if (taskCompleted != null) writeSubMessage(out, 16, taskCompleted.toByteArray());
                if (spawnSubtasks != null) writeSubMessage(out, 17, spawnSubtasks.toByteArray());
                if (drain != null) writeSubMessage(out, 18, drain.toByteArray());
            });
        }

        public static WorkerMessage parseFrom(InputStream stream) throws IOException {
            return parseFrom(stream.readAllBytes());
        }

        public static WorkerMessage parseFrom(byte[] data) throws IOException {
            WorkerMessage m = new WorkerMessage();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.messageId = readSubString(in);
                    case 2 -> m.timestampMs = in.readInt64();
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static final class SchedulerMessage {
        public String messageId = "";
        public long timestampMs;
        public RegisterAck registerAck;
        public HeartbeatAck heartbeatAck;
        public DispatchTask dispatchTask;
        public CancelTask cancelTask;
        public SpawnSubtasksAck spawnSubtasksAck;
        public LogAck logAck;
        public DrainAck drainAck;
        public GoAway goAway;

        public byte[] toByteArray() throws IOException {
            return encode(out -> {
                writeStringIfNonEmpty(out, 1, messageId);
                if (timestampMs != 0) out.writeInt64(2, timestampMs);
                if (dispatchTask != null) writeSubMessage(out, 12, dispatchTask.toByteArray());
            });
        }

        public static SchedulerMessage parseFrom(InputStream stream) throws IOException {
            return parseFrom(stream.readAllBytes());
        }

        public static SchedulerMessage parseFrom(byte[] data) throws IOException {
            SchedulerMessage m = new SchedulerMessage();
            CodedInputStream in = CodedInputStream.newInstance(data);
            int tag;
            while ((tag = in.readTag()) != 0) {
                switch (WireFormat.getTagFieldNumber(tag)) {
                    case 1 -> m.messageId = readSubString(in);
                    case 2 -> m.timestampMs = in.readInt64();
                    case 10 -> m.registerAck = RegisterAck.parseFrom(readSubBytes(in));
                    case 11 -> m.heartbeatAck = HeartbeatAck.parseFrom(readSubBytes(in));
                    case 12 -> m.dispatchTask = DispatchTask.parseFrom(readSubBytes(in));
                    case 13 -> m.cancelTask = CancelTask.parseFrom(readSubBytes(in));
                    case 14 -> m.spawnSubtasksAck = SpawnSubtasksAck.parseFrom(readSubBytes(in));
                    case 15 -> m.logAck = LogAck.parseFrom(readSubBytes(in));
                    case 16 -> m.drainAck = DrainAck.parseFrom(readSubBytes(in));
                    case 17 -> m.goAway = GoAway.parseFrom(readSubBytes(in));
                    default -> in.skipField(tag);
                }
            }
            return m;
        }
    }

    public static List<String> unmodifiableOrEmpty(List<String> list) {
        return list == null ? Collections.emptyList() : Collections.unmodifiableList(list);
    }
}
