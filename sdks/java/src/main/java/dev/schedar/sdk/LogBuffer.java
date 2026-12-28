package dev.schedar.sdk;

import dev.schedar.sdk.proto.WorkerProto;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** Thread-safe secret-redacting log buffer with bounded per-attempt byte caps. */
final class LogBuffer {
    private static final int CHUNK_MAX_BYTES = 32 * 1024;
    private static final int BATCH_MAX_ITEMS = 16;

    private final String attemptId;
    private final SecretRedactor redactor;
    private final int maxBytes;
    private final Consumer<WorkerProto.LogBatch> sender;

    private long seq;
    private int totalBytes;
    private boolean truncated;
    private List<WorkerProto.LogChunk> pending = new ArrayList<>();
    private long stdoutBytes;
    private long stderrBytes;
    private long droppedChunks;

    LogBuffer(
            String attemptId,
            SecretRedactor redactor,
            int maxBytes,
            Consumer<WorkerProto.LogBatch> sender) {
        this.attemptId = attemptId;
        this.redactor = redactor;
        this.maxBytes = maxBytes;
        this.sender = sender;
    }

    void write(int stream, String line) {
        String normalized = line.endsWith("\n") ? line : line + "\n";
        byte[] data = redactor.redact(normalized).getBytes(StandardCharsets.UTF_8);

        WorkerProto.LogBatch batchToSend = null;
        synchronized (this) {
            if (stream == WorkerProto.LOG_STREAM_STDOUT) {
                stdoutBytes += data.length;
            } else if (stream == WorkerProto.LOG_STREAM_STDERR) {
                stderrBytes += data.length;
            }

            if (totalBytes + data.length > maxBytes) {
                if (!truncated) {
                    truncated = true;
                    seq++;
                    WorkerProto.LogChunk notice = new WorkerProto.LogChunk();
                    notice.seq = seq;
                    notice.stream = WorkerProto.LOG_STREAM_SYSTEM;
                    notice.timestampMs = System.currentTimeMillis();
                    notice.data = "[schedar] log truncated at per-attempt byte limit\n"
                            .getBytes(StandardCharsets.UTF_8);
                    pending.add(notice);
                }
                droppedChunks++;
                if (pending.size() >= BATCH_MAX_ITEMS) {
                    batchToSend = drainLocked();
                }
            } else {
                totalBytes += data.length;
                int offset = 0;
                while (offset < data.length) {
                    int n = Math.min(CHUNK_MAX_BYTES, data.length - offset);
                    byte[] slice = new byte[n];
                    System.arraycopy(data, offset, slice, 0, n);
                    seq++;
                    WorkerProto.LogChunk chunk = new WorkerProto.LogChunk();
                    chunk.seq = seq;
                    chunk.stream = stream;
                    chunk.timestampMs = System.currentTimeMillis();
                    chunk.data = slice;
                    pending.add(chunk);
                    offset += n;
                }
                if (pending.size() >= BATCH_MAX_ITEMS) {
                    batchToSend = drainLocked();
                }
            }
        }
        if (batchToSend != null) {
            sender.accept(batchToSend);
        }
    }

    void flush() {
        WorkerProto.LogBatch batchToSend;
        synchronized (this) {
            if (pending.isEmpty()) {
                return;
            }
            batchToSend = drainLocked();
        }
        sender.accept(batchToSend);
    }

    private WorkerProto.LogBatch drainLocked() {
        WorkerProto.LogBatch batch = new WorkerProto.LogBatch();
        batch.attemptId = attemptId;
        batch.seqStart = pending.get(0).seq;
        batch.chunks = pending;
        pending = new ArrayList<>();
        return batch;
    }

    synchronized long stdoutBytes() {
        return stdoutBytes;
    }

    synchronized long stderrBytes() {
        return stderrBytes;
    }

    synchronized long droppedChunks() {
        return droppedChunks;
    }
}
