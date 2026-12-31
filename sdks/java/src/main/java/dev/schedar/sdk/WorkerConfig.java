package dev.schedar.sdk;

import java.time.Duration;
import java.util.List;

/** Immutable configuration for a {@link SchedarWorker}. */
public final class WorkerConfig {
    public static final String PROTOCOL_VERSION = "1.0";
    public static final String SDK_VERSION = "0.4.0";
    public static final String DEFAULT_WORKER_GROUP = "default";
    public static final int DEFAULT_MAX_SLOTS = 8;
    public static final int DEFAULT_MAX_LOG_BYTES_PER_ATTEMPT = 10 * 1024 * 1024;
    public static final Duration DEFAULT_SHUTDOWN_GRACE_PERIOD = Duration.ofSeconds(30);
    public static final Duration DEFAULT_CANCEL_GRACE_PERIOD = Duration.ofSeconds(10);

    private final String serverAddr;
    private final String workerKey;
    private final String workerGroup;
    private final List<String> tags;
    private final int maxSlots;
    private final String authToken;
    private final TlsConfig tls;
    private final Duration shutdownGracePeriod;
    private final Duration cancelGracePeriod;
    private final int maxLogBytesPerAttempt;

    public WorkerConfig(
            String serverAddr,
            String workerKey,
            String workerGroup,
            List<String> tags,
            int maxSlots,
            String authToken,
            TlsConfig tls,
            Duration shutdownGracePeriod,
            Duration cancelGracePeriod,
            int maxLogBytesPerAttempt) {
        this.serverAddr = serverAddr;
        this.workerKey = workerKey;
        this.workerGroup = (workerGroup == null || workerGroup.isBlank()) ? DEFAULT_WORKER_GROUP : workerGroup;
        this.tags = tags == null ? List.of() : List.copyOf(tags);
        this.maxSlots = maxSlots <= 0 ? DEFAULT_MAX_SLOTS : maxSlots;
        this.authToken = authToken;
        this.tls = tls;
        this.shutdownGracePeriod = shutdownGracePeriod == null || shutdownGracePeriod.isNegative()
                || shutdownGracePeriod.isZero()
                        ? DEFAULT_SHUTDOWN_GRACE_PERIOD
                        : shutdownGracePeriod;
        this.cancelGracePeriod = cancelGracePeriod == null || cancelGracePeriod.isNegative()
                || cancelGracePeriod.isZero()
                        ? DEFAULT_CANCEL_GRACE_PERIOD
                        : cancelGracePeriod;
        this.maxLogBytesPerAttempt = maxLogBytesPerAttempt <= 0 ? DEFAULT_MAX_LOG_BYTES_PER_ATTEMPT
                : maxLogBytesPerAttempt;
    }

    public void validate() {
        if (serverAddr == null || serverAddr.isBlank()) {
            throw new IllegalArgumentException("serverAddr must not be empty");
        }
        if (workerKey == null || workerKey.isBlank()) {
            throw new IllegalArgumentException("workerKey must not be empty");
        }
        if (tls != null) {
            tls.validate();
        }
    }

    public String serverAddr() {
        return serverAddr;
    }

    public String workerKey() {
        return workerKey;
    }

    public String workerGroup() {
        return workerGroup;
    }

    public List<String> tags() {
        return tags;
    }

    public int maxSlots() {
        return maxSlots;
    }

    public String authToken() {
        return authToken;
    }

    public TlsConfig tls() {
        return tls;
    }

    public Duration shutdownGracePeriod() {
        return shutdownGracePeriod;
    }

    public Duration cancelGracePeriod() {
        return cancelGracePeriod;
    }

    public int maxLogBytesPerAttempt() {
        return maxLogBytesPerAttempt;
    }
}
