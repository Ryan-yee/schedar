package dev.schedar.sdk;

/** Specification for a dynamically spawned MapReduce subtask. */
public record SubtaskSpec(String nodeKey, Object params, Object executorConfig, int priority) {
    public SubtaskSpec(String nodeKey, Object params, Object executorConfig) {
        this(nodeKey, params, executorConfig, 0);
    }

    public SubtaskSpec(String nodeKey, Object params) {
        this(nodeKey, params, null, 0);
    }
}
