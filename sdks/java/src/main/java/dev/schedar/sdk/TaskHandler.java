package dev.schedar.sdk;

/** Functional handler invoked for matching {@code executor_type: "sdk"} tasks. */
@FunctionalInterface
public interface TaskHandler {
    Object handle(TaskContext ctx) throws Exception;
}
