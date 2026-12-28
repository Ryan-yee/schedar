#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "schedar/json.hpp"
#include "schedar/log_buffer.hpp"
#include "schedar/types.hpp"

namespace schedar {

struct TaskMetadata {
    std::string task_instance_id;
    std::string execution_id;
    std::string attempt_id;
    uint32_t attempt_no{1};
    std::string namespace_name;
    std::string node_key;
    int32_t task_role{0};
    uint32_t shard_index{0};
    uint32_t shard_total{1};
    std::string idempotency_key;
    std::string params_json;
    std::string executor_config_json;
    std::unordered_map<std::string, std::string> resolved_secrets;
    int64_t timeout_ms{0};
    std::string traceparent;
};

struct CancelSignal {
    std::atomic<bool> cancelled{false};
    std::mutex mu;
    std::condition_variable cv;

    void cancel() {
        cancelled.store(true);
        cv.notify_all();
    }

    void wait() {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return cancelled.load(); });
    }

    bool wait_for(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mu);
        return cv.wait_for(lock, timeout, [&] { return cancelled.load(); });
    }
};

class TaskContext {
  public:
    using ProgressFn = std::function<void(uint32_t, const std::string&)>;
    using SpawnFn = std::function<std::vector<std::string>(const std::string&, const std::vector<SubtaskSpec>&)>;

    TaskContext(TaskMetadata meta,
                LogBuffer& logs,
                CancelSignal& cancel_signal,
                ProgressFn progress_fn,
                SpawnFn spawn_fn)
        : meta_(std::move(meta)),
          logs_(logs),
          cancel_(cancel_signal),
          progress_fn_(std::move(progress_fn)),
          spawn_fn_(std::move(spawn_fn)) {}

    const std::string& task_instance_id() const { return meta_.task_instance_id; }
    const std::string& execution_id() const { return meta_.execution_id; }
    const std::string& attempt_id() const { return meta_.attempt_id; }
    uint32_t attempt_no() const { return meta_.attempt_no; }
    const std::string& namespace_name() const { return meta_.namespace_name; }
    const std::string& node_key() const { return meta_.node_key; }
    int32_t task_role() const { return meta_.task_role; }
    uint32_t shard_index() const { return meta_.shard_index; }
    uint32_t shard_total() const { return meta_.shard_total; }
    const std::string& idempotency_key() const { return meta_.idempotency_key; }
    const std::string& traceparent() const { return meta_.traceparent; }
    int64_t timeout_ms() const { return meta_.timeout_ms; }
    const std::string& params_raw() const { return meta_.params_json; }

    json::Value params_json() const {
        return meta_.params_json.empty() ? json::Value(json::Object{}) : json::parse(meta_.params_json);
    }

    json::Value config_json() const {
        if (meta_.executor_config_json.empty()) {
            return json::Value(json::Object{});
        }
        auto full = json::parse(meta_.executor_config_json);
        if (const auto* cfg = full.get("config")) {
            return *cfg;
        }
        return json::Value(json::Object{});
    }

    std::optional<std::string> secret(const std::string& name) const {
        auto it = meta_.resolved_secrets.find(name);
        if (it == meta_.resolved_secrets.end()) {
            return std::nullopt;
        }
        return it->second;
    }

    const std::unordered_map<std::string, std::string>& secrets() const {
        return meta_.resolved_secrets;
    }

    void log_stdout(const std::string& line) { logs_.write(LogStreamKind::Stdout, line); }
    void log_stderr(const std::string& line) { logs_.write(LogStreamKind::Stderr, line); }
    void log_system(const std::string& line) { logs_.write(LogStreamKind::System, line); }

    void report_progress(uint32_t percent, const std::string& message = "") {
        if (progress_fn_) {
            progress_fn_(percent > 100 ? 100 : percent, message);
        }
    }

    bool is_cancelled() const { return cancel_.cancelled.load(); }
    void wait_cancelled() { cancel_.wait(); }
    bool wait_cancelled_for(std::chrono::milliseconds timeout) { return cancel_.wait_for(timeout); }

    std::vector<std::string> spawn_subtasks(const std::string& batch_id,
                                            const std::vector<SubtaskSpec>& specs) {
        if (!spawn_fn_) {
            throw HandlerError("SPAWN_UNAVAILABLE", "spawn_subtasks is not available");
        }
        return spawn_fn_(batch_id, specs);
    }

  private:
    TaskMetadata meta_;
    LogBuffer& logs_;
    CancelSignal& cancel_;
    ProgressFn progress_fn_;
    SpawnFn spawn_fn_;
};

}  // namespace schedar
