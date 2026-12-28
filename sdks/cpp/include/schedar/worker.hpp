#pragma once

#include <atomic>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "schedar/config.hpp"
#include "schedar/context.hpp"

namespace schedar {

using HandlerFn = std::function<json::Value(TaskContext&)>;

struct SpawnAckResult {
    bool accepted{false};
    std::string error_message;
    std::vector<std::string> created_ids;
};

class Worker {
  public:
    explicit Worker(WorkerConfig config);
    ~Worker();

    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    void register_handler(const std::string& name, HandlerFn handler);
    void run();
    void drain();

  private:
    std::vector<std::string> capabilities() const;
    std::vector<std::string> active_attempt_ids() const;
    std::size_t active_count() const;

    WorkerConfig config_;
    std::string hostname_;

    mutable std::mutex mu_;
    std::unordered_map<std::string, HandlerFn> handlers_;
    std::unordered_map<std::string, std::shared_ptr<CancelSignal>> active_;
    std::unordered_map<std::string, std::shared_ptr<std::promise<SpawnAckResult>>> pending_spawns_;
    std::atomic<bool> draining_{false};
};

}  // namespace schedar
