#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

#include "schedar/redactor.hpp"

namespace schedar {

enum class LogStreamKind {
    Stdout = 1,
    Stderr = 2,
    System = 3,
};

struct LogChunkData {
    int64_t seq{0};
    LogStreamKind stream{LogStreamKind::Stdout};
    int64_t timestamp_ms{0};
    std::string data;
};

class LogBuffer {
  public:
    static constexpr std::size_t kChunkMaxBytes = 32 * 1024;
    static constexpr std::size_t kBatchMaxItems = 16;

    using FlushFn = std::function<void(const std::string&, int64_t, const std::vector<LogChunkData>&)>;

    LogBuffer(std::string attempt_id,
              const SecretRedactor& redactor,
              std::size_t max_bytes,
              FlushFn flush_fn)
        : attempt_id_(std::move(attempt_id)),
          redactor_(redactor),
          max_bytes_(max_bytes),
          flush_fn_(std::move(flush_fn)) {}

    void write(LogStreamKind stream, const std::string& line) {
        std::string normalized = line;
        if (normalized.empty() || normalized.back() != '\n') {
            normalized.push_back('\n');
        }
        const std::string redacted = redactor_.redact(normalized);
        std::vector<LogChunkData> to_flush;
        int64_t seq_start = 0;

        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stream == LogStreamKind::Stdout) {
                stdout_bytes_ += redacted.size();
            } else if (stream == LogStreamKind::Stderr) {
                stderr_bytes_ += redacted.size();
            }

            if (total_bytes_ + redacted.size() > max_bytes_) {
                if (!truncated_) {
                    truncated_ = true;
                    ++seq_;
                    pending_.push_back(LogChunkData{
                        seq_,
                        LogStreamKind::System,
                        now_ms(),
                        "[schedar] log truncated at per-attempt byte limit\n",
                    });
                }
                ++dropped_chunks_;
            } else {
                total_bytes_ += redacted.size();
                std::size_t offset = 0;
                while (offset < redacted.size()) {
                    const std::size_t n = std::min(kChunkMaxBytes, redacted.size() - offset);
                    ++seq_;
                    pending_.push_back(LogChunkData{
                        seq_,
                        stream,
                        now_ms(),
                        redacted.substr(offset, n),
                    });
                    offset += n;
                }
            }
            if (pending_.size() >= kBatchMaxItems) {
                seq_start = pending_.front().seq;
                to_flush.swap(pending_);
            }
        }

        if (!to_flush.empty() && flush_fn_) {
            flush_fn_(attempt_id_, seq_start, to_flush);
        }
    }

    void flush() {
        std::vector<LogChunkData> to_flush;
        int64_t seq_start = 0;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (pending_.empty()) {
                return;
            }
            seq_start = pending_.front().seq;
            to_flush.swap(pending_);
        }
        if (flush_fn_) {
            flush_fn_(attempt_id_, seq_start, to_flush);
        }
    }

    uint64_t stdout_bytes() const {
        std::lock_guard<std::mutex> lock(mu_);
        return stdout_bytes_;
    }

    uint64_t stderr_bytes() const {
        std::lock_guard<std::mutex> lock(mu_);
        return stderr_bytes_;
    }

    uint64_t dropped_chunks() const {
        std::lock_guard<std::mutex> lock(mu_);
        return dropped_chunks_;
    }

  private:
    static int64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    }

    std::string attempt_id_;
    const SecretRedactor& redactor_;
    std::size_t max_bytes_;
    FlushFn flush_fn_;

    mutable std::mutex mu_;
    int64_t seq_{0};
    std::size_t total_bytes_{0};
    bool truncated_{false};
    std::vector<LogChunkData> pending_;
    uint64_t stdout_bytes_{0};
    uint64_t stderr_bytes_{0};
    uint64_t dropped_chunks_{0};
};

}  // namespace schedar
