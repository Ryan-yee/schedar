#pragma once

#include <chrono>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace schedar {

inline constexpr const char* kProtocolVersion = "1.0";
inline constexpr const char* kSdkVersion = "0.3.0";
inline constexpr const char* kDefaultWorkerGroup = "default";
inline constexpr int kDefaultMaxSlots = 8;
inline constexpr std::size_t kDefaultMaxLogBytesPerAttempt = 10 * 1024 * 1024;

struct TlsConfig {
    std::string ca_cert_path;
    std::string client_cert_path;
    std::string client_key_path;
    std::string server_name;

    void validate() const {
        const bool has_cert = !client_cert_path.empty();
        const bool has_key = !client_key_path.empty();
        if (has_cert != has_key) {
            throw std::invalid_argument(
                "both client_cert_path and client_key_path must be set for mTLS");
        }
    }
};

struct WorkerConfig {
    std::string server_addr;
    std::string worker_key;
    std::string worker_group = kDefaultWorkerGroup;
    std::vector<std::string> tags;
    int max_slots = kDefaultMaxSlots;
    std::string auth_token;
    std::optional<TlsConfig> tls;
    std::chrono::milliseconds shutdown_grace_period{30000};
    std::chrono::milliseconds cancel_grace_period{10000};
    std::size_t max_log_bytes_per_attempt = kDefaultMaxLogBytesPerAttempt;

    static WorkerConfig defaults(std::string server_addr, std::string worker_key) {
        WorkerConfig cfg;
        cfg.server_addr = std::move(server_addr);
        cfg.worker_key = std::move(worker_key);
        return cfg;
    }

    void validate() {
        if (server_addr.empty()) {
            throw std::invalid_argument("server_addr must not be empty");
        }
        if (worker_key.empty()) {
            throw std::invalid_argument("worker_key must not be empty");
        }
        if (worker_group.empty()) {
            worker_group = kDefaultWorkerGroup;
        }
        if (max_slots <= 0) {
            max_slots = kDefaultMaxSlots;
        }
        if (shutdown_grace_period.count() <= 0) {
            shutdown_grace_period = std::chrono::milliseconds{30000};
        }
        if (cancel_grace_period.count() <= 0) {
            cancel_grace_period = std::chrono::milliseconds{10000};
        }
        if (max_log_bytes_per_attempt == 0) {
            max_log_bytes_per_attempt = kDefaultMaxLogBytesPerAttempt;
        }
        if (tls.has_value()) {
            tls->validate();
        }
    }
};

}  // namespace schedar
