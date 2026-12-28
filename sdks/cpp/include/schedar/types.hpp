#pragma once

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

#include "schedar/json.hpp"

namespace schedar {

class HandlerError : public std::runtime_error {
  public:
    HandlerError(std::string code, std::string message, std::optional<int32_t> exit_code = std::nullopt)
        : std::runtime_error("[" + code + "] " + message),
          code_(std::move(code)),
          message_(std::move(message)),
          exit_code_(exit_code) {}

    const std::string& code() const { return code_; }
    const std::string& message() const { return message_; }
    std::optional<int32_t> exit_code() const { return exit_code_; }

    static HandlerError canceled(std::string message) {
        return HandlerError("CANCELED", std::move(message));
    }

    static HandlerError invalid_input(std::string message) {
        return HandlerError("INVALID_INPUT", std::move(message));
    }

  private:
    std::string code_;
    std::string message_;
    std::optional<int32_t> exit_code_;
};

struct SubtaskSpec {
    std::string node_key;
    json::Value params{json::Object{}};
    std::optional<json::Value> executor_config;
    int32_t priority{0};
};

}  // namespace schedar
