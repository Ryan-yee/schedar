#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "schedar/worker.hpp"

namespace {

schedar::Worker* g_worker = nullptr;

void handle_signal(int) {
    if (g_worker) {
        g_worker->drain();
    }
}

std::string arg_or_env(int argc, char** argv, const std::string& flag, const char* env, const std::string& fallback) {
    for (int i = 1; i + 1 < argc; ++i) {
        if (argv[i] == flag) {
            return argv[i + 1];
        }
    }
    if (const char* v = std::getenv(env); v && v[0] != '\0') {
        return v;
    }
    return fallback;
}

}  // namespace

int main(int argc, char** argv) {
    auto cfg = schedar::WorkerConfig::defaults(
        arg_or_env(argc, argv, "--server", "SCHEDAR_SERVER", "http://127.0.0.1:50051"),
        arg_or_env(argc, argv, "--worker-key", "SCHEDAR_WORKER_KEY", "conformance-cpp"));
    cfg.worker_group = arg_or_env(argc, argv, "--group", "SCHEDAR_GROUP", "default");
    cfg.max_slots = 4;
    cfg.auth_token = arg_or_env(argc, argv, "--token", "SCHEDAR_TOKEN", "");

    schedar::Worker worker(cfg);
    g_worker = &worker;
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    worker.register_handler("echo", [](schedar::TaskContext& ctx) {
        auto params = ctx.params_json();
        auto secret = ctx.secret("API_SECRET").value_or("");
        ctx.log_stdout("params=" + params.dump() + " trace=" + ctx.traceparent());
        if (!secret.empty()) {
            const std::string b64 = schedar::detail::base64_encode(secret, false, true);
            ctx.log_stdout("raw_secret=" + secret + " b64_secret=" + b64);
        }
        ctx.log_stdout("echo_trailing_line");
        return schedar::json::Object{
            {"echo", params},
            {"traceparent", ctx.traceparent()},
            {"secret_len", static_cast<int64_t>(secret.size())},
            {"handler", "echo"},
        };
    });

    worker.register_handler("progress_cancel", [](schedar::TaskContext& ctx) -> schedar::json::Value {
        ctx.report_progress(42, "halfway");
        ctx.log_stdout("waiting for cancel");
        ctx.wait_cancelled();
        throw schedar::HandlerError::canceled("canceled by test");
    });

    worker.register_handler("mr_split", [](schedar::TaskContext& ctx) {
        std::vector<schedar::SubtaskSpec> specs;
        for (int i = 0; i < 3; ++i) {
            schedar::SubtaskSpec spec;
            spec.node_key = "map_" + std::to_string(i);
            spec.params = schedar::json::Object{{"v", i + 1}};
            spec.executor_config = schedar::json::Object{{"handler", "mr_map"}};
            specs.push_back(std::move(spec));
        }
        // Duplicate batch_id verifies idempotency.
        ctx.spawn_subtasks("batch-idempotent", specs);
        ctx.spawn_subtasks("batch-idempotent", specs);
        return schedar::json::Object{{"spawned", 3}};
    });

    worker.register_handler("mr_map", [](schedar::TaskContext& ctx) {
        auto params = ctx.params_json();
        const int64_t v = params.get("v") ? params.get("v")->as_int() : 0;
        return schedar::json::Object{{"doubled", v * 2}};
    });

    worker.register_handler("mr_reduce", [](schedar::TaskContext& ctx) {
        auto params = ctx.params_json();
        int64_t total = 0;
        int64_t count = 0;
        if (const auto* results = params.get("subtask_results"); results && results->is_array()) {
            const auto& arr = std::get<schedar::json::Array>(results->data);
            count = static_cast<int64_t>(arr.size());
            for (const auto& item : arr) {
                if (const auto* out = item.get("output"); out && out->get("doubled")) {
                    total += out->get("doubled")->as_int();
                } else if (const auto* d = item.get("doubled")) {
                    total += d->as_int();
                }
            }
        }
        return schedar::json::Object{{"total", total}, {"count", count}};
    });

    worker.register_handler("slow_drain", [](schedar::TaskContext& ctx) {
        ctx.log_stdout("slow_drain_started");
        ctx.report_progress(10, "working");
        std::this_thread::sleep_for(std::chrono::milliseconds(1200));
        ctx.log_stdout("slow_drain_finished");
        return schedar::json::Object{{"drained_ok", true}};
    });

    worker.run();
    return 0;
}
