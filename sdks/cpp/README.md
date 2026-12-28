# Schedar C++ SDK

Lightweight C++17 worker SDK for registering and executing Schedar `sdk` handlers over the persistent bidirectional gRPC stream. Includes a self-contained JSON parser/serializer and raw/Base64 secret redactor with zero third-party JSON dependencies.

## Install via CMake `FetchContent`

```cmake
include(FetchContent)
FetchContent_Declare(
    schedar_sdk
    GIT_REPOSITORY https://github.com/Ryan-yee/schedar.git
    GIT_TAG        v0.3.1
    SOURCE_SUBDIR  sdks/cpp
)
FetchContent_MakeAvailable(schedar_sdk)
target_link_libraries(my_worker PRIVATE schedar_sdk)
```

## Build & Test

```bash
cmake -S sdks/cpp -B sdks/cpp/build
cmake --build sdks/cpp/build -j
ctest --test-dir sdks/cpp/build --output-on-failure
```

## Quickstart

```cpp
#include "schedar/worker.hpp"

int main() {
    auto cfg = schedar::WorkerConfig::defaults("http://127.0.0.1:50051", "billing-worker-1");
    schedar::Worker worker(cfg);
    worker.register_handler("billing.reconcile", [](schedar::TaskContext& ctx) {
        ctx.report_progress(50, "reconciling");
        ctx.log_stdout("reconciliation completed");
        return schedar::json::Object{{"ok", true}, {"input", ctx.params_json()}};
    });
    worker.run();
}
```
