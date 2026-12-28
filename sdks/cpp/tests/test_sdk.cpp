#include <cassert>
#include <iostream>
#include <string>
#include <unordered_map>
#include <vector>

#include "schedar/config.hpp"
#include "schedar/json.hpp"
#include "schedar/log_buffer.hpp"
#include "schedar/redactor.hpp"
#include "schedar/types.hpp"

int main() {
    // 1. Secret redaction (raw + base64).
    const std::string secret = "super-secret-value-42";
    const std::string b64 = schedar::detail::base64_encode(secret, false, true);
    schedar::SecretRedactor redactor({{"API_SECRET", secret}});
    const std::string redacted = redactor.redact("raw=" + secret + " b64=" + b64);
    assert(redacted.find(secret) == std::string::npos);
    assert(redacted.find(b64) == std::string::npos);
    assert(redacted.find(schedar::kRedactedPlaceholder) != std::string::npos);

    // 2. WorkerConfig validation (including mTLS pair check).
    auto cfg = schedar::WorkerConfig::defaults("http://127.0.0.1:50051", "cpp-w1");
    cfg.validate();
    bool threw = false;
    try {
        cfg.tls = schedar::TlsConfig{"", "/tmp/cert.pem", "", ""};
        cfg.validate();
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    assert(threw);

    // 3. Built-in JSON parse and dump roundtrip.
    auto parsed = schedar::json::parse(R"({"a":19,"msg":"hello\nworld","ok":true,"arr":[1,2,3]})");
    assert(parsed.get("a") && parsed.get("a")->as_int() == 19);
    assert(parsed.get("msg") && parsed.get("msg")->as_string() == "hello\nworld");
    const std::string dumped = parsed.dump();
    auto reparsed = schedar::json::parse(dumped);
    assert(reparsed.get("a")->as_int() == 19);

    // 4. LogBuffer redaction and flushing.
    std::vector<schedar::LogChunkData> captured;
    schedar::LogBuffer buf("att-1", redactor, 4096,
                           [&](const std::string&, int64_t, const std::vector<schedar::LogChunkData>& chunks) {
                               captured.insert(captured.end(), chunks.begin(), chunks.end());
                           });
    buf.write(schedar::LogStreamKind::Stdout, "token=" + secret);
    buf.flush();
    assert(captured.size() == 1);
    assert(captured[0].data.find(secret) == std::string::npos);
    assert(captured[0].data.find(schedar::kRedactedPlaceholder) != std::string::npos);

    std::cout << "C++ SDK unit tests passed (4/4)\n";
    return 0;
}
