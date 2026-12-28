#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace schedar {

inline constexpr const char* kRedactedPlaceholder = "***REDACTED***";

namespace detail {

inline std::string base64_encode(const std::string& input, bool url_safe, bool pad) {
    static constexpr char kStdTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    static constexpr char kUrlTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    const char* table = url_safe ? kUrlTable : kStdTable;

    std::string out;
    out.reserve(((input.size() + 2) / 3) * 4);
    std::size_t i = 0;
    while (i + 3 <= input.size()) {
        const uint32_t triple =
            (static_cast<uint32_t>(static_cast<uint8_t>(input[i])) << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(input[i + 1])) << 8) |
            static_cast<uint32_t>(static_cast<uint8_t>(input[i + 2]));
        out.push_back(table[(triple >> 18) & 0x3F]);
        out.push_back(table[(triple >> 12) & 0x3F]);
        out.push_back(table[(triple >> 6) & 0x3F]);
        out.push_back(table[triple & 0x3F]);
        i += 3;
    }
    const std::size_t rem = input.size() - i;
    if (rem == 1) {
        const uint32_t triple = static_cast<uint32_t>(static_cast<uint8_t>(input[i])) << 16;
        out.push_back(table[(triple >> 18) & 0x3F]);
        out.push_back(table[(triple >> 12) & 0x3F]);
        if (pad) {
            out.push_back('=');
            out.push_back('=');
        }
    } else if (rem == 2) {
        const uint32_t triple =
            (static_cast<uint32_t>(static_cast<uint8_t>(input[i])) << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(input[i + 1])) << 8);
        out.push_back(table[(triple >> 18) & 0x3F]);
        out.push_back(table[(triple >> 12) & 0x3F]);
        out.push_back(table[(triple >> 6) & 0x3F]);
        if (pad) {
            out.push_back('=');
        }
    }
    return out;
}

}  // namespace detail

class SecretRedactor {
  public:
    SecretRedactor() = default;

    explicit SecretRedactor(const std::unordered_map<std::string, std::string>& secrets) {
        std::unordered_set<std::string> seen;
        auto add = [&](const std::string& v) {
            if (!v.empty() && seen.insert(v).second) {
                patterns_.push_back(v);
            }
        };
        for (const auto& kv : secrets) {
            if (kv.second.empty()) {
                continue;
            }
            add(kv.second);
            add(detail::base64_encode(kv.second, false, true));
            add(detail::base64_encode(kv.second, false, false));
            add(detail::base64_encode(kv.second, true, true));
            add(detail::base64_encode(kv.second, true, false));
        }
        std::sort(patterns_.begin(), patterns_.end(),
                  [](const std::string& a, const std::string& b) {
                      return a.size() > b.size();
                  });
    }

    std::string redact(const std::string& input) const {
        if (input.empty() || patterns_.empty()) {
            return input;
        }
        std::string out = input;
        const std::string repl(kRedactedPlaceholder);
        for (const auto& pat : patterns_) {
            std::size_t pos = 0;
            while ((pos = out.find(pat, pos)) != std::string::npos) {
                out.replace(pos, pat.size(), repl);
                pos += repl.size();
            }
        }
        return out;
    }

  private:
    std::vector<std::string> patterns_;
};

}  // namespace schedar
