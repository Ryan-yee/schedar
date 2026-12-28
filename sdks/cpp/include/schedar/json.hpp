#pragma once

#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

namespace schedar::json {

struct Value;
using Array = std::vector<Value>;
using Object = std::map<std::string, Value>;

struct Value {
    using Storage = std::variant<std::nullptr_t, bool, int64_t, double, std::string, Array, Object>;
    Storage data{nullptr};

    Value() = default;
    Value(std::nullptr_t) : data(nullptr) {}
    Value(bool v) : data(v) {}
    Value(int v) : data(static_cast<int64_t>(v)) {}
    Value(int64_t v) : data(v) {}
    Value(double v) : data(v) {}
    Value(const char* v) : data(std::string(v)) {}
    Value(std::string v) : data(std::move(v)) {}
    Value(Array v) : data(std::move(v)) {}
    Value(Object v) : data(std::move(v)) {}

    bool is_null() const { return std::holds_alternative<std::nullptr_t>(data); }
    bool is_bool() const { return std::holds_alternative<bool>(data); }
    bool is_int() const { return std::holds_alternative<int64_t>(data); }
    bool is_double() const { return std::holds_alternative<double>(data); }
    bool is_string() const { return std::holds_alternative<std::string>(data); }
    bool is_array() const { return std::holds_alternative<Array>(data); }
    bool is_object() const { return std::holds_alternative<Object>(data); }

    int64_t as_int(int64_t fallback = 0) const {
        if (const auto* i = std::get_if<int64_t>(&data)) return *i;
        if (const auto* d = std::get_if<double>(&data)) return static_cast<int64_t>(*d);
        return fallback;
    }

    std::string as_string(const std::string& fallback = "") const {
        if (const auto* s = std::get_if<std::string>(&data)) return *s;
        return fallback;
    }

    const Value* get(const std::string& key) const {
        const auto* obj = std::get_if<Object>(&data);
        if (!obj) return nullptr;
        auto it = obj->find(key);
        return it == obj->end() ? nullptr : &it->second;
    }

    static std::string escape_string(const std::string& s) {
        std::string out;
        out.reserve(s.size() + 2);
        out.push_back('"');
        for (unsigned char c : s) {
            switch (c) {
                case '"': out += "\\\""; break;
                case '\\': out += "\\\\"; break;
                case '\b': out += "\\b"; break;
                case '\f': out += "\\f"; break;
                case '\n': out += "\\n"; break;
                case '\r': out += "\\r"; break;
                case '\t': out += "\\t"; break;
                default:
                    if (c < 0x20) {
                        char buf[7];
                        std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                        out += buf;
                    } else {
                        out.push_back(static_cast<char>(c));
                    }
            }
        }
        out.push_back('"');
        return out;
    }

    std::string dump() const {
        if (is_null()) return "null";
        if (const auto* b = std::get_if<bool>(&data)) return *b ? "true" : "false";
        if (const auto* i = std::get_if<int64_t>(&data)) return std::to_string(*i);
        if (const auto* d = std::get_if<double>(&data)) {
            if (!std::isfinite(*d)) return "null";
            char buf[64];
            std::snprintf(buf, sizeof(buf), "%.17g", *d);
            return buf;
        }
        if (const auto* s = std::get_if<std::string>(&data)) return escape_string(*s);
        if (const auto* arr = std::get_if<Array>(&data)) {
            std::string out = "[";
            for (std::size_t idx = 0; idx < arr->size(); ++idx) {
                if (idx > 0) out.push_back(',');
                out += (*arr)[idx].dump();
            }
            out.push_back(']');
            return out;
        }
        const auto& obj = std::get<Object>(data);
        std::string out = "{";
        bool first = true;
        for (const auto& kv : obj) {
            if (!first) out.push_back(',');
            first = false;
            out += escape_string(kv.first);
            out.push_back(':');
            out += kv.second.dump();
        }
        out.push_back('}');
        return out;
    }
};

namespace detail {

class Parser {
  public:
    explicit Parser(const std::string& input) : s_(input) {}

    Value parse_root() {
        skip_ws();
        Value v = parse_value();
        skip_ws();
        if (pos_ != s_.size()) {
            throw std::runtime_error("unexpected trailing characters in JSON");
        }
        return v;
    }

  private:
    void skip_ws() {
        while (pos_ < s_.size() && std::isspace(static_cast<unsigned char>(s_[pos_]))) {
            ++pos_;
        }
    }

    char peek() const {
        return pos_ < s_.size() ? s_[pos_] : '\0';
    }

    Value parse_value() {
        skip_ws();
        char c = peek();
        if (c == '{') return parse_object();
        if (c == '[') return parse_array();
        if (c == '"') return Value(parse_string());
        if (c == 't') { expect("true"); return Value(true); }
        if (c == 'f') { expect("false"); return Value(false); }
        if (c == 'n') { expect("null"); return Value(nullptr); }
        if (c == '-' || std::isdigit(static_cast<unsigned char>(c))) return parse_number();
        throw std::runtime_error("invalid JSON value");
    }

    void expect(const char* lit) {
        for (const char* p = lit; *p; ++p) {
            if (pos_ >= s_.size() || s_[pos_] != *p) {
                throw std::runtime_error("invalid JSON literal");
            }
            ++pos_;
        }
    }

    std::string parse_string() {
        if (peek() != '"') throw std::runtime_error("expected '\"'");
        ++pos_;
        std::string out;
        while (pos_ < s_.size()) {
            char c = s_[pos_++];
            if (c == '"') return out;
            if (c == '\\') {
                if (pos_ >= s_.size()) throw std::runtime_error("unterminated escape");
                char e = s_[pos_++];
                switch (e) {
                    case '"': out.push_back('"'); break;
                    case '\\': out.push_back('\\'); break;
                    case '/': out.push_back('/'); break;
                    case 'b': out.push_back('\b'); break;
                    case 'f': out.push_back('\f'); break;
                    case 'n': out.push_back('\n'); break;
                    case 'r': out.push_back('\r'); break;
                    case 't': out.push_back('\t'); break;
                    case 'u': {
                        if (pos_ + 4 > s_.size()) throw std::runtime_error("invalid \\u escape");
                        unsigned int code = 0;
                        for (int i = 0; i < 4; ++i) {
                            char h = s_[pos_++];
                            code <<= 4;
                            if (h >= '0' && h <= '9') code |= static_cast<unsigned int>(h - '0');
                            else if (h >= 'a' && h <= 'f') code |= static_cast<unsigned int>(h - 'a' + 10);
                            else if (h >= 'A' && h <= 'F') code |= static_cast<unsigned int>(h - 'A' + 10);
                            else throw std::runtime_error("invalid hex digit");
                        }
                        if (code <= 0x7F) {
                            out.push_back(static_cast<char>(code));
                        } else if (code <= 0x7FF) {
                            out.push_back(static_cast<char>(0xC0 | ((code >> 6) & 0x1F)));
                            out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
                        } else {
                            out.push_back(static_cast<char>(0xE0 | ((code >> 12) & 0x0F)));
                            out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                            out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
                        }
                        break;
                    }
                    default: throw std::runtime_error("invalid escape sequence");
                }
            } else {
                out.push_back(c);
            }
        }
        throw std::runtime_error("unterminated JSON string");
    }

    Value parse_number() {
        std::size_t start = pos_;
        if (peek() == '-') ++pos_;
        bool is_float = false;
        while (pos_ < s_.size() && std::isdigit(static_cast<unsigned char>(s_[pos_]))) ++pos_;
        if (peek() == '.') {
            is_float = true;
            ++pos_;
            while (pos_ < s_.size() && std::isdigit(static_cast<unsigned char>(s_[pos_]))) ++pos_;
        }
        if (peek() == 'e' || peek() == 'E') {
            is_float = true;
            ++pos_;
            if (peek() == '+' || peek() == '-') ++pos_;
            while (pos_ < s_.size() && std::isdigit(static_cast<unsigned char>(s_[pos_]))) ++pos_;
        }
        std::string token = s_.substr(start, pos_ - start);
        if (is_float) {
            return Value(std::strtod(token.c_str(), nullptr));
        }
        return Value(static_cast<int64_t>(std::strtoll(token.c_str(), nullptr, 10)));
    }

    Value parse_array() {
        ++pos_;
        Array arr;
        skip_ws();
        if (peek() == ']') { ++pos_; return Value(std::move(arr)); }
        for (;;) {
            arr.push_back(parse_value());
            skip_ws();
            if (peek() == ',') { ++pos_; continue; }
            if (peek() == ']') { ++pos_; return Value(std::move(arr)); }
            throw std::runtime_error("expected ',' or ']' in array");
        }
    }

    Value parse_object() {
        ++pos_;
        Object obj;
        skip_ws();
        if (peek() == '}') { ++pos_; return Value(std::move(obj)); }
        for (;;) {
            skip_ws();
            std::string key = parse_string();
            skip_ws();
            if (peek() != ':') throw std::runtime_error("expected ':' in object");
            ++pos_;
            obj[std::move(key)] = parse_value();
            skip_ws();
            if (peek() == ',') { ++pos_; continue; }
            if (peek() == '}') { ++pos_; return Value(std::move(obj)); }
            throw std::runtime_error("expected ',' or '}' in object");
        }
    }

    const std::string& s_;
    std::size_t pos_{0};
};

}  // namespace detail

inline Value parse(const std::string& input) {
    if (input.empty()) {
        return Value(Object{});
    }
    return detail::Parser(input).parse_root();
}

}  // namespace schedar::json
