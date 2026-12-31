#ifndef SQL_ENGINE_FUNCTIONS_ENCODING_H
#define SQL_ENGINE_FUNCTIONS_ENCODING_H

#include "sql_engine/functions/extra.h"

namespace sql_engine::functions {

inline constexpr char base64_alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

// PostgreSQL terminates every complete 76-character line, whereas MySQL
// only inserts separators between lines.
inline Value encode_base64(std::string_view input, Arena& arena, bool terminate_full_line = false) {
    const uint64_t encoded = (static_cast<uint64_t>(input.size()) + 2) / 3 * 4;
    if (!encoded) return value_string({nullptr, 0});
    const bool trailing_newline = terminate_full_line && input.size() % 57 == 0;
    const uint64_t total = encoded + (encoded - 1) / 76 + trailing_newline;
    if (total > UINT32_MAX) return value_null();
    auto* out = static_cast<char*>(arena.allocate(total));
    if (!out) return value_null();
    size_t written = 0;
    for (size_t i = 0; i < input.size(); i += 3) {
        if (i && i % 57 == 0) out[written++] = '\n';
        const uint32_t first = static_cast<unsigned char>(input[i]);
        const uint32_t second = i + 1 < input.size() ? static_cast<unsigned char>(input[i + 1]) : 0;
        const uint32_t third = i + 2 < input.size() ? static_cast<unsigned char>(input[i + 2]) : 0;
        const uint32_t bits = first << 16 | second << 8 | third;
        out[written++] = base64_alphabet[bits >> 18];
        out[written++] = base64_alphabet[(bits >> 12) & 63];
        out[written++] = i + 1 < input.size() ? base64_alphabet[(bits >> 6) & 63] : '=';
        out[written++] = i + 2 < input.size() ? base64_alphabet[bits & 63] : '=';
    }
    if (trailing_newline) out[written++] = '\n';
    return value_string({out, static_cast<uint32_t>(written)});
}

inline int base64_digit(char c) {
    if (c >= 'A' && c <= 'Z') return c - 'A';
    if (c >= 'a' && c <= 'z') return c - 'a' + 26;
    if (c >= '0' && c <= '9') return c - '0' + 52;
    if (c == '+') return 62;
    if (c == '/') return 63;
    return -1;
}

inline bool encoding_space(char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n'; }

inline Value decode_base64(std::string_view input, Arena& arena) {
    if (input.empty()) return value_bytes({nullptr, 0});
    auto* out = static_cast<char*>(arena.allocate(input.size() / 4 * 3));
    if (!out) return value_null();
    unsigned used = 0, padding = 0;
    uint32_t bits = 0, written = 0;
    bool finished = false;
    for (char c : input) {
        if (encoding_space(c)) continue;
        if (finished) return value_null();
        if (c == '=') {
            if (used < 2) return value_null();
            ++padding;
            bits <<= 6;
        } else {
            const int digit = base64_digit(c);
            if (digit < 0 || padding) return value_null();
            bits = bits << 6 | static_cast<unsigned>(digit);
        }
        if (++used == 4) {
            out[written++] = static_cast<char>(bits >> 16);
            if (padding < 2) out[written++] = static_cast<char>(bits >> 8);
            if (!padding) out[written++] = static_cast<char>(bits);
            finished = padding != 0;
            bits = used = 0;
        }
    }
    return used ? value_null() : value_bytes({out, written});
}

inline Value fn_to_base64(const Value* args, uint16_t, Arena& arena) {
    if (!args[0].is_string() && args[0].tag != Value::TAG_BYTES) return value_null();
    return encode_base64(text_view(args[0]), arena);
}
inline Value fn_from_base64(const Value* args, uint16_t, Arena& arena) {
    return args[0].is_string() ? decode_base64(text_view(args[0]), arena) : value_null();
}

inline Value fn_pg_encode(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_BYTES || !args[1].is_string()) return value_null();
    const auto format = args[1].str_val;
    if (format.equals_ci("base64", 6)) return encode_base64(text_view(args[0]), arena, true);
    const auto input = text_view(args[0]);
    if (format.equals_ci("hex", 3)) {
        Value hex = fn_hex(args, 1, arena);
        if (hex.is_null() || !hex.str_val.len) return hex;
        return fn_lower(&hex, 1, arena);
    }
    if (!format.equals_ci("escape", 6)) return value_null();
    uint64_t size = 0;
    for (unsigned char c : input) size += c == 0 || c >= 128 ? 4 : c == '\\' ? 2 : 1;
    if (!size) return value_string({nullptr, 0});
    if (size > UINT32_MAX) return value_null();
    auto* out = static_cast<char*>(arena.allocate(size));
    if (!out) return value_null();
    size_t pos = 0;
    for (unsigned char c : input) {
        if (c == 0 || c >= 128) {
            out[pos++] = '\\';
            out[pos++] = '0' + (c >> 6);
            out[pos++] = '0' + ((c >> 3) & 7);
            out[pos++] = '0' + (c & 7);
        } else {
            if (c == '\\') out[pos++] = '\\';
            out[pos++] = c;
        }
    }
    return value_string({out, static_cast<uint32_t>(size)});
}

inline Value fn_pg_decode(const Value* args, uint16_t, Arena& arena) {
    if (!args[0].is_string() || !args[1].is_string()) return value_null();
    auto format = args[1].str_val;
    if (format.equals_ci("base64", 6)) return fn_from_base64(args, 1, arena);
    const auto input = text_view(args[0]);
    if (input.empty()) return format.equals_ci("hex", 3) || format.equals_ci("escape", 6)
        ? value_bytes({nullptr, 0}) : value_null();
    if (format.equals_ci("hex", 3)) {
        auto* out = static_cast<char*>(arena.allocate(input.size() / 2));
        if (!out) return value_null();
        int high = -1;
        uint32_t pos = 0;
        for (char c : input) {
            if (high < 0 && encoding_space(c)) continue;
            int digit = hex_digit(c);
            if (digit < 0) return value_null();
            if (high < 0) high = digit;
            else { out[pos++] = static_cast<char>(high << 4 | digit); high = -1; }
        }
        return high < 0 ? value_bytes({out, pos}) : value_null();
    }
    if (!format.equals_ci("escape", 6)) return value_null();
    auto* out = static_cast<char*>(arena.allocate(input.size()));
    if (!out) return value_null();
    uint32_t pos = 0;
    for (size_t i = 0; i < input.size(); ++i) {
        char c = input[i];
        if (c == '\\') {
            if (++i == input.size()) return value_null();
            c = input[i];
            if (c != '\\') {
                if (input.size() - i < 3 || c < '0' || c > '3' ||
                    input[i+1] < '0' || input[i+1] > '7' || input[i+2] < '0' || input[i+2] > '7')
                    return value_null();
                c = static_cast<char>((c - '0') * 64 + (input[i+1] - '0') * 8 + input[i+2] - '0');
                i += 2;
            }
        }
        out[pos++] = c;
    }
    return value_bytes({out, pos});
}

} // namespace sql_engine::functions
#endif
