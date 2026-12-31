#ifndef SQL_ENGINE_FUNCTIONS_EXTRA_H
#define SQL_ENGINE_FUNCTIONS_EXTRA_H

#include "sql_engine/functions/arithmetic.h"
#include "sql_engine/functions/string.h"
#include "sql_engine/functions/comparison.h"
#include "sql_engine/functions/datetime.h"
#include "sql_engine/coercion.h"
#include <cmath>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace sql_engine::functions {

using sql_parser::Dialect;

// The engine uses NULL for unsupported argument types and domain errors.
// These deterministic functions use the existing numeric and string value
// representations, including their dialect-specific coercion rules.
template <Dialect D>
inline Value numeric_argument(const Value& value, Arena& arena) {
    if (value.tag == Value::TAG_DECIMAL) return value_double(value.to_double());
    return CoercionRules<D>::coerce_value(value, Value::TAG_DOUBLE, arena);
}

template <Dialect D, double (*Operation)(double)>
inline Value fn_math(const Value* args, uint16_t, Arena& arena) {
    Value arg = numeric_argument<D>(args[0], arena);
    if (arg.is_null()) return value_null();
    double result = Operation(arg.double_val);
    return std::isfinite(result) ? value_double(result) : value_null();
}

inline double degrees(double value) { return value * (180.0 / std::acos(-1.0)); }
inline double radians(double value) { return value * (std::acos(-1.0) / 180.0); }
inline double cotangent(double value) { return 1.0 / std::tan(value); }
inline double cbrt_value(double value) { return std::cbrt(value); }
inline double log2_value(double value) { return std::log2(value); }
inline Value fn_pi(const Value*, uint16_t, Arena&) { return value_double(std::acos(-1.0)); }

template <Dialect D>
inline Value fn_atan2(const Value* args, uint16_t, Arena& arena) {
    const Value y = numeric_argument<D>(args[0], arena);
    const Value x = numeric_argument<D>(args[1], arena);
    if (y.is_null() || x.is_null()) return value_null();
    return value_double(std::atan2(y.double_val, x.double_val));
}

template <Dialect D>
inline Value fn_atan(const Value* args, uint16_t count, Arena& arena) {
    return count == 2 ? fn_atan2<D>(args, count, arena) : fn_math<D, std::atan>(args, count, arena);
}

template <Dialect D>
inline Value fn_log(const Value* args, uint16_t count, Arena& arena) {
    Value first = numeric_argument<D>(args[0], arena);
    if (first.is_null()) return value_null();
    double result;
    if (count == 1) {
        result = D == Dialect::MySQL ? std::log(first.double_val) : std::log10(first.double_val);
    } else {
        Value second = numeric_argument<D>(args[1], arena);
        if (second.is_null() || first.double_val <= 0 || first.double_val == 1 ||
            second.double_val <= 0) return value_null();
        result = std::log(second.double_val) / std::log(first.double_val);
    }
    return std::isfinite(result) ? value_double(result) : value_null();
}

inline Value fn_pg_trunc(const Value* args, uint16_t count, Arena& arena) {
    if (count == 2) {
        if (args[1].tag != Value::TAG_INT64 || args[1].int_val < -308 || args[1].int_val > 308) return value_null();
        Value number = numeric_argument<Dialect::PostgreSQL>(args[0], arena);
        if (number.is_null()) return value_null();
        double factor = std::pow(10.0, args[1].int_val);
        double result = std::trunc(number.double_val * factor) / factor;
        return std::isfinite(result) ? value_double(result) : value_null();
    }
    return fn_math<Dialect::PostgreSQL, std::trunc>(args, count, arena);
}

inline std::string_view text_view(const Value& value) {
    return value.str_val.len ? std::string_view(value.str_val.ptr, value.str_val.len) : std::string_view{};
}

inline Value copy_text(std::string_view text, Arena& arena) {
    if (text.empty()) return value_string({nullptr, 0});
    if (text.size() > UINT32_MAX) return value_null();
    const StringRef result = arena.allocate_string(text.data(), static_cast<uint32_t>(text.size()));
    return result.ptr ? value_string(result) : value_null();
}

inline Value fn_octet_length(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() && args[0].tag != Value::TAG_BYTES) return value_null();
    return value_int(args[0].str_val.len);
}
inline Value fn_bit_length(const Value* args, uint16_t count, Arena& arena) {
    Value result = fn_octet_length(args, count, arena);
    return result.is_null() ? result : value_int(result.int_val * 8);
}
inline Value fn_ascii(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string()) return value_null();
    auto s = text_view(args[0]);
    return value_int(s.empty() ? 0 : static_cast<unsigned char>(s.front()));
}
inline Value fn_pg_ascii(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string()) return value_null();
    auto s = text_view(args[0]);
    if (s.empty()) return value_int(0);
    unsigned char first = s[0];
    if (first < 0x80) return value_int(first);
    unsigned length = first >= 0xf0 ? 4 : first >= 0xe0 ? 3 : 2;
    unsigned value = first & (0x7f >> length);
    if (s.size() < length || first < 0xc2 || first > 0xf4) return value_null();
    for (unsigned i = 1; i < length; ++i) {
        unsigned char byte = s[i];
        if ((byte & 0xc0) != 0x80) return value_null();
        value = (value << 6) | (byte & 0x3f);
    }
    if ((length == 3 && value < 0x800) || (length == 4 && value < 0x10000) ||
        value > 0x10ffff || (value >= 0xd800 && value <= 0xdfff)) return value_null();
    return value_int(value);
}
inline Value fn_chr(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_INT64) return value_null();
    int64_t n = args[0].int_val;
    if (n <= 0 || n > 0x10ffff || (n >= 0xd800 && n <= 0xdfff)) return value_null();
    unsigned c = static_cast<unsigned>(n);
    char out[4]; unsigned len;
    if (c < 0x80) { out[0] = static_cast<char>(c); len = 1; }
    else if (c < 0x800) { out[0] = static_cast<char>(0xc0 | (c >> 6)); len = 2; }
    else if (c < 0x10000) { out[0] = static_cast<char>(0xe0 | (c >> 12)); len = 3; }
    else { out[0] = static_cast<char>(0xf0 | (c >> 18)); len = 4; }
    for (unsigned i = len - 1; i > 0; --i) { out[i] = static_cast<char>(0x80 | (c & 0x3f)); c >>= 6; }
    return copy_text({out, len}, arena);
}

inline Value string_position(const Value& haystack, const Value& needle, size_t start = 0) {
    if (!haystack.is_string() || !needle.is_string()) return value_null();
    const auto text = text_view(haystack);
    if (start > text.size()) return value_int(0);
    const size_t found = text.find(text_view(needle), start);
    if (found == std::string_view::npos) return value_int(0);
    return value_int(1 + utf8_codepoint_count({text.data(), static_cast<uint32_t>(found)}));
}
inline Value fn_instr(const Value* args, uint16_t, Arena&) { return string_position(args[0], args[1]); }
inline Value fn_locate(const Value* args, uint16_t count, Arena&) {
    if (count == 2) return string_position(args[1], args[0]);
    if (args[2].tag != Value::TAG_INT64 || !args[1].is_string()) return value_null();
    if (args[2].int_val <= 0) return value_int(0);
    auto s = text_view(args[1]);
    uint64_t remaining = static_cast<uint64_t>(args[2].int_val - 1);
    size_t start = 0;
    while (start < s.size() && remaining) {
        ++start;
        while (start < s.size() && (static_cast<unsigned char>(s[start]) & 0xc0) == 0x80) ++start;
        --remaining;
    }
    return remaining ? value_int(0) : string_position(args[1], args[0], start);
}
inline Value fn_strcmp(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() || !args[1].is_string()) return value_null();
    int cmp = text_view(args[0]).compare(text_view(args[1]));
    return value_int((cmp > 0) - (cmp < 0));
}
inline Value fn_hex(const Value* args, uint16_t, Arena& arena) {
    constexpr char digits[] = "0123456789ABCDEF";
    if (args[0].tag == Value::TAG_INT64 || args[0].tag == Value::TAG_UINT64) {
        uint64_t n = args[0].tag == Value::TAG_INT64 ? static_cast<uint64_t>(args[0].int_val) : args[0].uint_val;
        char buffer[16]; size_t pos = sizeof(buffer);
        do { buffer[--pos] = digits[n & 15]; n >>= 4; } while (n);
        return copy_text({buffer + pos, sizeof(buffer) - pos}, arena);
    }
    if (!args[0].is_string() && args[0].tag != Value::TAG_BYTES) return value_null();
    auto s = text_view(args[0]);
    if (s.empty()) return value_string({nullptr, 0});
    if (s.size() > UINT32_MAX / 2) return value_null();
    char* out = static_cast<char*>(arena.allocate(s.size() * 2));
    if (!out) return value_null();
    for (size_t i = 0; i < s.size(); ++i) {
        unsigned char c = s[i]; out[i * 2] = digits[c >> 4]; out[i * 2 + 1] = digits[c & 15];
    }
    return value_string({out, static_cast<uint32_t>(s.size() * 2)});
}
inline int hex_digit(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}
inline Value fn_unhex(const Value* args, uint16_t, Arena& arena) {
    if (!args[0].is_string()) return value_null();
    auto s = text_view(args[0]);
    if (s.empty()) return value_bytes({nullptr, 0});
    size_t len = s.size() / 2 + s.size() % 2;
    char* out = static_cast<char*>(arena.allocate(len));
    if (!out) return value_null();
    int high = s.size() % 2 ? 0 : -1;
    size_t pos = 0;
    for (char c : s) {
        int digit = hex_digit(c);
        if (digit < 0) return value_null();
        if (high < 0) high = digit;
        else { out[pos++] = static_cast<char>((high << 4) | digit); high = -1; }
    }
    return value_bytes({out, static_cast<uint32_t>(len)});
}
inline Value fn_bin(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_INT64 && args[0].tag != Value::TAG_UINT64) return value_null();
    uint64_t n = args[0].tag == Value::TAG_INT64 ? static_cast<uint64_t>(args[0].int_val) : args[0].uint_val;
    char out[64]; size_t pos = sizeof(out);
    do { out[--pos] = (n & 1) ? '1' : '0'; n >>= 1; } while (n);
    return copy_text({out + pos, sizeof(out) - pos}, arena);
}
inline Value fn_bit_count(const Value* args, uint16_t, Arena&) {
    uint64_t count = 0;
    if (args[0].tag == Value::TAG_INT64 || args[0].tag == Value::TAG_UINT64) {
        uint64_t bits = args[0].tag == Value::TAG_INT64 ? static_cast<uint64_t>(args[0].int_val) : args[0].uint_val;
        count = __builtin_popcountll(bits);
    } else if (args[0].tag == Value::TAG_BYTES) {
        for (unsigned char c : text_view(args[0])) count += __builtin_popcount(static_cast<unsigned>(c));
    } else return value_null();
    return value_int(static_cast<int64_t>(count));
}
inline Value fn_split_part(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() || !args[1].is_string() || args[2].tag != Value::TAG_INT64) return value_null();
    auto s = text_view(args[0]), delimiter = text_view(args[1]);
    const int64_t field = args[2].int_val;
    if (!field) return value_null();
    if (delimiter.empty()) return field == 1 || field == -1 ? args[0] : value_string({nullptr, 0});
    if (field > 0) {
        size_t start = 0;
        for (int64_t n = 1; n < field; ++n) {
            size_t end = s.find(delimiter, start);
            if (end == std::string_view::npos) return value_string({nullptr, 0});
            start = end + delimiter.size();
        }
        size_t end = s.find(delimiter, start);
        auto part = s.substr(start, end == std::string_view::npos ? end : end - start);
        return value_string({part.data(), static_cast<uint32_t>(part.size())});
    }
    // Reverse requests still use the same non-overlapping splits as forward ones.
    std::vector<std::string_view> parts;
    size_t start = 0;
    while (true) {
        size_t end = s.find(delimiter, start);
        parts.push_back(s.substr(start, end == std::string_view::npos ? end : end - start));
        if (end == std::string_view::npos) break;
        start = end + delimiter.size();
    }
    uint64_t offset = static_cast<uint64_t>(-(field + 1)) + 1;
    if (offset > parts.size()) return value_string({nullptr, 0});
    auto part = parts[parts.size() - offset];
    return value_string({part.data(), static_cast<uint32_t>(part.size())});
}
inline Value fn_cardinality(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_ARRAY || !args[0].compound_val) return value_null();
    return value_int(args[0].compound_val->count);
}
inline Value fn_array_length(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_ARRAY || !args[0].compound_val || args[1].tag != Value::TAG_INT64 ||
        args[1].int_val != 1 || !args[0].compound_val->count) return value_null();
    return value_int(args[0].compound_val->count);
}
inline Value fn_array_lower(const Value* args, uint16_t count, Arena& arena) {
    return fn_array_length(args, count, arena).is_null() ? value_null() : value_int(1);
}

inline Value fn_array_upper(const Value* args, uint16_t count, Arena& arena) {
    return fn_array_length(args, count, arena);
}
inline Value fn_array_ndims(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_ARRAY || !args[0].compound_val || !args[0].compound_val->count) return value_null();
    return value_int(1);
}
inline bool same_array_element(const Value& a, const Value& b) {
    if (a.tag != b.tag) return false;
    switch (a.tag) {
        case Value::TAG_NULL: return true;
        case Value::TAG_INT64: return a.int_val == b.int_val;
        case Value::TAG_UINT64: return a.uint_val == b.uint_val;
        case Value::TAG_BOOL: return a.bool_val == b.bool_val;
        case Value::TAG_DOUBLE: return a.double_val == b.double_val || (std::isnan(a.double_val) && std::isnan(b.double_val));
        case Value::TAG_STRING: case Value::TAG_BYTES: return text_view(a) == text_view(b);
        case Value::TAG_DATE: return a.date_val == b.date_val;
        case Value::TAG_TIME: return a.time_val == b.time_val;
        case Value::TAG_DATETIME: return a.datetime_val == b.datetime_val;
        case Value::TAG_TIMESTAMP: return a.timestamp_val == b.timestamp_val;
        case Value::TAG_DECIMAL: return a.to_double() == b.to_double();
        default: return false;
    }
}
inline Value fn_array_position(const Value* args, uint16_t count, Arena&) {
    if (args[0].tag != Value::TAG_ARRAY || !args[0].compound_val) return value_null();
    int64_t start = 1;
    if (count == 3) {
        if (args[2].tag != Value::TAG_INT64) return value_null();
        start = std::max<int64_t>(1, args[2].int_val);
    }
    const auto& array = *args[0].compound_val;
    for (uint64_t i = static_cast<uint64_t>(start - 1); i < array.count; ++i) {
        if (same_array_element(array.elements[i], args[1])) return value_int(i + 1);
    }
    return value_null();
}
inline Value fn_quote_literal(const Value* args, uint16_t, Arena& arena) {
    if (!args[0].is_string()) return value_null();
    auto s = text_view(args[0]);
    std::string out;
    if (s.find('\\') != std::string_view::npos) out += 'E';
    out += '\'';
    for (char c : s) {
        if (c == '\'' || c == '\\') out += c;
        out += c;
    }
    out += '\'';
    return copy_text(out, arena);
}
inline Value fn_quote_nullable(const Value* args, uint16_t n, Arena& arena) {
    return args[0].is_null() ? value_string({"NULL", 4}) : fn_quote_literal(args, n, arena);
}
inline Value fn_mysql_dayofyear(const Value* args, uint16_t, Arena&) {
    int64_t us;
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    return value_int(datetime_parse::days_since_epoch(p.year, p.month, p.day) - datetime_parse::days_since_epoch(p.year, 1, 1) + 1);
}
inline Value fn_mysql_dayofweek(const Value* args, uint16_t, Arena&) {
    int64_t us;
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    int64_t days = datetime_parse::days_since_epoch(p.year, p.month, p.day);
    return value_int(((days + 4) % 7 + 7) % 7 + 1);
}
inline Value fn_mysql_weekday(const Value* args, uint16_t count, Arena& arena) {
    Value day = fn_mysql_dayofweek(args, count, arena);
    return day.is_null() ? day : value_int((day.int_val + 5) % 7);
}
inline Value fn_mysql_quarter(const Value* args, uint16_t, Arena&) {
    int64_t us;
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    return value_int((p.month - 1) / 3 + 1);
}
inline Value fn_mysql_microsecond(const Value* args, uint16_t, Arena&) {
    if (args[0].tag == Value::TAG_TIME) return value_int(std::abs(args[0].time_val % 1000000));
    int64_t us;
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    return value_int(p.micros);
}
inline Value fn_mysql_date(const Value* args, uint16_t, Arena&) {
    int64_t us;
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    return value_date(datetime_parse::days_since_epoch(p.year, p.month, p.day));
}

inline Value fn_num_nulls(const Value* args, uint16_t count, Arena&) {
    uint16_t nulls = 0;
    for (uint16_t i = 0; i < count; ++i) nulls += args[i].is_null();
    return value_int(nulls);
}
inline Value fn_num_nonnulls(const Value* args, uint16_t count, Arena& arena) {
    return value_int(count - fn_num_nulls(args, count, arena).int_val);
}
inline Value fn_starts_with(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() || !args[1].is_string()) return value_null();
    const auto text = text_view(args[0]), prefix = text_view(args[1]);
    return value_bool(text.substr(0, prefix.size()) == prefix);
}
inline Value fn_mysql_crc32(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() && args[0].tag != Value::TAG_BYTES) return value_null();
    uint32_t crc = 0xffffffffu;
    for (unsigned char c : text_view(args[0])) {
        crc ^= c;
        for (unsigned bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0xedb88320u & (0u - (crc & 1u)));
    }
    return value_uint(crc ^ 0xffffffffu);
}
inline Value fn_mysql_ord(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string()) return value_null();
    auto s = text_view(args[0]);
    if (s.empty()) return value_int(0);
    unsigned char first = s[0];
    unsigned len = first < 0x80 ? 1 : first < 0xe0 ? 2 : first < 0xf0 ? 3 : 4;
    if (s.size() < len) return value_int(first);
    uint64_t out = first;
    for (unsigned i = 1; i < len; ++i) out = (out << 8) | static_cast<unsigned char>(s[i]);
    return value_uint(out);
}
inline Value fn_mysql_elt(const Value* args, uint16_t count, Arena&) {
    if (args[0].tag != Value::TAG_INT64 || args[0].int_val < 1 || args[0].int_val >= count) return value_null();
    const Value& result = args[args[0].int_val];
    return result.is_string() ? result : value_null();
}
inline Value fn_mysql_find_in_set(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() || !args[1].is_string()) return value_null();
    const auto needle = text_view(args[0]), list = text_view(args[1]);
    if (list.empty() || needle.find(',') != std::string_view::npos) return value_int(0);
    size_t start = 0;
    int64_t position = 1;
    while (true) {
        size_t end = list.find(',', start);
        if (list.substr(start, end == std::string_view::npos ? end : end - start) == needle) return value_int(position);
        if (end == std::string_view::npos) return value_int(0);
        start = end + 1;
        ++position;
    }
}
inline Value fn_mysql_substring_index(const Value* args, uint16_t, Arena&) {
    if (!args[0].is_string() || !args[1].is_string() || args[2].tag != Value::TAG_INT64) return value_null();
    const auto text = text_view(args[0]), delim = text_view(args[1]);
    int64_t count = args[2].int_val;
    if (!count || delim.empty()) return value_string({nullptr, 0});
    std::vector<size_t> positions;
    for (size_t pos = text.find(delim); pos != std::string_view::npos; pos = text.find(delim, pos + delim.size())) {
        positions.push_back(pos);
        if (count > 0 && static_cast<uint64_t>(count) == positions.size())
            return value_string({text.data(), static_cast<uint32_t>(pos)});
    }
    if (count > 0) return args[0];
    uint64_t offset = static_cast<uint64_t>(-(count + 1)) + 1;
    if (offset > positions.size()) return args[0];
    size_t start = positions[positions.size() - offset] + delim.size();
    return value_string({text.data() + start, static_cast<uint32_t>(text.size() - start)});
}

} // namespace sql_engine::functions
#endif
