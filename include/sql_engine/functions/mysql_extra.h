#ifndef SQL_ENGINE_FUNCTIONS_MYSQL_EXTRA_H
#define SQL_ENGINE_FUNCTIONS_MYSQL_EXTRA_H

#include "sql_engine/functions/extra.h"

namespace sql_engine::functions {

inline bool integer_bits(const Value& value, uint64_t& bits) {
    if (value.tag == Value::TAG_INT64) bits = static_cast<uint64_t>(value.int_val);
    else if (value.tag == Value::TAG_UINT64) bits = value.uint_val;
    else return false;
    return true;
}

inline Value fn_mysql_isnull(const Value* args, uint16_t, Arena&) {
    return value_int(args[0].is_null());
}
inline Value fn_mysql_interval(const Value* args, uint16_t count, Arena&) {
    if (args[0].is_null()) return value_int(-1);
    if (!args[0].is_numeric()) return value_null();
    for (uint16_t i = 1; i < count; ++i) {
        if (!args[i].is_numeric()) return value_null();
        if (args[0].tag == Value::TAG_INT64 && args[i].tag == Value::TAG_INT64) {
            if (args[0].int_val < args[i].int_val) return value_int(i - 1);
        } else if (args[0].to_double() < args[i].to_double()) return value_int(i - 1);
    }
    return value_int(count - 1);
}

inline Value fn_mysql_char(const Value* args, uint16_t count, Arena& arena) {
    // Native CHAR emits at most four big-endian bytes per integer and ignores NULL.
    auto* out = static_cast<char*>(arena.allocate(static_cast<size_t>(count) * 4));
    if (!out) return value_null();
    uint32_t pos = 0;
    for (uint16_t i = 0; i < count; ++i) {
        if (args[i].is_null()) continue;
        uint64_t bits;
        if (!integer_bits(args[i], bits)) return value_null();
        uint32_t n = static_cast<uint32_t>(bits);
        unsigned shift = 24;
        while (shift && !(n >> shift)) shift -= 8;
        do {
            out[pos++] = static_cast<char>(n >> shift);
            if (!shift) break;
            shift -= 8;
        } while (true);
    }
    return value_bytes({out, pos});
}

inline size_t advance_characters(std::string_view text, size_t start, uint64_t count) {
    while (start < text.size() && count) {
        ++start;
        while (start < text.size() && (static_cast<unsigned char>(text[start]) & 0xc0) == 0x80) ++start;
        --count;
    }
    return start;
}

inline Value fn_mysql_insert(const Value* args, uint16_t, Arena& arena) {
    if (!args[0].is_string() || !args[3].is_string() || args[1].tag != Value::TAG_INT64 ||
        args[2].tag != Value::TAG_INT64) return value_null();
    const auto input = text_view(args[0]), replacement = text_view(args[3]);
    if (args[1].int_val <= 0) return args[0];
    size_t begin = advance_characters(input, 0, static_cast<uint64_t>(args[1].int_val - 1));
    if (begin == input.size()) return args[0];
    size_t end = advance_characters(input, begin, static_cast<uint64_t>(args[2].int_val));
    uint64_t total = begin + static_cast<uint64_t>(replacement.size()) + input.size() - end;
    if (!total) return value_string({nullptr, 0});
    if (total > UINT32_MAX) return value_null();
    auto* out = static_cast<char*>(arena.allocate(total));
    if (!out) return value_null();
    if (begin) std::memcpy(out, input.data(), begin);
    if (!replacement.empty()) std::memcpy(out + begin, replacement.data(), replacement.size());
    if (end < input.size()) std::memcpy(out + begin + replacement.size(), input.data() + end, input.size() - end);
    return value_string({out, static_cast<uint32_t>(total)});
}

inline Value fn_mysql_make_set(const Value* args, uint16_t count, Arena& arena) {
    uint64_t bits;
    if (!integer_bits(args[0], bits)) return value_null();
    Value strings[65]{};
    strings[0] = value_string({",", 1});
    uint16_t used = 1;
    for (uint16_t i = 1; i < count && i <= 64; ++i) {
        if (!(bits & (uint64_t{1} << (i-1))) || args[i].is_null()) continue;
        if (!args[i].is_string()) return value_null();
        strings[used++] = args[i];
    }
    // CONCAT_WS's total length is 32-bit. Check the bound before invoking it.
    uint64_t total = used > 1 ? used - 2 : 0;
    for (uint16_t i = 1; i < used; ++i) total += strings[i].str_val.len;
    if (total > UINT32_MAX) return value_null();
    return used == 1 ? value_string({nullptr, 0}) : fn_concat_ws(strings, used, arena);
}

inline Value fn_mysql_export_set(const Value* args, uint16_t count, Arena& arena) {
    uint64_t bits, number = 64;
    if (!integer_bits(args[0], bits) || !args[1].is_string() || !args[2].is_string()) return value_null();
    if (count == 5 && !integer_bits(args[4], number)) return value_null();
    Value separator = count >= 4 ? args[3] : value_string({",", 1});
    if (!separator.is_string()) return value_null();
    number = std::min<uint64_t>(64, number);
    if (!number) return value_string({nullptr, 0});
    Value strings[65]{}; strings[0] = separator;
    uint64_t total = (number - 1) * separator.str_val.len;
    for (unsigned i = 0; i < number; ++i) {
        strings[i+1] = args[(bits >> i) & 1 ? 1 : 2];
        total += strings[i+1].str_val.len;
    }
    if (total > UINT32_MAX) return value_null();
    return fn_concat_ws(strings, static_cast<uint16_t>(number + 1), arena);
}

inline Value fn_mysql_quote(const Value* args, uint16_t, Arena& arena) {
    if (args[0].is_null()) return value_string({"NULL", 4});
    if (!args[0].is_string() && args[0].tag != Value::TAG_BYTES) return value_null();
    auto input = text_view(args[0]);
    uint64_t total = 2;
    for (char c : input) total += c == '\'' || c == '\\' || c == '\0' || c == '\x1a' ? 2 : 1;
    if (total > UINT32_MAX) return value_null();
    auto* out = static_cast<char*>(arena.allocate(total));
    if (!out) return value_null();
    size_t pos = 0;
    out[pos++] = '\'';
    for (char c : input) {
        if (c == '\'' || c == '\\' || c == '\0' || c == '\x1a') out[pos++] = '\\';
        out[pos++] = c == '\0' ? '0' : c == '\x1a' ? 'Z' : c;
    }
    out[pos++] = '\'';
    return value_string({out, static_cast<uint32_t>(pos)});
}

inline Value fn_mysql_field(const Value* args, uint16_t count, Arena&) {
    if (args[0].is_null()) return value_int(0);
    bool strings = args[0].is_string(), numbers = args[0].is_numeric();
    for (uint16_t i = 1; i < count; ++i) {
        if (args[i].is_null()) continue;
        strings &= args[i].is_string(); numbers &= args[i].is_numeric();
    }
    if (!strings && !numbers) return value_null();
    for (uint16_t i = 1; i < count; ++i) {
        if (args[i].is_null()) continue;
        if (strings ? args[0].str_val == args[i].str_val :
            args[0].tag == Value::TAG_INT64 && args[i].tag == Value::TAG_INT64 ? args[0].int_val == args[i].int_val :
            args[0].to_double() == args[i].to_double()) return value_int(i);
    }
    return value_int(0);
}

inline Value fn_mysql_makedate(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_INT64 || args[1].tag != Value::TAG_INT64) return value_null();
    int64_t year = args[0].int_val, day = args[1].int_val;
    if (year < 0 || year > 9999 || day < 1 || day > 3660000) return value_null();
    if (year < 100) year += year < 70 ? 2000 : 1900;
    int64_t days = datetime_parse::days_since_epoch(static_cast<int>(year), 1, 1) + day - 1;
    if (days > datetime_parse::days_since_epoch(9999, 12, 31)) return value_null();
    return value_date(static_cast<int32_t>(days));
}

inline Value fn_mysql_last_day(const Value* args, uint16_t, Arena&) {
    int64_t us;
    if (args[0].tag == Value::TAG_DATE) {
        constexpr int64_t days_limit = INT64_MAX / 86400000000LL;
        if (args[0].date_val < -days_limit || args[0].date_val > days_limit) return value_null();
    }
    if (!value_to_us_since_epoch(args[0], us)) return value_null();
    CalendarParts p; extract_calendar(us, p);
    if (p.year < 1 || p.year > 9999) return value_null();
    // The existing temporal coercion normalizes invalid dates. Check the
    // original day for the canonical date/string format before accepting it.
    if (args[0].is_string()) {
        auto text = text_view(args[0]);
        if (text.size() < 10 || text[4] != '-' || text[7] != '-') return value_null();
        char canonical[16];
        datetime_parse::format_date(datetime_parse::days_since_epoch(p.year, p.month, p.day), canonical, sizeof(canonical));
        if (text.substr(0, 10) != std::string_view(canonical, 10)) return value_null();
    }
    return value_date(datetime_parse::days_since_epoch(p.year + (p.month == 12), p.month % 12 + 1, 1) - 1);
}

inline Value fn_mysql_sec_to_time(const Value* args, uint16_t, Arena& arena) {
    auto sec = numeric_argument<Dialect::MySQL>(args[0], arena);
    if (sec.is_null() || !std::isfinite(sec.double_val)) return value_null();
    constexpr double limit = 838 * 3600 + 59 * 60 + 59;
    return value_time(static_cast<int64_t>(std::round(std::clamp(sec.double_val, -limit, limit) * 1000000)));
}
inline Value fn_mysql_maketime(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_INT64 || args[1].tag != Value::TAG_INT64) return value_null();
    auto second = numeric_argument<Dialect::MySQL>(args[2], arena);
    int64_t hour = args[0].int_val, minute = args[1].int_val;
    if (minute < 0 || minute > 59 || second.is_null() || !std::isfinite(second.double_val) ||
        second.double_val < 0 || second.double_val >= 60) return value_null();
    constexpr int64_t limit = (838 * 3600 + 59 * 60 + 59) * 1000000LL;
    if (hour < -838 || hour > 838) return value_time(hour < 0 ? -limit : limit);
    int64_t magnitude = (std::abs(hour) * 3600 + minute * 60) * 1000000LL +
        static_cast<int64_t>(std::round(second.double_val * 1000000));
    magnitude = std::min(magnitude, limit);
    return value_time(hour < 0 ? -magnitude : magnitude);
}
inline Value fn_mysql_time_to_sec(const Value* args, uint16_t, Arena&) {
    if (args[0].is_string()) {
        auto input = text_view(args[0]);
        if (input.empty() || input.size() > 18) return value_null();
        size_t pos = input[0] == '-' || input[0] == '+' ? 1 : 0;
        auto read_digits = [&](unsigned maximum, unsigned& result) {
            unsigned digits = 0;
            result = 0;
            while (digits < maximum && pos < input.size() && input[pos] >= '0' && input[pos] <= '9') {
                result = result * 10 + input[pos++] - '0';
                ++digits;
            }
            return digits != 0;
        };
        unsigned hour, minute, second;
        if (!read_digits(3, hour) || pos == input.size() || input[pos++] != ':' ||
            !read_digits(2, minute) || pos == input.size() || input[pos++] != ':' ||
            !read_digits(2, second) || hour > 838 || minute > 59 || second > 59) return value_null();
        double fraction = 0;
        if (pos < input.size()) {
            if (input[pos++] != '.') return value_null();
            size_t start = pos;
            unsigned micros;
            if (!read_digits(6, micros)) return value_null();
            fraction = micros / std::pow(10.0, pos - start);
        }
        if (pos != input.size()) return value_null();
        double result = hour * 3600 + minute * 60 + second + fraction;
        return value_double(input[0] == '-' ? -result : result);
    }
    if (args[0].tag == Value::TAG_TIME) return value_double(args[0].time_val / 1000000.0);
    if (args[0].tag == Value::TAG_DATETIME || args[0].tag == Value::TAG_TIMESTAMP) {
        CalendarParts p; extract_calendar(args[0].tag == Value::TAG_DATETIME ? args[0].datetime_val : args[0].timestamp_val, p);
        return value_double(p.hour * 3600 + p.minute * 60 + p.second + p.micros / 1000000.0);
    }
    return value_null();
}

} // namespace sql_engine::functions
#endif
