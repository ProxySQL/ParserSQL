#ifndef SQL_ENGINE_FUNCTIONS_PG_EXTRA_H
#define SQL_ENGINE_FUNCTIONS_PG_EXTRA_H

#include "sql_engine/functions/extra.h"
#include <numeric>

namespace sql_engine::functions {

inline uint64_t unsigned_magnitude(int64_t n) {
    return n < 0 ? uint64_t{0} - static_cast<uint64_t>(n) : static_cast<uint64_t>(n);
}
inline Value fn_pg_gcd(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_INT64 || args[1].tag != Value::TAG_INT64) return value_null();
    const uint64_t result = std::gcd(unsigned_magnitude(args[0].int_val), unsigned_magnitude(args[1].int_val));
    return result <= INT64_MAX ? value_int(static_cast<int64_t>(result)) : value_null();
}
inline Value fn_pg_lcm(const Value* args, uint16_t, Arena&) {
    if (args[0].tag != Value::TAG_INT64 || args[1].tag != Value::TAG_INT64) return value_null();
    const uint64_t a = unsigned_magnitude(args[0].int_val), b = unsigned_magnitude(args[1].int_val);
    if (!a || !b) return value_int(0);
    const uint64_t factor = a / std::gcd(a, b);
    return factor <= INT64_MAX / b ? value_int(static_cast<int64_t>(factor * b)) : value_null();
}
inline Value fn_pg_div(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag == Value::TAG_INT64 && args[1].tag == Value::TAG_INT64) {
        if (!args[1].int_val || (args[0].int_val == INT64_MIN && args[1].int_val == -1)) return value_null();
        return value_int(args[0].int_val / args[1].int_val);
    }
    auto a = numeric_argument<Dialect::PostgreSQL>(args[0], arena), b = numeric_argument<Dialect::PostgreSQL>(args[1], arena);
    if (a.is_null() || b.is_null() || b.double_val == 0) return value_null();
    const double result = std::trunc(a.double_val / b.double_val);
    return std::isfinite(result) ? value_double(result) : value_null();
}

// Reduce to a quadrant first so multiples of 90 degrees have exact values.
inline double sin_degrees(double value) {
    if (!std::isfinite(value)) return std::numeric_limits<double>::quiet_NaN();
    double x = std::remainder(value, 360.0);
    if (x > 90) x = 180 - x;
    if (x < -90) x = -180 - x;
    if (x == 90 || x == -90) return std::copysign(1.0, x);
    if (x == 30 || x == -30) return std::copysign(0.5, x);
    return std::sin(radians(x));
}
inline double cos_degrees(double value) {
    if (!std::isfinite(value)) return std::numeric_limits<double>::quiet_NaN();
    return sin_degrees(90 - std::remainder(value, 360.0));
}
inline double tan_degrees(double value) {
    const double x = std::remainder(value, 180.0);
    if (x == 45 || x == -45) return std::copysign(1.0, x);
    return sin_degrees(x) / cos_degrees(x);
}
inline double cot_degrees(double value) {
    return 1.0 / tan_degrees(value);
}
inline double asin_degrees(double value) {
    if (value == 0.5 || value == -0.5) return std::copysign(30.0, value);
    return degrees(std::asin(value));
}
inline double acos_degrees(double value) {
    if (value == 0.5) return 60;
    if (value == -0.5) return 120;
    return degrees(std::acos(value));
}
inline double atan_degrees(double value) { return degrees(std::atan(value)); }
template <double (*Operation)(double)>
inline Value fn_pg_degrees_math(const Value* args, uint16_t, Arena& arena) {
    auto arg = numeric_argument<Dialect::PostgreSQL>(args[0], arena);
    if (arg.is_null() || !std::isfinite(arg.double_val)) return value_null();
    const double result = Operation(arg.double_val);
    return std::isnan(result) ? value_null() : value_double(result);
}
inline Value fn_pg_atan2d(const Value* args, uint16_t count, Arena& arena) {
    auto result = fn_atan2<Dialect::PostgreSQL>(args, count, arena);
    return result.is_null() ? result : value_double(degrees(result.double_val));
}

inline Value fn_to_hex(const Value* args, uint16_t count, Arena& arena) {
    if (args[0].tag != Value::TAG_INT64 && args[0].tag != Value::TAG_UINT64) return value_null();
    Value hex = fn_hex(args, count, arena);
    return hex.is_null() ? hex : fn_lower(&hex, 1, arena);
}

// The engine's bytea representation numbers bits from the least significant
// bit of each byte, as PostgreSQL does for bytea (as distinct from bit strings).
template <bool Bit, bool Set>
inline Value fn_pg_byte_access(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_BYTES || args[1].tag != Value::TAG_INT64 || args[1].int_val < 0)
        return value_null();
    uint64_t index = static_cast<uint64_t>(args[1].int_val);
    const uint64_t offset = Bit ? index / 8 : index;
    const auto input = text_view(args[0]);
    if (offset >= input.size()) return value_null();
    unsigned char byte = input[offset];
    if constexpr (!Set) return value_int(Bit ? (byte >> (index % 8)) & 1 : byte);
    if constexpr (Set) {
        if (args[2].tag != Value::TAG_INT64 || args[2].int_val < 0 || args[2].int_val > (Bit ? 1 : 255))
            return value_null();
        auto* out = static_cast<char*>(arena.allocate(input.size()));
        if (!out) return value_null();
        std::memcpy(out, input.data(), input.size());
        if constexpr (Bit) {
            unsigned mask = 1u << (index % 8);
            out[offset] = static_cast<char>((byte & ~mask) | (args[2].int_val ? mask : 0));
        } else out[offset] = static_cast<char>(args[2].int_val);
        return value_bytes({out, static_cast<uint32_t>(input.size())});
    }
}
inline Value fn_pg_bit_count(const Value* args, uint16_t count, Arena& arena) {
    return args[0].tag == Value::TAG_BYTES ? fn_bit_count(args, count, arena) : value_null();
}

// Only one-dimensional, one-based arrays are represented by this engine.
inline bool flat_array(const Value& value) {
    if (value.tag != Value::TAG_ARRAY || !value.compound_val) return false;
    const auto& a = *value.compound_val;
    for (uint32_t i = 0; i < a.count; ++i) if (a.elements[i].is_compound()) return false;
    return true;
}
inline Value allocate_array(Arena& arena, uint64_t count) {
    if (count > UINT32_MAX || count > SIZE_MAX / sizeof(Value)) return value_null();
    auto* out = arena.allocate_typed<CompoundValueData>();
    if (!out) return value_null();
    out->count = static_cast<uint32_t>(count);
    out->elements = count ? static_cast<Value*>(arena.allocate(count * sizeof(Value))) : nullptr;
    if (count && !out->elements) return value_null();
    for (uint32_t i = 0; i < count; ++i) new (&out->elements[i]) Value(value_null());
    Value result{}; result.tag = Value::TAG_ARRAY; result.compound_val = out;
    return result;
}
inline void copy_array_elements(Value* dest, const Value& source) {
    if (source.is_null()) return;
    for (uint32_t i = 0; i < source.compound_val->count; ++i) dest[i] = source.compound_val->elements[i];
}
inline uint32_t array_count(const Value& value) { return value.is_null() ? 0 : value.compound_val->count; }
template <bool Prepend>
inline Value fn_array_push(const Value* args, uint16_t, Arena& arena) {
    const Value& array = args[Prepend ? 1 : 0];
    const Value& element = args[Prepend ? 0 : 1];
    if ((!array.is_null() && !flat_array(array)) || element.is_compound()) return value_null();
    uint32_t count = array_count(array);
    auto result = allocate_array(arena, static_cast<uint64_t>(count) + 1);
    if (result.is_null()) return result;
    auto* dest = result.compound_val->elements;
    copy_array_elements(dest + (Prepend ? 1 : 0), array);
    dest[Prepend ? 0 : count] = element;
    return result;
}
inline Value fn_array_cat(const Value* args, uint16_t, Arena& arena) {
    if ((!args[0].is_null() && !flat_array(args[0])) || (!args[1].is_null() && !flat_array(args[1]))) return value_null();
    if (args[0].is_null()) return args[1];
    if (args[1].is_null()) return args[0];
    uint32_t first = array_count(args[0]);
    auto result = allocate_array(arena, static_cast<uint64_t>(first) + array_count(args[1]));
    if (result.is_null() || !result.compound_val->count) return result;
    auto* dest = result.compound_val->elements;
    copy_array_elements(dest, args[0]);
    copy_array_elements(dest + first, args[1]);
    return result;
}
inline Value fn_array_trim(const Value* args, uint16_t, Arena& arena) {
    if (!flat_array(args[0]) || args[1].tag != Value::TAG_INT64 || args[1].int_val < 0 ||
        static_cast<uint64_t>(args[1].int_val) > array_count(args[0])) return value_null();
    uint32_t count = array_count(args[0]) - args[1].int_val;
    auto result = allocate_array(arena, count);
    if (result.is_null()) return result;
    for (uint32_t i = 0; i < count; ++i) result.compound_val->elements[i] = args[0].compound_val->elements[i];
    return result;
}
template <bool Replace>
inline Value fn_array_edit(const Value* args, uint16_t, Arena& arena) {
    if (!flat_array(args[0]) || args[1].is_compound()) return value_null();
    if constexpr (Replace) if (args[2].is_compound()) return value_null();
    const auto& input = *args[0].compound_val;
    uint32_t count = input.count;
    if constexpr (!Replace) {
        for (uint32_t i = 0; i < input.count; ++i) if (same_array_element(input.elements[i], args[1])) --count;
    }
    auto result = allocate_array(arena, count);
    if (result.is_null()) return result;
    uint32_t pos = 0;
    for (uint32_t i = 0; i < input.count; ++i) {
        bool match = same_array_element(input.elements[i], args[1]);
        if constexpr (Replace) result.compound_val->elements[pos++] = match ? args[2] : input.elements[i];
        else if (!match) result.compound_val->elements[pos++] = input.elements[i];
    }
    return result;
}
inline Value fn_array_positions(const Value* args, uint16_t, Arena& arena) {
    if (!flat_array(args[0]) || args[1].is_compound()) return value_null();
    const auto& input = *args[0].compound_val;
    uint32_t count = 0;
    for (uint32_t i = 0; i < input.count; ++i) count += same_array_element(input.elements[i], args[1]);
    auto result = allocate_array(arena, count);
    if (result.is_null()) return result;
    uint32_t pos = 0;
    for (uint32_t i = 0; i < input.count; ++i)
        if (same_array_element(input.elements[i], args[1])) result.compound_val->elements[pos++] = value_int(static_cast<int64_t>(i) + 1);
    return result;
}

inline Value fn_pg_make_date(const Value* args, uint16_t, Arena&) {
    for (unsigned i = 0; i < 3; ++i) if (args[i].tag != Value::TAG_INT64) return value_null();
    int64_t y = args[0].int_val, m = args[1].int_val, d = args[2].int_val;
    // Use the range common to the engine's temporal conversions.
    if (y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 || d > 31) return value_null();
    int32_t days = datetime_parse::days_since_epoch(y, m, d);
    int year, month, day;
    datetime_parse::days_to_ymd(days, year, month, day);
    return year == y && month == m && day == d ? value_date(days) : value_null();
}
inline Value fn_pg_make_time(const Value* args, uint16_t, Arena& arena) {
    if (args[0].tag != Value::TAG_INT64 || args[1].tag != Value::TAG_INT64) return value_null();
    int64_t hour = args[0].int_val, minute = args[1].int_val;
    auto second = numeric_argument<Dialect::PostgreSQL>(args[2], arena);
    if (hour < 0 || hour > 24 || minute < 0 || minute > 59 || second.is_null() ||
        !std::isfinite(second.double_val) || second.double_val < 0 || second.double_val > 60) return value_null();
    if (hour == 24 && (minute || second.double_val != 0)) return value_null();
    auto us = (hour * 3600 + minute * 60) * 1000000 + static_cast<int64_t>(std::round(second.double_val * 1000000));
    return us <= 86400000000LL ? value_time(us) : value_null();
}

} // namespace sql_engine::functions
#endif
