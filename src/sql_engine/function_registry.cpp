#include "sql_engine/function_registry.h"
#include "sql_engine/functions/arithmetic.h"
#include "sql_engine/functions/comparison.h"
#include "sql_engine/functions/string.h"
#include "sql_engine/functions/datetime.h"
#include "sql_engine/functions/extra.h"
#include "sql_engine/functions/encoding.h"
#include "sql_engine/functions/mysql_extra.h"
#include "sql_engine/functions/pg_extra.h"
#include "sql_parser/common.h"

namespace sql_engine {

using sql_parser::Dialect;

namespace {

// Helper to construct a FunctionEntry inline
FunctionEntry entry(const char* name, SqlFunction fn, uint8_t min_args, uint8_t max_args) {
    return FunctionEntry{name, static_cast<uint32_t>(std::strlen(name)), fn, min_args, max_args};
}

template <Dialect D>
void register_arithmetic(FunctionRegistry<D>& reg) {
    reg.register_function(entry("ABS",      functions::fn_abs,      1, 1));
    reg.register_function(entry("CEIL",     functions::fn_ceil,     1, 1));
    reg.register_function(entry("CEILING",  functions::fn_ceil,     1, 1));
    reg.register_function(entry("FLOOR",    functions::fn_floor,    1, 1));
    reg.register_function(entry("ROUND",    functions::fn_round,    1, 2));
    reg.register_function(entry("TRUNCATE", functions::fn_truncate, 2, 2));
    reg.register_function(entry("MOD",      functions::fn_mod,      2, 2));
    reg.register_function(entry("POWER",    functions::fn_power,    2, 2));
    reg.register_function(entry("POW",      functions::fn_power,    2, 2));
    reg.register_function(entry("SQRT",     functions::fn_sqrt,     1, 1));
    reg.register_function(entry("SIGN",     functions::fn_sign,     1, 1));
}

template <Dialect D>
void register_comparison(FunctionRegistry<D>& reg) {
    reg.register_function(entry("COALESCE", functions::fn_coalesce, 1, 255));
    reg.register_function(entry("NULLIF",   functions::fn_nullif,   2, 2));
    reg.register_function(entry("LEAST",    functions::fn_least,    1, 255));
    reg.register_function(entry("GREATEST", functions::fn_greatest, 1, 255));
}

template <Dialect D>
void register_datetime(FunctionRegistry<D>& reg) {
    // Current time. All of these are non-deterministic (return different
    // values on repeated calls) and return temporal Value tags.
    reg.register_function(entry("NOW",               functions::fn_now<D>,         0, D == Dialect::MySQL ? 1 : 0));
    reg.register_function(entry("CURRENT_TIMESTAMP", functions::fn_now<D>,         0, 1));
    reg.register_function(entry("CURRENT_DATE",      functions::fn_current_date,   0, 0));
    reg.register_function(entry("CURDATE",           functions::fn_current_date,   0, 0));
    reg.register_function(entry("CURRENT_TIME",      functions::fn_current_time<D>, 0, 1));
    reg.register_function(entry("CURTIME",           functions::fn_current_time<D>, 0, D == Dialect::MySQL ? 1 : 0));

    // Component extractors. Accept DATE, DATETIME, TIMESTAMP, or a parseable
    // string; return INT64. Returns NULL for NULL or unparseable inputs.
    reg.register_function(entry("YEAR",   functions::fn_year,   1, 1));
    reg.register_function(entry("MONTH",  functions::fn_month,  1, 1));
    reg.register_function(entry("DAY",    functions::fn_day,    1, 1));
    reg.register_function(entry("DAYOFMONTH", functions::fn_day, 1, 1));  // MySQL alias
    reg.register_function(entry("HOUR",   functions::fn_hour,   1, 1));
    reg.register_function(entry("MINUTE", functions::fn_minute, 1, 1));
    reg.register_function(entry("SECOND", functions::fn_second, 1, 1));

    // Epoch conversion.
    reg.register_function(entry("UNIX_TIMESTAMP", functions::fn_unix_timestamp, 0, 1));
    reg.register_function(entry("FROM_UNIXTIME",  functions::fn_from_unixtime,  1, 1));

    // Date arithmetic (days between two dates).
    reg.register_function(entry("DATEDIFF", functions::fn_datediff, 2, 2));
}

template <Dialect D>
void register_string(FunctionRegistry<D>& reg) {
    reg.register_function(entry("CONCAT",      functions::fn_concat,      1, 255));
    reg.register_function(entry("CONCAT_WS",   functions::fn_concat_ws,   2, 255));
    reg.register_function(entry("LENGTH",      functions::fn_length,      1, 1));
    reg.register_function(entry("CHAR_LENGTH", functions::fn_char_length, 1, 1));
    reg.register_function(entry("UPPER",       functions::fn_upper,       1, 1));
    reg.register_function(entry("UCASE",       functions::fn_upper,       1, 1));
    reg.register_function(entry("LOWER",       functions::fn_lower,       1, 1));
    reg.register_function(entry("LCASE",       functions::fn_lower,       1, 1));
    reg.register_function(entry("SUBSTRING",   functions::fn_substring,   2, 3));
    reg.register_function(entry("SUBSTR",      functions::fn_substring,   2, 3));
    reg.register_function(entry("TRIM",        functions::fn_trim,        1, 1));
    reg.register_function(entry("LTRIM",       functions::fn_ltrim,       1, 1));
    reg.register_function(entry("RTRIM",       functions::fn_rtrim,       1, 1));
    reg.register_function(entry("REPLACE",     functions::fn_replace,     3, 3));
    reg.register_function(entry("REVERSE",     functions::fn_reverse,     1, 1));
    reg.register_function(entry("LEFT",        D == Dialect::MySQL ? functions::fn_left : functions::fn_pg_left, 2, 2));
    reg.register_function(entry("RIGHT",       D == Dialect::MySQL ? functions::fn_right : functions::fn_pg_right, 2, 2));
    reg.register_function(entry("LPAD",        functions::fn_lpad,        3, 3));
    reg.register_function(entry("RPAD",        functions::fn_rpad,        3, 3));
    reg.register_function(entry("REPEAT",      functions::fn_repeat,      2, 2));
    reg.register_function(entry("SPACE",       functions::fn_space,       1, 1));
}

template <Dialect D>
void register_extra_functions(FunctionRegistry<D>& reg) {
    reg.register_function(entry("ACOS", functions::fn_math<D, std::acos>, 1, 1));
    reg.register_function(entry("ASIN", functions::fn_math<D, std::asin>, 1, 1));
    reg.register_function(entry("ATAN", functions::fn_atan<D>, 1, D == Dialect::MySQL ? 2 : 1));
    reg.register_function(entry("ATAN2", functions::fn_atan2<D>, 2, 2));
    reg.register_function(entry("COS", functions::fn_math<D, std::cos>, 1, 1));
    reg.register_function(entry("COT", functions::fn_math<D, functions::cotangent>, 1, 1));
    reg.register_function(entry("SIN", functions::fn_math<D, std::sin>, 1, 1));
    reg.register_function(entry("TAN", functions::fn_math<D, std::tan>, 1, 1));
    reg.register_function(entry("EXP", functions::fn_math<D, std::exp>, 1, 1));
    reg.register_function(entry("LN", functions::fn_math<D, std::log>, 1, 1));
    reg.register_function(entry("LOG", functions::fn_log<D>, 1, 2));
    reg.register_function(entry("LOG10", functions::fn_math<D, std::log10>, 1, 1));
    reg.register_function(entry("DEGREES", functions::fn_math<D, functions::degrees>, 1, 1));
    reg.register_function(entry("RADIANS", functions::fn_math<D, functions::radians>, 1, 1));
    reg.register_function(entry("PI", functions::fn_pi, 0, 0));
    reg.register_function(entry("CHARACTER_LENGTH", functions::fn_char_length, 1, 1));
    reg.register_function(entry("OCTET_LENGTH", functions::fn_octet_length, 1, 1));
    reg.register_function(entry("BIT_LENGTH", functions::fn_bit_length, 1, 1));
}

} // anonymous namespace

// ----- MySQL register_builtins -----

template <>
void FunctionRegistry<Dialect::MySQL>::register_builtins() {
    register_arithmetic(*this);
    register_comparison(*this);
    register_string(*this);
    register_datetime(*this);
    register_extra_functions(*this);

    // MySQL-specific
    register_function(entry("IFNULL", functions::fn_ifnull, 2, 2));
    register_function(entry("IF",     functions::fn_if,     3, 3));
    register_function(entry("ASCII", functions::fn_ascii, 1, 1));
    register_function(entry("BIN", functions::fn_bin, 1, 1));
    register_function(entry("BIT_COUNT", functions::fn_bit_count, 1, 1));
    register_function(entry("HEX", functions::fn_hex, 1, 1));
    register_function(entry("UNHEX", functions::fn_unhex, 1, 1));
    register_function(entry("INSTR", functions::fn_instr, 2, 2));
    register_function(entry("LOCATE", functions::fn_locate, 2, 3));
    register_function(entry("POSITION", functions::fn_locate, 2, 2));
    register_function(entry("STRCMP", functions::fn_strcmp, 2, 2));
    register_function(entry("MID", functions::fn_substring, 2, 3));
    register_function(entry("LOG2", functions::fn_math<Dialect::MySQL, functions::log2_value>, 1, 1));
    register_function(entry("DAYOFYEAR", functions::fn_mysql_dayofyear, 1, 1));
    register_function(entry("DAYOFWEEK", functions::fn_mysql_dayofweek, 1, 1));
    register_function(entry("WEEKDAY", functions::fn_mysql_weekday, 1, 1));
    register_function(entry("QUARTER", functions::fn_mysql_quarter, 1, 1));
    register_function(entry("MICROSECOND", functions::fn_mysql_microsecond, 1, 1));
    register_function(entry("DATE", functions::fn_mysql_date, 1, 1));
    register_function(entry("CRC32", functions::fn_mysql_crc32, 1, 1));
    register_function(entry("ORD", functions::fn_mysql_ord, 1, 1));
    register_function(entry("ELT", functions::fn_mysql_elt, 2, 255));
    register_function(entry("FIND_IN_SET", functions::fn_mysql_find_in_set, 2, 2));
    register_function(entry("SUBSTRING_INDEX", functions::fn_mysql_substring_index, 3, 3));
    register_function(entry("ISNULL", functions::fn_mysql_isnull, 1, 1));
    register_function(entry("INTERVAL", functions::fn_mysql_interval, 2, 255));
    register_function(entry("CHAR", functions::fn_mysql_char, 1, 255));
    register_function(entry("INSERT", functions::fn_mysql_insert, 4, 4));
    register_function(entry("MAKE_SET", functions::fn_mysql_make_set, 2, 255));
    register_function(entry("EXPORT_SET", functions::fn_mysql_export_set, 3, 5));
    register_function(entry("QUOTE", functions::fn_mysql_quote, 1, 1));
    register_function(entry("FIELD", functions::fn_mysql_field, 2, 255));
    register_function(entry("MAKEDATE", functions::fn_mysql_makedate, 2, 2));
    register_function(entry("MAKETIME", functions::fn_mysql_maketime, 3, 3));
    register_function(entry("LAST_DAY", functions::fn_mysql_last_day, 1, 1));
    register_function(entry("SEC_TO_TIME", functions::fn_mysql_sec_to_time, 1, 1));
    register_function(entry("TIME_TO_SEC", functions::fn_mysql_time_to_sec, 1, 1));
    register_function(entry("TO_BASE64", functions::fn_to_base64, 1, 1));
    register_function(entry("FROM_BASE64", functions::fn_from_base64, 1, 1));
}

// ----- PostgreSQL register_builtins -----

template <>
void FunctionRegistry<Dialect::PostgreSQL>::register_builtins() {
    register_arithmetic(*this);
    register_comparison(*this);
    register_string(*this);
    register_datetime(*this);
    register_extra_functions(*this);
    register_function(entry("ASCII", functions::fn_pg_ascii, 1, 1));
    register_function(entry("CHR", functions::fn_chr, 1, 1));
    register_function(entry("STRPOS", functions::fn_instr, 2, 2));
    register_function(entry("POSITION", functions::fn_locate, 2, 2));
    register_function(entry("SPLIT_PART", functions::fn_split_part, 3, 3));
    register_function(entry("CBRT", functions::fn_math<Dialect::PostgreSQL, functions::cbrt_value>, 1, 1));
    register_function(entry("TRUNC", functions::fn_pg_trunc, 1, 2));
    register_function(entry("CARDINALITY", functions::fn_cardinality, 1, 1));
    register_function(entry("ARRAY_LENGTH", functions::fn_array_length, 2, 2));
    register_function(entry("ARRAY_LOWER", functions::fn_array_lower, 2, 2));
    register_function(entry("ARRAY_UPPER", functions::fn_array_upper, 2, 2));
    register_function(entry("ARRAY_NDIMS", functions::fn_array_ndims, 1, 1));
    register_function(entry("ARRAY_POSITION", functions::fn_array_position, 2, 3));
    register_function(entry("QUOTE_LITERAL", functions::fn_quote_literal, 1, 1));
    register_function(entry("QUOTE_NULLABLE", functions::fn_quote_nullable, 1, 1));
    register_function(entry("SINH", functions::fn_math<Dialect::PostgreSQL, std::sinh>, 1, 1));
    register_function(entry("COSH", functions::fn_math<Dialect::PostgreSQL, std::cosh>, 1, 1));
    register_function(entry("TANH", functions::fn_math<Dialect::PostgreSQL, std::tanh>, 1, 1));
    register_function(entry("ASINH", functions::fn_math<Dialect::PostgreSQL, std::asinh>, 1, 1));
    register_function(entry("ACOSH", functions::fn_math<Dialect::PostgreSQL, std::acosh>, 1, 1));
    register_function(entry("ATANH", functions::fn_math<Dialect::PostgreSQL, std::atanh>, 1, 1));
    register_function(entry("NUM_NULLS", functions::fn_num_nulls, 1, 255));
    register_function(entry("NUM_NONNULLS", functions::fn_num_nonnulls, 1, 255));
    register_function(entry("STARTS_WITH", functions::fn_starts_with, 2, 2));

    register_function(entry("GCD", functions::fn_pg_gcd, 2, 2));
    register_function(entry("LCM", functions::fn_pg_lcm, 2, 2));
    register_function(entry("DIV", functions::fn_pg_div, 2, 2));
    register_function(entry("SIND", functions::fn_math<Dialect::PostgreSQL, functions::sin_degrees>, 1, 1));
    register_function(entry("COSD", functions::fn_math<Dialect::PostgreSQL, functions::cos_degrees>, 1, 1));
    register_function(entry("TAND", functions::fn_pg_degrees_math<functions::tan_degrees>, 1, 1));
    register_function(entry("COTD", functions::fn_pg_degrees_math<functions::cot_degrees>, 1, 1));
    register_function(entry("ASIND", functions::fn_math<Dialect::PostgreSQL, functions::asin_degrees>, 1, 1));
    register_function(entry("ACOSD", functions::fn_math<Dialect::PostgreSQL, functions::acos_degrees>, 1, 1));
    register_function(entry("ATAND", functions::fn_math<Dialect::PostgreSQL, functions::atan_degrees>, 1, 1));
    register_function(entry("ATAN2D", functions::fn_pg_atan2d, 2, 2));
    register_function(entry("TO_HEX", functions::fn_to_hex, 1, 1));
    register_function(entry("ENCODE", functions::fn_pg_encode, 2, 2));
    register_function(entry("DECODE", functions::fn_pg_decode, 2, 2));
    register_function(entry("GET_BYTE", functions::fn_pg_byte_access<false, false>, 2, 2));
    register_function(entry("SET_BYTE", functions::fn_pg_byte_access<false, true>, 3, 3));
    register_function(entry("GET_BIT", functions::fn_pg_byte_access<true, false>, 2, 2));
    register_function(entry("SET_BIT", functions::fn_pg_byte_access<true, true>, 3, 3));
    register_function(entry("BIT_COUNT", functions::fn_pg_bit_count, 1, 1));
    register_function(entry("ARRAY_APPEND", functions::fn_array_push<false>, 2, 2));
    register_function(entry("ARRAY_PREPEND", functions::fn_array_push<true>, 2, 2));
    register_function(entry("ARRAY_CAT", functions::fn_array_cat, 2, 2));
    register_function(entry("ARRAY_REMOVE", functions::fn_array_edit<false>, 2, 2));
    register_function(entry("ARRAY_REPLACE", functions::fn_array_edit<true>, 3, 3));
    register_function(entry("ARRAY_POSITIONS", functions::fn_array_positions, 2, 2));
    register_function(entry("TRIM_ARRAY", functions::fn_array_trim, 2, 2));
    register_function(entry("MAKE_DATE", functions::fn_pg_make_date, 3, 3));
    register_function(entry("MAKE_TIME", functions::fn_pg_make_time, 3, 3));
    // No IFNULL or IF in PostgreSQL
}

// Explicit template instantiations
template class FunctionRegistry<Dialect::MySQL>;
template class FunctionRegistry<Dialect::PostgreSQL>;

} // namespace sql_engine
