#ifndef SQL_PARSER_MYSQL_STRING_LITERAL_H
#define SQL_PARSER_MYSQL_STRING_LITERAL_H

#include "sql_parser/mysql_statement_shape.h"

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace sql_parser {
namespace detail {

// Walk the bytes between an already identified pair of delimiters. A byte
// consumer can materialize the value or discard it for a count-only check.
template<bool RequireAscii, typename AppendByte>
std::optional<std::size_t> decode_mysql_string_body(std::string_view raw, char quote,
                                                   bool backslash_escapes, AppendByte append_byte) {
    std::size_t bytes = 0;
    for (std::size_t i = 0; i < raw.size(); ++i) {
        char byte = raw[i];
        if (byte == '\\' && backslash_escapes) {
            if (++i == raw.size()) return std::nullopt;
            byte = raw[i];
            switch (byte) {
            case '0': byte = '\0'; break;
            case 'b': byte = '\b'; break;
            case 'n': byte = '\n'; break;
            case 'r': byte = '\r'; break;
            case 't': byte = '\t'; break;
            case 'Z': byte = '\x1a'; break;
            case '%':
            case '_':
                append_byte('\\');
                ++bytes;
                break;
            }
        } else if (byte == quote) {
            if (++i == raw.size() || raw[i] != quote) return std::nullopt;
        }
        if (RequireAscii && static_cast<unsigned char>(byte) >= 0x80) return std::nullopt;
        append_byte(byte);
        ++bytes;
    }
    return bytes;
}

} // namespace detail

// Decode one complete quoted string token, including its delimiters, in UTF-8
// or a single-byte ASCII-compatible encoding. Pass the quoted slot span only:
// a charset introducer lives in the source outside that span. The result is
// the byte sequence after lexical unescaping, with no charset conversion.
inline std::optional<std::string> decode_mysql_string_literal(std::string_view token, MySQLLexicalMode mode) {
    if (token.size() < 2) return std::nullopt;
    const char quote = token.front();
    if ((quote != '\'' && (quote != '"' || mode.ansi_quotes)) || token.back() != quote) return std::nullopt;

    const auto raw = token.substr(1, token.size() - 2);
    std::string decoded;
    decoded.reserve(raw.size());
    if (!detail::decode_mysql_string_body<false>(raw, quote, mode.backslash_escapes,
                                                 [&](char byte) { decoded.push_back(byte); })) {
        return std::nullopt;
    }
    return decoded;
}

} // namespace sql_parser

#endif // SQL_PARSER_MYSQL_STRING_LITERAL_H
