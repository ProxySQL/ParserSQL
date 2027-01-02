#ifndef SQL_PARSER_SQL_TOOLS_H
#define SQL_PARSER_SQL_TOOLS_H

#include "sql_parser/token.h"
#include <string>
#include <string_view>
#include <vector>

namespace sql_parser {

// Generic is a permissive lexical mode for source tools. It has no AST grammar.
enum class SqlDialect { MySQL, PostgreSQL, Generic };

struct SqlLexOptions {
    SqlDialect dialect = SqlDialect::Generic;
    bool mysql_backslash_escapes = true;
    bool mysql_ansi_quotes = false;
    bool pg_standard_conforming_strings = true;
};

// Non-owning token views. Every byte appears in exactly one source span;
// whitespace, comments and unrecognized bytes are included, even on errors.
// A native compound lexical token (e.g. U&... UESCAPE) retains its full span.
// Keep the input alive while accessing the result. Throws std::length_error
// for inputs exceeding the 32-bit source span limit.
std::vector<Token> tokenize_sql(std::string_view sql, const SqlLexOptions& options = {});

struct StatementSpan {
    StringRef source;
    uint32_t offset = 0;
    bool terminated = false;  // ends at an explicit statement delimiter
    bool lexical_error = false;
    bool client_command = false; // a standalone script directive, such as GO
};

struct SqlSplitOptions {
    SqlLexOptions lexer;
    bool keep_semicolon = true;
    bool keep_comments = true; // return standalone comment fragments as well
};

// Split by lexical statement boundaries without requiring a valid AST. Source
// spans are trimmed of outer whitespace and refer to the caller's input.
// Native MySQL compound procedures supported by the grammar remain together.
std::vector<StatementSpan> split_sql(std::string_view sql, const SqlSplitOptions& options = {});

enum class SqlCase { Preserve, Upper, Lower };

struct SqlFormatOptions {
    SqlLexOptions lexer;
    SqlCase keyword_case = SqlCase::Preserve;
    SqlCase identifier_case = SqlCase::Preserve; // unquoted identifiers only
    bool reindent = false;
    bool strip_whitespace = false; // collapse runs outside literals and comments
    bool strip_comments = false; // preserves executable comments and hints
    unsigned indent_width = 4;
    bool indent_tabs = false;
};

// Format lexical tokens, including statements with unsupported grammar. Default
// options preserve input exactly. String values and quoted names remain intact.
std::string format_sql(std::string_view sql, const SqlFormatOptions& options = {});

} // namespace sql_parser
#endif // SQL_PARSER_SQL_TOOLS_H
