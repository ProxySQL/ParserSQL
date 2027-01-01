# SQL source tooling

`sql_parser/sql_tools.h` exposes tokenization, statement splitting and formatting for applications that work with SQL text, including editors and language bindings. These APIs share ParserSQL's lexer. They do not require a valid AST, so unsupported statements and incomplete input can be inspected too.

```cpp
#include "sql_parser/sql_tools.h"

using namespace sql_parser;
std::string sql = "select a, b from t; select 'a;b'";
SqlLexOptions lexer{SqlDialect::MySQL};

// Token types, original source, token text and byte offsets.
for (const Token& token : tokenize_sql(sql, lexer)) {
    // token.source is a view into sql, including quotes and escapes.
}

SqlSplitOptions split;
split.lexer = lexer;
for (const StatementSpan& statement : split_sql(sql, split)) {
    // statement.source is a view into sql, including the terminating semicolon.
}

SqlFormatOptions format;
format.lexer = lexer;
format.keyword_case = SqlCase::Upper;
format.reindent = true;
std::string formatted = format_sql(sql, format);
```

## Tokenization

The returned token spans are contiguous and cover the entire input, including whitespace, comments, hints, invalid bytes and unterminated quoted tokens. `Token::source` preserves the original spelling, while `Token::text` follows the normal lexer convention. Native compound tokens, such as a PostgreSQL Unicode literal and its `UESCAPE` clause, retain the combined lexical span. Offsets and lengths are byte counts. Keep the input buffer alive while using the tokens or statement spans. Inputs above the 32-bit span limit throw `std::length_error`.

Select `MySQL` or `PostgreSQL` for the corresponding lexical rules. MySQL quote and backslash behavior and PostgreSQL `standard_conforming_strings` are configurable. `Generic` is a best-effort lexical mode based on PostgreSQL, with both keyword tables and additional backtick, bracket, Oracle `q'...'` and template quoting. Unknown characters are returned as error tokens and scanning continues. Generic mode has no semantic grammar or guarantee of compatibility with specific third-party dialects.

## Statement splitting

`split_sql` finds semicolons outside quoted tokens, comments and parentheses. Supported MySQL procedure bodies are framed with the existing routine grammar. A lexical fallback recognizes common compound routine and generic BEGIN/END blocks, including CASE expressions and END IF/LOOP/CASE clauses. PostgreSQL SQL-language routine bodies using BEGIN ATOMIC are also framed together. The API also returns standalone comments by default, trims outer whitespace, and can omit the final semicolon. `terminated` reports an explicit delimiter, and `lexical_error` reports an invalid lexical token or unfinished nesting. An unterminated final statement is returned for inspection. Generic mode returns line-start SQL Server `GO` directives (including repeat counts) as separate spans marked `client_command`. MySQL `DELIMITER` directives and PostgreSQL COPY data are outside this initial SQL splitter API.

For full ASTs of multiple native-dialect statements, use `Parser<D>::parse_all()`. Its arena and source spans have the normal ParserSQL lifetime requirements.

## Formatting

Default options preserve the input exactly. Optional keyword and unquoted identifier case conversion, clause breaks, comma-list indentation, whitespace collapsing, and ordinary comment removal operate on the original token stream. In MySQL and generic modes, words that can be either nonreserved keywords or case-sensitive identifiers retain their spelling when the lexical context is ambiguous. The formatter retains literals, quoted identifiers, executable comments, optimizer hints and opaque template fragments. Indentation width and tabs are configurable. This is a conservative lexical formatter, with initial layout rules for common SQL clauses. It is not a complete dialect-specific pretty-printer. For canonical AST emission, continue to use `Emitter<D>`.

The existing parser and digest APIs keep their default token stream and behavior. Trivia-preserving scanning is selected at compile time in the tooling lexer.
