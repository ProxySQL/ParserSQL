#ifndef SQL_PARSER_PARSER_H
#define SQL_PARSER_PARSER_H

#include "sql_parser/common.h"
#include "sql_parser/arena.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/ast.h"
#include "sql_parser/parse_result.h"
#include "sql_parser/mysql_statement_shape.h"
#include "sql_parser/stmt_cache.h"
#include "sql_parser/user_variable.h"

namespace sql_parser {

struct ParserConfig {
    size_t arena_block_size = 65536;    // 64KB
    // 4 MiB: about 20,000 nodes
    // per MiB, enough for an ORM's 10,000-term OR. Blocks are taken as needed.
    size_t arena_max_size = 4 * 1024 * 1024;
    size_t stmt_cache_capacity = 128;
    bool allow_mysql_count_distinct = false;
    bool allow_mysql_expanded_distinct = false;
    size_t max_parse_depth = 128; // Capped at 128 to bound recursive parser stack use.
    // Identify references in SQL with unresolved client-side bind markers.
    bool allow_mysql_named_placeholders = false;
    bool mysql_backslash_escapes = true; // Set false for NO_BACKSLASH_ESCAPES.
    // PostgreSQL standard_conforming_strings: false makes a backslash escape
    // the next character in '...' strings and rejects U&'...' strings.
    bool pg_standard_conforming_strings = true;
    bool mysql_ansi_quotes = false;
};

struct MySQLParsedStatement {
    ParseResult parsed;
    MySQLStatementShape shape;
};

template <Dialect D> class Parser;

// Inspect source slots and parse a single statement using the parser's lexical
// mode. Like parse(), the SQL and parser arena must outlive the returned AST.
// Lexical failure leaves the AST empty, including when a budget is exhausted.
// Slot ordinals are defined for native '?' markers only: a parser configured
// with allow_mysql_named_placeholders gets MySQLShapeStatus::lexical_error.
MySQLParsedStatement parse_mysql_statement(Parser<Dialect::MySQL>& parser, std::string_view sql,
                                           MySQLShapeOptions options);

template <Dialect D>
class Parser {
public:
    explicit Parser(const ParserConfig& config = {});
    ~Parser() = default;

    // Non-copyable, non-movable
    Parser(const Parser&) = delete;
    Parser& operator=(const Parser&) = delete;

    // Parse a SQL string. Returns ParseResult with classification, AST, and
    // statement metadata when parsing succeeds. Inputs longer than UINT32_MAX
    // bytes are rejected before reading the buffer because source spans are 32-bit.
    ParseResult parse(const char* sql, size_t len);

    // Parse every nonempty statement, preserving each result and source span.
    // No arena reset between statements; all returned ASTs remain valid until
    // the next parse/parse_all/reset call. This is SQL framing, not COPY data
    // payload or procedural-body parsing. An empty batch is successful. Oversized
    // input returns one ERROR record with an empty span, without scanning input.
    BatchParseResult parse_all(const char* sql, size_t len);

    // Reset the arena. Call after each query is fully processed.
    void reset();

    // MySQL string escape mode for the following parse(), parse_all() and
    // parse_and_cache() calls: true (the default, and ParserConfig's
    // mysql_backslash_escapes) makes a backslash escape the next character in
    // '...' and "..." strings and quoted user-variable names; false matches the
    // server's NO_BACKSLASH_ESCAPES SQL mode. A caller that serves sessions with
    // different SQL modes sets it before each call. No effect for PostgreSQL.
    void set_mysql_backslash_escapes(bool enabled) { tokenizer_.set_mysql_backslash_escapes(enabled); }
    bool mysql_backslash_escapes() const { return tokenizer_.mysql_backslash_escapes(); }
    // ANSI_QUOTES treats double quotes as identifier delimiters.
    void set_mysql_ansi_quotes(bool enabled) { tokenizer_.set_mysql_ansi_quotes(enabled); }

    // PostgreSQL standard_conforming_strings for the following parse(),
    // parse_all() and parse_and_cache() calls: true (the default, and
    // ParserConfig's pg_standard_conforming_strings) reads '...' strings
    // without backslash escapes; false reads them like E'...' strings and
    // rejects U&'...' strings, as the server does. No effect for MySQL.
    void set_pg_standard_conforming_strings(bool enabled) { tokenizer_.set_pg_standard_conforming_strings(enabled); }
    bool pg_standard_conforming_strings() const { return tokenizer_.pg_standard_conforming_strings(); }

    // Access the arena (for emitter use)
    Arena& arena() { return arena_; }
    const Arena& arena() const { return arena_; }

    // Prepared statement support
    ParseResult parse_and_cache(const char* sql, size_t len, uint32_t stmt_id);
    ParseResult execute(uint32_t stmt_id, const ParamBindings& params);
    void prepare_cache_evict(uint32_t stmt_id);

private:
    friend MySQLParsedStatement parse_mysql_statement(Parser<Dialect::MySQL>&, std::string_view,
                                                      MySQLShapeOptions);
    ParseResult parse_after_inspection(const char* sql, size_t len, bool has_user_variables,
                                       bool has_executable_comments, bool has_comments);
    Arena arena_;
    Tokenizer<D> tokenizer_;
    ParseBudget budget_;
    StmtCache stmt_cache_;
    bool allow_mysql_count_distinct_ = false;
    bool allow_mysql_expanded_distinct_ = false;

    // Classifier: dispatches to the right extractor/parser
    ParseResult classify_and_dispatch();

    // Tier 1 parsers
    ParseResult parse_select();
    ParseResult parse_query_expression(TokenType first);
    ParseResult parse_with();
    ParseResult parse_set();
    ParseResult parse_insert(bool is_replace = false);
    ParseResult parse_update();
    ParseResult parse_delete();
    ParseResult parse_merge();
    ParseResult parse_explain(bool is_describe = false);
    ParseResult parse_call();
    ParseResult parse_do();
    ParseResult parse_load_data();
    ParseResult parse_transaction(const Token& first);

    // Tier 2 extractors
    ParseResult extract_insert(const Token& first);
    ParseResult extract_update(const Token& first);
    ParseResult extract_delete(const Token& first);
    ParseResult extract_replace(const Token& first);
    ParseResult extract_transaction(const Token& first);
    ParseResult extract_use(const Token& first);
    ParseResult extract_show(const Token& first);
    ParseResult extract_prepare(const Token& first);
    ParseResult extract_execute(const Token& first);
    ParseResult extract_deallocate(const Token& first);
    ParseResult extract_ddl(const Token& first);
    ParseResult extract_acl(const Token& first);
    ParseResult extract_lock(const Token& first);
    // extract_load removed -- replaced by parse_load_data()
    ParseResult extract_reset(const Token& first);
    ParseResult extract_unknown(const Token& first);

    // Helpers
    // Read optional schema.table or just table. Returns table token.
    // If qualified (schema.table), sets schema_out.
    Token read_table_name(StringRef& schema_out);

    // Scan forward to semicolon or EOF, set result.remaining
    void scan_to_end(ParseResult& result);

    // Decodes the U&"..." names the tokenizer left undecoded; false when the
    // arena cannot hold them.
    bool decode_unicode_names(ParseResult& result, const char* sql, size_t len);

    // Refuses a result past the arena, the token budget or kMaxAstDepth.
    void refuse_past_limits(ParseResult& result);
};

} // namespace sql_parser

#endif // SQL_PARSER_PARSER_H
