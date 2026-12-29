#ifndef SQL_PARSER_MYSQL_STATEMENT_SHAPE_H
#define SQL_PARSER_MYSQL_STATEMENT_SHAPE_H

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace sql_parser {

struct MySQLLexicalMode {
    bool backslash_escapes = true;
    bool ansi_quotes = false;
};

enum class MySQLSlotClass : uint8_t { integer, decimal, floating, string, hex, bit, parameter };

struct MySQLLiteralSlot {
    uint32_t offset;
    uint32_t length;
    MySQLSlotClass value_class;
    uint32_t parameter = 0; // 1-based native ordinal, zero for literals.
};

enum class MySQLShapeStatus : uint8_t {
    ok, lexical_error, executable_comment, multiple_statements, slot_limit, token_limit, parameter_limit
};

struct MySQLShapeOptions {
    std::size_t max_slots;
    std::size_t max_tokens = std::numeric_limits<std::size_t>::max();
    bool build_identity = true;
    std::size_t max_parameters = std::numeric_limits<uint32_t>::max();
};

struct MySQLStatementShape {
    MySQLShapeStatus status;
    // The first byte encodes the lexical mode. The remaining bytes preserve SQL
    // verbatim with each slot replaced by one NUL. Slot classes are separate so a
    // literal and a parameter can have the same identity. Reuse additionally
    // requires the caller's class, pinned-value and context checks.
    std::string identity;
    std::vector<MySQLLiteralSlot> slots;
    bool comments = false;
    bool user_variables = false;
    uint32_t parameter_count = 0;
};

// Lex one statement in UTF-8 or a single-byte ASCII-compatible encoding,
// keeping every value in source order. The scan does not validate SQL grammar.
// On failure it returns no identity or slots.
//
// A unary minus written directly before an integer, decimal or floating-point
// literal is part of that literal's slot: `id=-5` has the identity of `id=5`
// and the slot text `-5`. The minus is unary at the start of the statement and
// after `(`, `,`, a comparison, assignment, arithmetic, bit or logical operator,
// or an unqualified, unquoted reserved word that introduces an expression
// (SELECT, WHERE, HAVING, ON, BY, DISTINCT, ALL, AND, OR, XOR, NOT, BETWEEN,
// LIKE, REGEXP, IN, DIV, MOD, INTERVAL, CASE, WHEN, THEN, ELSE). Everywhere
// else the minus stays in the identity: after a value, an identifier, a
// parameter or `)` it is binary (`10-1`, `a-1`, `)-1`), and it is never folded
// when separated from the digits (`- 5`), applied to a parameter (`-?`) or to a
// parenthesized expression (`-(5)`), applied to a hex, bit or string literal,
// or when it follows another minus (`- -5`, and `--5`, which MySQL reads as
// two minus signs unless whitespace or a control byte follows the dashes).
MySQLStatementShape scan_mysql_statement_shape(std::string_view sql, MySQLLexicalMode mode, size_t max_slots);
MySQLStatementShape scan_mysql_statement_shape(std::string_view sql, MySQLLexicalMode mode, MySQLShapeOptions options);

} // namespace sql_parser

#endif // SQL_PARSER_MYSQL_STATEMENT_SHAPE_H
