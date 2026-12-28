#include "sql_parser/mysql_statement_shape.h"
#include "sql_parser/mysql_identifier.h"
#include "sql_parser/tokenizer.h"

#include <limits>
#include <optional>

namespace sql_parser {
namespace {

std::optional<MySQLSlotClass> slot_class(const Token& token) {
    switch (token.type) {
    case TokenType::TK_INTEGER: return MySQLSlotClass::integer;
    case TokenType::TK_FLOAT:
        return std::string_view(token.source.ptr, token.source.len).find_first_of("eE") != std::string_view::npos
            ? MySQLSlotClass::floating : MySQLSlotClass::decimal;
    case TokenType::TK_STRING: return MySQLSlotClass::string;
    case TokenType::TK_HEX_LITERAL: return MySQLSlotClass::hex;
    case TokenType::TK_BIT_LITERAL: return MySQLSlotClass::bit;
    case TokenType::TK_QUESTION: return MySQLSlotClass::parameter;
    default: return std::nullopt;
    }
}

bool identifier_byte(unsigned char byte) {
    return byte >= 0x80 || byte == '_' || byte == '$' || (byte >= '0' && byte <= '9') ||
        (byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z');
}

bool ambiguous_numeric(const Token& token, std::string_view sql, const Token& previous, bool qualified) {
    const unsigned char first = token.source.ptr[0];
    if ((first < '0' || first > '9') && first != '.') return false;
    if ((token.type == TokenType::TK_HEX_LITERAL || token.type == TokenType::TK_BIT_LITERAL) &&
        first == '0' && (token.source.ptr[1] == 'X' || token.source.ptr[1] == 'B')) return true;
    const size_t end = static_cast<size_t>(token.offset) + token.source.len;
    // MySQL can treat a digit-led word or the component following a dot as
    // an identifier. A partial numeric token must never become a value slot.
    return previous.type == TokenType::TK_DOT ||
        (first == '.' && (mysql_identifier_token(previous) ||
                          (mysql_identifier_word(previous) && (qualified ||
                              token.offset == previous.offset + previous.source.len)))) ||
        (end < sql.size() && identifier_byte(sql[end]));
}

bool signed_numeric(MySQLSlotClass value_class) {
    return value_class == MySQLSlotClass::integer || value_class == MySQLSlotClass::decimal ||
        value_class == MySQLSlotClass::floating;
}

// Whether a minus after `previous` is a unary minus. It is when `previous`
// cannot end an operand: the start of the statement, an opening parenthesis,
// a comma, a comparison, assignment, arithmetic, bit or logical operator, or a
// reserved word that introduces an expression. After a value, an identifier,
// a parameter, a closing parenthesis or any other word the minus is binary or
// unknown, and the scan keeps it outside the slot.
//
// A minus that follows another minus is never folded. Two adjacent dashes
// followed by whitespace or a control byte start a comment, so an identity
// ending in a minus must not be completed by a slot that starts with one; and
// `- -5` or `--5` negate an expression, not a literal.
bool unary_minus_after(const Token& previous, bool qualified) {
    switch (previous.type) {
    case TokenType::TK_EOF:
    case TokenType::TK_LPAREN: case TokenType::TK_COMMA:
    case TokenType::TK_EQUAL: case TokenType::TK_NOT_EQUAL: case TokenType::TK_MYSQL_NULL_SAFE_EQUAL:
    case TokenType::TK_LESS: case TokenType::TK_GREATER:
    case TokenType::TK_LESS_EQUAL: case TokenType::TK_GREATER_EQUAL: case TokenType::TK_COLON_EQUAL:
    case TokenType::TK_PLUS: case TokenType::TK_ASTERISK: case TokenType::TK_SLASH: case TokenType::TK_PERCENT:
    case TokenType::TK_AMPERSAND: case TokenType::TK_PIPE: case TokenType::TK_CARET:
    case TokenType::TK_SHIFT_LEFT: case TokenType::TK_SHIFT_RIGHT:
    case TokenType::TK_TILDE: case TokenType::TK_EXCLAIM:
    case TokenType::TK_DOUBLE_PIPE: case TokenType::TK_MYSQL_LOGICAL_AND:
        return true;
    // Reserved words, so never a bare identifier, unless they follow a dot
    // or are quoted.
    case TokenType::TK_SELECT: case TokenType::TK_WHERE: case TokenType::TK_HAVING: case TokenType::TK_ON:
    case TokenType::TK_BY: case TokenType::TK_DISTINCT: case TokenType::TK_ALL:
    case TokenType::TK_AND: case TokenType::TK_OR: case TokenType::TK_XOR: case TokenType::TK_NOT:
    case TokenType::TK_BETWEEN: case TokenType::TK_LIKE: case TokenType::TK_REGEXP: case TokenType::TK_IN:
    case TokenType::TK_DIV: case TokenType::TK_MOD: case TokenType::TK_INTERVAL:
    case TokenType::TK_CASE: case TokenType::TK_WHEN: case TokenType::TK_THEN: case TokenType::TK_ELSE:
        return !qualified && previous.source.ptr == previous.text.ptr;
    default:
        return false;
    }
}

MySQLStatementShape rejected(MySQLShapeStatus status) {
    return {status, {}, {}};
}

} // namespace

MySQLStatementShape scan_mysql_statement_shape(std::string_view sql, MySQLLexicalMode mode, size_t max_slots) {
    return scan_mysql_statement_shape(sql, mode, MySQLShapeOptions{max_slots});
}

MySQLStatementShape scan_mysql_statement_shape(std::string_view sql, MySQLLexicalMode mode, MySQLShapeOptions options) {
    if (sql.empty() || sql.size() > std::numeric_limits<uint32_t>::max() ||
        sql.find('\0') != std::string_view::npos)
        return rejected(MySQLShapeStatus::lexical_error);

    Tokenizer<Dialect::MySQL> tokenizer;
    tokenizer.set_mysql_backslash_escapes(mode.backslash_escapes);
    tokenizer.set_mysql_ansi_quotes(mode.ansi_quotes);
    tokenizer.reset(sql.data(), sql.size());

    MySQLStatementShape shape{MySQLShapeStatus::ok, {}, {}};
    if (options.build_identity)
        shape.identity.push_back(static_cast<char>((mode.backslash_escapes ? 1 : 0) | (mode.ansi_quotes ? 2 : 0)));
    size_t copied = 0;
    size_t tokens = 0;
    size_t previous_end = 0;
    Token previous;
    bool qualified = false;
    // `previous` is a unary minus that a numeric literal right after it folds into.
    bool unary_minus = false;
    for (Token token = tokenizer.next_token();; token = tokenizer.next_token()) {
        if (tokenizer.has_executable_comments()) return rejected(MySQLShapeStatus::executable_comment);
        if (tokenizer.has_error()) return rejected(MySQLShapeStatus::lexical_error);
        if (tokenizer.has_comments() && token.offset > previous_end) {
            // An executable marker inside skipped trivia never participates
            // in a reusable shape, even when the outer comment is ordinary.
            const auto gap = sql.substr(previous_end, token.offset - previous_end);
            if (gap.find("/*!") != gap.npos || gap.find("/*M!") != gap.npos)
                return rejected(MySQLShapeStatus::executable_comment);
        }
        if (token.type == TokenType::TK_EOF) break;
        if (previous.type == TokenType::TK_SEMICOLON) return rejected(MySQLShapeStatus::multiple_statements);
        if (previous.type == TokenType::TK_EOF && token.type == TokenType::TK_SEMICOLON)
            return rejected(MySQLShapeStatus::lexical_error);
        if (++tokens > options.max_tokens) return rejected(MySQLShapeStatus::token_limit);
        if (const auto value_class = slot_class(token)) {
            if (ambiguous_numeric(token, sql, previous, qualified)) return rejected(MySQLShapeStatus::lexical_error);
            if (shape.slots.size() == options.max_slots) return rejected(MySQLShapeStatus::slot_limit);
            uint32_t parameter = 0;
            if (*value_class == MySQLSlotClass::parameter) {
                if (shape.parameter_count == options.max_parameters) return rejected(MySQLShapeStatus::parameter_limit);
                parameter = ++shape.parameter_count;
            }
            // The sign of a negative literal belongs to its value: `id=-5`
            // has the identity of `id=5`, and the slot text is `-5`.
            const bool folded = unary_minus && signed_numeric(*value_class) &&
                token.offset == previous.offset + 1;
            const uint32_t offset = folded ? previous.offset : token.offset;
            if (options.build_identity) {
                shape.identity.append(sql.substr(copied, offset - copied));
                shape.identity.push_back('\0');
                copied = static_cast<size_t>(token.offset) + token.source.len;
            }
            shape.slots.push_back({offset, token.source.len + (folded ? 1u : 0u), *value_class, parameter});
        }
        unary_minus = token.type == TokenType::TK_MINUS && unary_minus_after(previous, qualified);
        qualified = previous.type == TokenType::TK_DOT;
        previous = token;
        previous_end = static_cast<size_t>(token.offset) + token.source.len;
    }
    if (previous.type == TokenType::TK_EOF) return rejected(MySQLShapeStatus::lexical_error);
    if (options.build_identity) shape.identity.append(sql.substr(copied));
    shape.comments = tokenizer.has_comments();
    shape.user_variables = tokenizer.has_user_variables();
    return shape;
}

} // namespace sql_parser
