#ifndef SQL_PARSER_MYSQL_VALUE_SYNTAX_H
#define SQL_PARSER_MYSQL_VALUE_SYNTAX_H

#include "sql_parser/ast.h"
#include "sql_parser/arena.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/mysql_identifier.h"
#include "sql_parser/mysql_charset.h"
#include <limits>

namespace sql_parser {

// DEFAULT is a complete row value, not an arbitrary expression operand.
// Qualified identifier components can themselves be reserved words.
inline bool mysql_value_expression(const AstNode* root, bool allow_default = false,
                                   bool allow_star = false) {
    return walk_subtree(root, [&](const AstNode* node, const AstNode* parent) {
        // DEFAULT only as the whole value; * only as the whole value or as
        // an argument of COUNT.
        if (node->type == NodeType::NODE_SUBQUERY)  // query parser validated it
            return node->first_child ? WalkStep::Over : WalkStep::Stop;
        if (node->type == NodeType::NODE_ASTERISK) {
            const bool star = node == root ? allow_star : parent->type == NodeType::NODE_FUNCTION_CALL &&
                parent->value().equals_ci("COUNT", 5);
            return star ? WalkStep::Over : WalkStep::Stop;
        }
        if (node->type == NodeType::NODE_IDENTIFIER && !(node->flags & FLAG_IDENT_DELIMITED) &&
            node->value().equals_ci("DEFAULT", 7))
            return node == root && allow_default ? WalkStep::Over : WalkStep::Stop;
        if (node->type == NodeType::NODE_QUALIFIED_NAME) {
            for (const auto* child = node->first_child; child; child = child->next_sibling)
                if (!(child->flags & FLAG_IDENT_DELIMITED) && child->value().equals_ci("*", 1)) return WalkStep::Stop;
            return WalkStep::Over;
        }
        return WalkStep::Into;
    });
}

// JSON search paths and default responses have a literal-only grammar.
inline bool mysql_json_literal_word(const Token& token, std::string_view word) {
    return token.source.ptr == token.text.ptr && token.text.equals_ci(word.data(), word.size());
}
inline bool mysql_json_base_literal(const Token& value) {
    if (value.type != TokenType::TK_HEX_LITERAL && value.type != TokenType::TK_BIT_LITERAL) return false;
    return !(value.source.len >= 2 && value.source.ptr[0] == '0' &&
             (value.source.ptr[1] == 'X' || value.source.ptr[1] == 'B'));
}

inline AstNode* mysql_json_literal(Tokenizer<Dialect::MySQL>& tok, Arena& arena, bool defaults) {
    const Token start = tok.peek();
    Token last = start;
    auto consume = [&]() { last = tok.next_token(); };
    bool text = false;
    if (start.type == TokenType::TK_STRING) { consume(); text = true; }
    else if (mysql_json_literal_word(start, "N")) {
        consume();
        const Token value = tok.peek();
        if (value.type != TokenType::TK_STRING || value.source.ptr[0] != '\'' ||
            start.source.ptr + start.source.len != value.source.ptr) return nullptr;
        consume(); text = true;
    } else if (mysql_charset_introducer(start)) {
        consume();
        const Token value = tok.peek();
        text = value.type == TokenType::TK_STRING;
        if (!text && (!defaults || !mysql_json_base_literal(value))) return nullptr;
        consume();
    } else if (defaults) {
        if (start.type == TokenType::TK_PLUS || start.type == TokenType::TK_MINUS) {
            consume();
            if (tok.peek().type != TokenType::TK_INTEGER && tok.peek().type != TokenType::TK_FLOAT)
                return nullptr;
            consume();
        } else if (start.type == TokenType::TK_INTEGER || start.type == TokenType::TK_FLOAT ||
                   mysql_json_literal_word(start, "TRUE") || mysql_json_literal_word(start, "FALSE") || mysql_json_base_literal(start)) {
            consume();
        } else if (mysql_json_literal_word(start, "DATE") || mysql_json_literal_word(start, "TIME") ||
                   mysql_json_literal_word(start, "TIMESTAMP")) {
            consume();
            if (tok.peek().type != TokenType::TK_STRING) return nullptr;
            consume();
        } else return nullptr;
    } else return nullptr;
    if (text) while (tok.peek().type == TokenType::TK_STRING) consume();
    if (tok.has_error()) return nullptr;
    StringRef source{start.source.ptr,
        static_cast<uint32_t>(last.source.ptr + last.source.len - start.source.ptr)};
    auto* node = make_node(arena, NodeType::NODE_MYSQL_JSON_TABLE_LITERAL, source);
    if (!node) return nullptr;
    node->set_source(source);
    return node;
}

inline AstNode* mysql_limit_value(Tokenizer<Dialect::MySQL>& tok, Arena& arena) {
    Token token = tok.next_token();
    NodeType kind;
    uint16_t flags = 0;
    if (token.type == TokenType::TK_INTEGER) {
        uint64_t value = 0;
        for (uint32_t i = 0; i < token.text.len; ++i) {
            unsigned digit = static_cast<unsigned char>(token.text.ptr[i]) - '0';
            if (digit > 9 || value > (std::numeric_limits<uint64_t>::max() - digit) / 10)
                return nullptr;
            value = value * 10 + digit;
        }
        kind = NodeType::NODE_LITERAL_INT;
    } else if (token.type == TokenType::TK_QUESTION) kind = NodeType::NODE_PLACEHOLDER;
    else if (mysql_identifier_token(token)) {
        kind = NodeType::NODE_COLUMN_REF;
        if (token.source.ptr != token.text.ptr) flags |= FLAG_IDENT_DELIMITED;
    } else return nullptr;
    auto* value = make_node_from_token(arena, kind, token, flags);
    return value;
}

} // namespace sql_parser

#endif // SQL_PARSER_MYSQL_VALUE_SYNTAX_H
