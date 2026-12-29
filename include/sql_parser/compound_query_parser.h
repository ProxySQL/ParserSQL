#ifndef SQL_PARSER_COMPOUND_QUERY_PARSER_H
#define SQL_PARSER_COMPOUND_QUERY_PARSER_H

#include "sql_parser/select_parser.h"
#include "sql_parser/mysql_value_syntax.h"
#include "sql_parser/pg_query_clauses.h"
#include <limits>

namespace sql_parser {

template <Dialect D>
class CompoundQueryParser {
public:
    CompoundQueryParser(Tokenizer<D>& tokenizer, Arena& arena,
                        bool require_complete_operands = false,
                        bool allow_mysql_count_distinct = false,
                        bool allow_mysql_expanded_distinct = false)
        : tok_(tokenizer), arena_(arena), expr_parser_(tokenizer, arena, require_complete_operands,
                                                     allow_mysql_count_distinct, allow_mysql_expanded_distinct),
          require_complete_operands_(D == Dialect::PostgreSQL || require_complete_operands),
          allow_mysql_count_distinct_(allow_mysql_count_distinct),
          allow_mysql_expanded_distinct_(allow_mysql_expanded_distinct) {}

    void set_subquery_callback(SubqueryParseCallback<D> cb) {
        subquery_cb_ = cb;
        expr_parser_.set_subquery_callback(cb);
    }

    // The classifier normally consumes SELECT. Pass the consumed keyword for
    // TABLE/VALUES/'(', or TK_EOF to start at an unconsumed query operand.
    AstNode* parse(TokenType first = TokenType::TK_SELECT) {
        ParseDepthGuard<D> depth(tok_);
        if (!depth) return nullptr;
        const bool require_operands = require_complete_operands_ ||
            first == TokenType::TK_VALUES || first == TokenType::TK_TABLE;
        AstNode* result = parse_compound_expr(0, first);
        if (!result) return nullptr;
        if (result->type == NodeType::NODE_SET_OPERATION ||
            result->type == NodeType::NODE_VALUES_CLAUSE ||
            (result->type == NodeType::NODE_COMPOUND_QUERY &&
             (result->flags & FLAG_QUERY_PARENTHESIZED))) {
            AstNode* wrapper = make_node(arena_, NodeType::NODE_COMPOUND_QUERY);
            if (!wrapper) return nullptr;
            wrapper->add_child(result);
            result = wrapper;
        }
        if (tok_.peek().type == TokenType::TK_ORDER) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_BY) return nullptr;
            tok_.skip();
            AstNode* order = parse_order_by(require_operands);
            if (!order || !order->first_child) return nullptr;
            result->add_child(order);
        }
        if constexpr (D == Dialect::PostgreSQL) {
            if (!PgQueryClauses<D>(tok_, arena_, expr_parser_).tail(result)) return nullptr;
        } else if (tok_.peek().type == TokenType::TK_LIMIT) {
            tok_.skip();
            AstNode* limit = parse_limit(require_operands);
            if (!limit || !limit->first_child) return nullptr;
            result->add_child(limit);
        }
        if constexpr (D == Dialect::MySQL) {
            ChildList result_children(result);
            while (tok_.peek().type == TokenType::TK_FOR || tok_.peek().type == TokenType::TK_LOCK) {
                SelectParser<D> select(tok_, arena_, false, require_operands, allow_mysql_count_distinct_, allow_mysql_expanded_distinct_);
                AstNode* lock = select.parse_locking();
                if (!lock) return nullptr;
                result_children.add(lock);
            }
        }
        return result;
    }

private:
    Tokenizer<D>& tok_;
    Arena& arena_;
    ExpressionParser<D> expr_parser_;
    SubqueryParseCallback<D> subquery_cb_ = nullptr;
    bool require_complete_operands_;
    bool allow_mysql_count_distinct_ = false;
    bool allow_mysql_expanded_distinct_ = false;

    static int get_set_op_precedence(TokenType type) {
        switch (type) {
            case TokenType::TK_UNION:
            case TokenType::TK_EXCEPT: return 1;
            case TokenType::TK_INTERSECT: return 2;
            default: return 0;
        }
    }

    AstNode* parse_compound_expr(int min_prec, TokenType first = TokenType::TK_EOF) {
        ParseDepthGuard<D> depth(tok_);
        if (!depth) return nullptr;
        AstNode* left = parse_operand(first);
        if (!left) return nullptr;
        ParseChainDepth<D> chain(tok_);
        size_t run = 0;  // links of the UNION or INTERSECT run topped by `left`
        while (true) {
            Token op = tok_.peek();
            int prec = get_set_op_precedence(op.type);
            if (prec <= min_prec) break;
            tok_.skip();
            uint16_t flags = 0;
            if (tok_.peek().type == TokenType::TK_ALL) {
                tok_.skip();
                flags = FLAG_SET_OP_ALL;
            } else if (tok_.peek().type == TokenType::TK_DISTINCT) {
                tok_.skip(); // DISTINCT is the default for set operations.
            }
            const StringRef name = ExpressionParser<D>::canonical_keyword(op);
            // A run of one operator counts at most kMaxLeftDeepRun links. When
            // a longer one ends, UNION and INTERSECT (each with or without
            // ALL), which associate, are balanced (balance_run); EXCEPT, which
            // does not, becomes one node over all its operands (flatten_run).
            const bool continues = run && left->flags == flags && left->value().equals_ci(name.ptr, name.len);
            if (!continues) left = end_run(left, run);
            if ((!continues || run < kMaxLeftDeepRun) && !chain.add()) return nullptr;
            AstNode* right = parse_compound_expr(prec);
            if (!right) return nullptr;
            AstNode* node = make_node(arena_, NodeType::NODE_SET_OPERATION, name, flags);
            if (!node) return nullptr;
            node->add_child(left);
            node->add_child(right);
            left = node;
            run = continues ? run + 1 : 1;
        }
        return end_run(left, run);
    }

    AstNode* end_run(AstNode* left, size_t& run) {
        if (run > kMaxLeftDeepRun)
            left = left->value().equals_ci("EXCEPT", 6) ? flatten_run(left, run) : balance_run(left, run, arena_);
        run = 0;
        return left;
    }

    AstNode* parse_operand(TokenType first) {
        if (first == TokenType::TK_EOF) first = tok_.next_token().type;
        if (first == TokenType::TK_LPAREN) {
            AstNode* inner = nullptr;
            if (tok_.peek().type == TokenType::TK_WITH && subquery_cb_)
                inner = subquery_cb_(tok_, arena_);
            else inner = parse(TokenType::TK_EOF);
            if (!inner || tok_.peek().type != TokenType::TK_RPAREN) return nullptr;
            tok_.skip();
            AstNode* group = make_node(arena_, NodeType::NODE_COMPOUND_QUERY,
                                       {}, FLAG_QUERY_PARENTHESIZED);
            if (!group) return nullptr;
            group->add_child(inner);
            return group;
        }
        if (first == TokenType::TK_SELECT) {
            SelectParser<D> select(tok_, arena_, true, require_complete_operands_, allow_mysql_count_distinct_, allow_mysql_expanded_distinct_);
            select.set_subquery_callback(subquery_cb_);
            return select.parse();
        }
        if (first == TokenType::TK_VALUES) return parse_values();
        if (first == TokenType::TK_TABLE) return parse_table();
        return nullptr;
    }

    AstNode* parse_values() {
        ExpressionParser<D> expressions(tok_, arena_, true, allow_mysql_count_distinct_, allow_mysql_expanded_distinct_);
        expressions.set_subquery_callback(subquery_cb_);
        AstNode* values = make_node(arena_, NodeType::NODE_VALUES_CLAUSE);
        if (!values) return nullptr;
        AstNode* last_row = nullptr;
        do {
            if constexpr (D == Dialect::MySQL) {
                if (tok_.next_token().type != TokenType::TK_ROW) return nullptr;
            }
            if (tok_.next_token().type != TokenType::TK_LPAREN) return nullptr;
            AstNode* row = make_node(arena_, NodeType::NODE_VALUES_ROW);
            if (!row) return nullptr;
            if constexpr (D == Dialect::MySQL) row->flags |= FLAG_VALUES_EXPLICIT_ROW;
            AstNode* last_value = nullptr;
            bool empty_row = D == Dialect::MySQL && tok_.peek().type == TokenType::TK_RPAREN;
            while (!empty_row) {
                TokenType next = tok_.peek().type;
                if (next == TokenType::TK_RPAREN || next == TokenType::TK_COMMA ||
                    next == TokenType::TK_EOF) return nullptr;
                AstNode* value = expressions.parse();
                if (!value) return nullptr;
                if (value->type == NodeType::NODE_ASTERISK) return expressions.syntax_error();
                if constexpr (D == Dialect::MySQL) {
                    if (!mysql_value_expression(value, true)) return expressions.syntax_error();
                }
                if (last_value) last_value->next_sibling = value;
                else row->first_child = value;
                last_value = value;
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
            if (tok_.next_token().type != TokenType::TK_RPAREN) return nullptr;
            if (last_row) last_row->next_sibling = row;
            else values->first_child = row;
            last_row = row;
            if (tok_.peek().type != TokenType::TK_COMMA) break;
            tok_.skip();
        } while (true);
        return values;
    }

    AstNode* parse_table() {
        AstNode* table = make_node(arena_, NodeType::NODE_TABLE_QUERY);
        if (!table) return nullptr;
        if constexpr (D == Dialect::PostgreSQL) {
            if (tok_.peek().type == TokenType::TK_ONLY) {
                tok_.skip(); table->flags |= FLAG_TABLE_ONLY;
            }
        }
        AstNode* name = make_node(arena_, NodeType::NODE_QUALIFIED_NAME);
        if (!name) return nullptr;
        unsigned parts = 0;
        ChildList name_children(name);
        do {
            Token part = tok_.next_token();
            ++parts;
            if constexpr (D == Dialect::MySQL) {
                if (parts > 2 || (parts == 1 ? !mysql_identifier_token(part) : !mysql_identifier_word(part)))
                    return nullptr;
            } else if (part.type != TokenType::TK_IDENTIFIER ||
                       (parts == 1 && !pg_column_name(part))) return nullptr;  // ColId first
            // Keep identifier values and original delimiters independently.
            AstNode* ident = nullptr;
            if constexpr (D == Dialect::MySQL) {
                ident = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, part,
                    part.source.ptr != part.text.ptr ? FLAG_IDENT_DELIMITED : 0);
            } else {
                ident = make_node(arena_, NodeType::NODE_IDENTIFIER,
                    part.source.empty() ? part.text : part.source);
            }
            if (!ident) return nullptr;
            name_children.add(ident);
            if (tok_.peek().type != TokenType::TK_DOT) break;
            tok_.skip();
        } while (true);
        table->add_child(name);
        if (D == Dialect::PostgreSQL && !(table->flags & FLAG_TABLE_ONLY) &&
            tok_.peek().type == TokenType::TK_ASTERISK) {
            tok_.skip();
            table->flags |= FLAG_TABLE_INHERIT;
        }
        return table;
    }

    // Parse trailing ORDER BY for compound result
    AstNode* parse_order_by(bool require_operands) {
        ExpressionParser<D> expressions(tok_, arena_, require_operands, allow_mysql_count_distinct_, allow_mysql_expanded_distinct_);
        expressions.set_subquery_callback(subquery_cb_);
        AstNode* order_by = make_node(arena_, NodeType::NODE_ORDER_BY_CLAUSE);
        if (!order_by) return nullptr;

        ChildList order_by_children(order_by);
        while (true) {
            AstNode* expr = expressions.parse();
            if (!expr) return nullptr;
            if constexpr (D == Dialect::MySQL) {
                if (!mysql_value_expression(expr)) return expressions.syntax_error();
            }

            AstNode* item = make_node(arena_, NodeType::NODE_ORDER_BY_ITEM);
            if (!item) return nullptr;
            item->add_child(expr);

            // Optional ASC/DESC
            Token dir = tok_.peek();
            if (dir.type == TokenType::TK_ASC || dir.type == TokenType::TK_DESC) {
                tok_.skip();
                item->add_child(make_node(arena_, NodeType::NODE_IDENTIFIER, ExpressionParser<D>::canonical_keyword(dir)));
            }

            if constexpr (D == Dialect::PostgreSQL) {
                if (dir.type == TokenType::TK_USING) {
                    auto* op = expressions.parse_sort_operator();
                    if (!op) return nullptr;
                    item->add_child(op);
                }
                if (ExpressionParser<D>::keyword(tok_.peek(), "NULLS")) {
                    tok_.skip();
                    Token placement = tok_.peek();
                    bool first = ExpressionParser<D>::keyword(placement, "FIRST");
                    if (!first && !ExpressionParser<D>::keyword(placement, "LAST")) return nullptr;
                    tok_.skip();
                    item->flags |= FLAG_ORDER_NULLS;
                    auto* nulls = make_node(arena_, NodeType::NODE_IDENTIFIER,
                        first ? StringRef{"NULLS FIRST", 11} : StringRef{"NULLS LAST", 10});
                    if (!nulls) return nullptr;
                    item->add_child(nulls);
                }
            }
            order_by_children.add(item);

            if (tok_.peek().type == TokenType::TK_COMMA) {
                tok_.skip();
            } else {
                break;
            }
        }
        return order_by;
    }

    // Parse trailing LIMIT for compound result
    AstNode* parse_limit(bool require_operands) {
        ExpressionParser<D> expressions(tok_, arena_, require_operands, allow_mysql_count_distinct_, allow_mysql_expanded_distinct_);
        expressions.set_subquery_callback(subquery_cb_);
        AstNode* limit = make_node(arena_, NodeType::NODE_LIMIT_CLAUSE);
        if (!limit) return nullptr;

        auto operand = [&]() -> AstNode* {
            if constexpr (D == Dialect::MySQL) {
                auto* value = mysql_limit_value(tok_, arena_);
                return value ? value : expr_parser_.syntax_error();
            }
            else return expressions.parse();
        };
        AstNode* first = operand();
        if (!first) return nullptr;
        limit->add_child(first);

        if (tok_.peek().type == TokenType::TK_OFFSET) {
            tok_.skip();
            AstNode* offset = operand();
            if (!offset) return nullptr;
            limit->add_child(offset);
        } else if (tok_.peek().type == TokenType::TK_COMMA) {
            if constexpr (D == Dialect::PostgreSQL) return nullptr;
            // MySQL: LIMIT offset, count
            tok_.skip();
            AstNode* count = operand();
            if (!count) return nullptr;
            limit->flags |= FLAG_LIMIT_COMMA;
            limit->first_child = count;
            count->next_sibling = first;
        }

        return limit;
    }
};

} // namespace sql_parser

#endif // SQL_PARSER_COMPOUND_QUERY_PARSER_H
