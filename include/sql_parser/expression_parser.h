#ifndef SQL_PARSER_EXPRESSION_PARSER_H
#define SQL_PARSER_EXPRESSION_PARSER_H

#include "sql_parser/common.h"
#include "sql_parser/token.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/ast.h"
#include "sql_parser/arena.h"
#include "sql_parser/user_variable.h"
#include "sql_parser/pg_type_parser.h"
#include "sql_parser/pg_identifier.h"
#include "sql_parser/pg_sql_json_parser.h"
#include "sql_parser/mysql_value_syntax.h"
#include "sql_parser/mysql_charset.h"
#include "sql_parser/mysql_cast_type_parser.h"

namespace sql_parser {

// Operator precedence levels for Pratt parsing
enum class Precedence : uint8_t {
    NONE = 0,
    OR,            // OR
    XOR,           // XOR
    AND,           // AND
    NOT,           // NOT (prefix)
    PG_IS,
    PG_COMPARISON,
    PG_PREDICATE,
    PG_ESCAPE,
    COMPARISON,    // =, <, >, <=, >=, !=, <>, IS, LIKE, IN, BETWEEN
    PG_OPERATOR,
    BIT_OR,        // |
    BIT_XOR,       // ^
    BIT_AND,       // &
    SHIFT,         // <<, >>
    ADDITION,      // +, -
    MULTIPLICATION,// *, /, %
    EXPONENT,
    TIME_ZONE,
    COLLATION,
    UNARY,         // - (prefix), NOT
    POSTFIX,       // IS NULL, IS NOT NULL
    CALL,          // function()
    PRIMARY,       // literals, identifiers
};

// Callback type for parsing subqueries inside expressions.
// When set, called instead of skip_to_matching_paren for a recognized query.
// The tokenizer is positioned ON the query's leading keyword (not yet consumed).
// The callback consumes the complete query and returns its AST.
// The closing ')' should NOT be consumed by the callback.
template <Dialect D>
using SubqueryParseCallback = AstNode*(*)(Tokenizer<D>&, Arena&);

template <Dialect D>
class ExpressionParser {
public:
    // Only use for grammar keywords, never for identifier spellings.
    static StringRef canonical_keyword(const Token& token) {
        switch (token.type) {
            case TokenType::TK_AND: return StringRef{"AND", 3};
            case TokenType::TK_OR: return StringRef{"OR", 2};
            case TokenType::TK_XOR: return StringRef{"XOR", 3};
            case TokenType::TK_NOT: return StringRef{"NOT", 3};
            case TokenType::TK_IS: return StringRef{"IS", 2};
            case TokenType::TK_IN: return StringRef{"IN", 2};
            case TokenType::TK_LIKE: return StringRef{"LIKE", 4};
            case TokenType::TK_REGEXP: return StringRef{"REGEXP", 6};
            case TokenType::TK_DIV: return StringRef{"DIV", 3};
            case TokenType::TK_MOD: return StringRef{"MOD", 3};
            case TokenType::TK_BETWEEN: return StringRef{"BETWEEN", 7};
            case TokenType::TK_UNION: return StringRef{"UNION", 5};
            case TokenType::TK_INTERSECT: return StringRef{"INTERSECT", 9};
            case TokenType::TK_EXCEPT: return StringRef{"EXCEPT", 6};
            case TokenType::TK_ASC: return StringRef{"ASC", 3};
            case TokenType::TK_DESC: return StringRef{"DESC", 4};
            case TokenType::TK_DISTINCT: return StringRef{"DISTINCT", 8};
            case TokenType::TK_ALL: return StringRef{"ALL", 3};
            case TokenType::TK_SQL_CALC_FOUND_ROWS: return StringRef{"SQL_CALC_FOUND_ROWS", 19};
            case TokenType::TK_UPDATE: return StringRef{"UPDATE", 6};
            case TokenType::TK_SHARE: return StringRef{"SHARE", 5};
            case TokenType::TK_NATURAL: return StringRef{"NATURAL", 7};
            case TokenType::TK_LEFT: return StringRef{"LEFT", 4};
            case TokenType::TK_RIGHT: return StringRef{"RIGHT", 5};
            case TokenType::TK_FULL: return StringRef{"FULL", 4};
            case TokenType::TK_INNER: return StringRef{"INNER", 5};
            case TokenType::TK_OUTER: return StringRef{"OUTER", 5};
            case TokenType::TK_CROSS: return StringRef{"CROSS", 5};
            case TokenType::TK_JOIN: return StringRef{"JOIN", 4};
            default: return token.text;
        }
    }

    ExpressionParser(Tokenizer<D>& tokenizer, Arena& arena,
                     bool require_complete_operands = false,
                     bool allow_mysql_count_distinct = false,
                     bool allow_mysql_expanded_distinct = false)
        : tok_(tokenizer), arena_(arena),
          require_complete_operands_(D == Dialect::PostgreSQL || require_complete_operands),
          allow_mysql_count_distinct_(allow_mysql_count_distinct),
          allow_mysql_expanded_distinct_(allow_mysql_expanded_distinct) {}

    // Set a callback for parsing subqueries. When set and SELECT is encountered
    // inside parens, calls it instead of skipping.
    void set_subquery_callback(SubqueryParseCallback<D> cb) { subquery_cb_ = cb; }

    static bool starts_query(TokenType type) {
        return type == TokenType::TK_SELECT || type == TokenType::TK_WITH ||
            type == TokenType::TK_VALUES || type == TokenType::TK_TABLE;
    }

    static bool starts_query(Tokenizer<D>& tokens) {
        if constexpr (D == Dialect::MySQL) {
            if (tokens.peek().type == TokenType::TK_LPAREN) {
                // Inside a run of '(' already found to start no query, as at
                // each level of ((((1)))): the same answer, without a rescan.
                ParseBudget* budget = tokens.budget();
                const char* at = tokens.peek().source.ptr;
                if (budget && budget->no_query_run_end && at >= budget->no_query_run_begin &&
                    at < budget->no_query_run_end) return false;
                auto look = tokens;
                unsigned leading_groups = 0;
                // Deeper than any tree the parser returns: refused either way,
                // and counting further would rescan the run at every level.
                do {
                    look.skip();
                    if (++leading_groups > kMaxAstDepth) {
                        if (budget) {
                            budget->no_query_run_begin = at;
                            budget->no_query_run_end = look.peek().source.ptr;
                        }
                        return false;
                    }
                } while (look.peek().type == TokenType::TK_LPAREN);
                if (!starts_query(look)) {
                    if (budget) {
                        budget->no_query_run_begin = at;
                        budget->no_query_run_end = look.peek().source.ptr;
                    }
                    return false;
                }
                // Check each leading group's boundary in one linear scan.
                // ((SELECT 1) + 2) contains a scalar subquery, not a query body.
                look = tokens;
                unsigned depth = 0;
                do {
                    Token token = look.next_token();
                    if (token.type == TokenType::TK_EOF) return false;
                    if (token.type == TokenType::TK_LPAREN) ++depth;
                    else if (token.type == TokenType::TK_RPAREN) {
                        --depth;
                        if (depth + 1 == leading_groups) {
                            --leading_groups;
                            switch (look.peek().type) {
                                case TokenType::TK_RPAREN: case TokenType::TK_EOF:
                                case TokenType::TK_UNION: case TokenType::TK_EXCEPT:
                                case TokenType::TK_INTERSECT: case TokenType::TK_ORDER:
                                case TokenType::TK_LIMIT: case TokenType::TK_FOR:
                                case TokenType::TK_LOCK: break;
                                default: return false;
                            }
                        }
                    }
                } while (depth);
                return true;
            }
            if (tokens.peek().type == TokenType::TK_VALUES) {
                auto look = tokens; look.skip();
                // VALUES(col) is also a MySQL function in INSERT updates.
                return look.peek().type == TokenType::TK_ROW;
            }
        }
        return starts_query(tokens.peek().type);
    }

    static bool keyword(const Token& token, std::string_view word) {
        return token.source.ptr == token.text.ptr &&
               token.text.equals_ci(word.data(), static_cast<uint32_t>(word.size()));
    }

    // Window names are identifiers, including nonreserved MySQL keyword tokens.
    // Token classification checked against MySQL 8.4.8 and 9.7.2 KEYWORDS.
    static bool window_name_token(const Token& token) {
        if (token.type == TokenType::TK_IDENTIFIER) return true;
        if constexpr (D == Dialect::MySQL) {
            switch (token.type) {
                case TokenType::TK_ARRAY: case TokenType::TK_AVG: case TokenType::TK_BEGIN:
                case TokenType::TK_BUFFERS: case TokenType::TK_CHARSET: case TokenType::TK_COLUMNS:
                case TokenType::TK_COMMIT: case TokenType::TK_COMMITTED: case TokenType::TK_CONCURRENT:
                case TokenType::TK_CONFLICT: case TokenType::TK_COSTS: case TokenType::TK_COUNT:
                case TokenType::TK_DATA: case TokenType::TK_DEALLOCATE: case TokenType::TK_DO:
                case TokenType::TK_DUMPFILE: case TokenType::TK_DUPLICATE: case TokenType::TK_END:
                case TokenType::TK_EXECUTE: case TokenType::TK_FIELDS: case TokenType::TK_FORMAT:
                case TokenType::TK_FULL: case TokenType::TK_GLOBAL: case TokenType::TK_ISOLATION:
                case TokenType::TK_LEVEL: case TokenType::TK_LOCAL: case TokenType::TK_LOCKED:
                case TokenType::TK_MAX: case TokenType::TK_MEMBER: case TokenType::TK_MIN:
                case TokenType::TK_NAMES: case TokenType::TK_NOTHING: case TokenType::TK_NOWAIT:
                case TokenType::TK_OFFSET: case TokenType::TK_ONLY: case TokenType::TK_PERSIST:
                case TokenType::TK_PREPARE: case TokenType::TK_QUICK: case TokenType::TK_REPEATABLE:
                case TokenType::TK_RESET: case TokenType::TK_RETURNING: case TokenType::TK_ROLLBACK:
                case TokenType::TK_SAVEPOINT: case TokenType::TK_SERIALIZABLE: case TokenType::TK_SESSION:
                case TokenType::TK_SETTINGS: case TokenType::TK_SHARE: case TokenType::TK_SKIP:
                case TokenType::TK_SOUNDS: case TokenType::TK_START: case TokenType::TK_SUM:
                case TokenType::TK_SUMMARY: case TokenType::TK_TIMING: case TokenType::TK_TRANSACTION:
                case TokenType::TK_TRUNCATE: case TokenType::TK_UNCOMMITTED: case TokenType::TK_VERBOSE:
                case TokenType::TK_VIEW: case TokenType::TK_WAL:
                    return true;
                default: break;
            }
        }
        return false;
    }

    AstNode* syntax_error() {
        StringRef source = tok_.peek().source;
        if (source.empty() && tok_.input_end() > tok_.input_begin())
            source = StringRef{tok_.input_end() - 1, 1};
        tok_.flag_fatal_error_at(source);
        return nullptr;
    }

    bool has_operand_error() const { return operand_error_; }

    // Shared by statement, aggregate and window ORDER BY productions.
    AstNode* parse_sort_operator() {
        if (!keyword(tok_.peek(), "USING")) return syntax_error();
        tok_.skip();
        Token start = tok_.peek();
        Token last = start;
        if (keyword(start, "OPERATOR")) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
            tok_.skip();
            while (pg_column_name(tok_.peek())) {
                tok_.skip();
                if (tok_.peek().type != TokenType::TK_DOT) return syntax_error();
                tok_.skip();
            }
            if (!quantifiable_operator(tok_.peek().type) || tok_.peek().type == TokenType::TK_LIKE)
                return syntax_error();
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            last = tok_.next_token();
        } else {
            if (!quantifiable_operator(start.type) || start.type == TokenType::TK_LIKE) return syntax_error();
            tok_.skip();
        }
        StringRef spelling{start.source.ptr,
            static_cast<uint32_t>(last.source.ptr + last.source.len - start.source.ptr)};
        AstNode* node = make_node(arena_, NodeType::NODE_PG_SORT_USING, spelling);
        return node ? node : syntax_error();
    }

    // PG_GAPS_JSON_XML_PUBLIC
    AstNode* parse_json_xml_window(AstNode* expression) {
        return tok_.peek().type == TokenType::TK_OVER ? parse_window_function(expression) : expression;
    }

    AstNode* parse_json_xml_restricted() {
        bool previous = json_xml_restricted_;
        json_xml_restricted_ = true;
        AstNode* result = parse_complete();
        json_xml_restricted_ = previous;
        return result;
    }

    AstNode* parse_json_array_query() {
        if (!subquery_cb_ || !starts_query(tok_)) return syntax_error();
        return subquery_cb_(tok_, arena_);
    }

    // Type modifiers are validated as expressions but retained as non-editable syntax.
    StringRef parse_type_name(bool arrays = true) {
        if constexpr (D == Dialect::PostgreSQL)
            return PgTypeParser(tok_, parse_type_modifier, this).parse(arrays);
        return {};
    }

    AstNode* parse_complete(Precedence precedence = Precedence::NONE) {
        bool previous = require_complete_operands_;
        bool previous_error = operand_error_;
        operand_error_ = false;
        require_complete_operands_ = true;
        AstNode* result = parse(precedence);
        require_complete_operands_ = previous;
        operand_error_ = previous_error || operand_error_;
        return result;
    }

    // The next parse() may return a bare `*`: a whole target-list entry,
    // RETURNING entry or function argument. Every other expression, including
    // the operands inside that entry, rejects it in PostgreSQL.
    void allow_star() { star_allowed_ = true; }

    // Parse an expression with minimum precedence 0
    AstNode* parse(Precedence min_prec = Precedence::NONE, bool* mysql_simple_expression = nullptr) {
        ParseDepthGuard<D> depth(tok_);
        if (!depth) return nullptr;
        const bool star = star_allowed_;
        star_allowed_ = false;
        // b_expr restrictions apply to this operator chain; parenthesized
        // expressions and function arguments parsed by the atom remain a_expr.
        bool restricted = json_xml_restricted_;
        bool pattern_operand = pattern_operand_;
        json_xml_restricted_ = false;
        pattern_operand_ = false;
        AstNode* left = parse_atom();
        json_xml_restricted_ = restricted;
        if (!left) {
            pattern_operand_ = pattern_operand;
            operand_error_ = true;
            return nullptr;
        }
        if (require_complete_operands_ && operand_error_) return nullptr;
        // A bare `*` is a whole target-list entry or argument, never an
        // operand: what follows it is left for the caller to reject.
        if (D == Dialect::PostgreSQL && left->type == NodeType::NODE_ASTERISK) {
            pattern_operand_ = pattern_operand;
            return star && min_prec == Precedence::NONE ? left : syntax_error();
        }
        Token next = tok_.peek();
        if constexpr (D == Dialect::PostgreSQL) {
            if (next.type == TokenType::TK_DOUBLE_COLON || next.type == TokenType::TK_DOT ||
                next.type == TokenType::TK_LBRACKET) {
                left = parse_postfix(left);
                if (!left) { pattern_operand_ = pattern_operand; return nullptr; }
                next = tok_.peek();
            }
        }
        pattern_operand_ = pattern_operand;

        // PostgreSQL comparison operators do not associate (`a = b = c`, `a < b = c`),
        // and neither does BETWEEN.
        Precedence previous = Precedence::NONE;
        TokenType previous_type = TokenType::TK_EOF;
        ParseChainDepth<D> chain(tok_);
        size_t run = 0;  // links of the associative run topped by `left`
        TokenType run_type = TokenType::TK_EOF;  // its operator
        while (true) {
            if (json_xml_restricted_) {
                bool stop = false;
                static constexpr std::string_view words[] = {"AND", "OR", "NOT", "IN", "BETWEEN", "LIKE", "ILIKE",
                     "SIMILAR", "ISNULL", "NOTNULL", "COLLATE", "AT"};
                for (std::string_view word : words)
                    if (keyword(next, word)) { stop = true; break; }
                if (keyword(next, "IS")) {
                    auto lookahead = tok_; lookahead.skip();
                    if (keyword(lookahead.peek(), "NOT")) lookahead.skip();
                    if (!keyword(lookahead.peek(), "DISTINCT") && !keyword(lookahead.peek(), "DOCUMENT")) stop = true;
                }
                if (stop) break;
            }
            Precedence prec = infix_precedence(next.type);
            if constexpr (D == Dialect::PostgreSQL) {
                bool like = next.type == TokenType::TK_LIKE;
                // These PostgreSQL spellings are identifier tokens. Punctuation,
                // literals and other keyword kinds cannot introduce them.
                if (next.type == TokenType::TK_IDENTIFIER) {
                    if (keyword(next, "ILIKE")) {
                        prec = Precedence::PG_PREDICATE;
                        like = true;
                    } else if (keyword(next, "ISNULL") || keyword(next, "NOTNULL")) {
                        prec = Precedence::PG_IS;  // postfix null tests
                    } else if (keyword(next, "SIMILAR")) {
                        auto lookahead = tok_; lookahead.skip();
                        if (keyword(lookahead.peek(), "TO")) prec = Precedence::PG_PREDICATE;
                    } else if (keyword(next, "AT") || keyword(next, "OPERATOR")) {
                        auto lookahead = tok_; lookahead.skip();
                        if (keyword(next, "AT") &&
                            (keyword(lookahead.peek(), "TIME") || keyword(lookahead.peek(), "LOCAL")))
                            prec = Precedence::TIME_ZONE;
                        else if (keyword(next, "OPERATOR") && lookahead.peek().type == TokenType::TK_LPAREN)
                            prec = Precedence::PG_OPERATOR;
                    }
                }
                if (like) {
                    auto lookahead = tok_; lookahead.skip();
                    // LIKE-family operators share a nonassociative grammar boundary,
                    // including an incoming quantified operator.
                    if (pattern_operand_ && quantifier(lookahead.peek())) return syntax_error();
                    if (pattern_alias_boundary(lookahead.peek().type)) prec = Precedence::NONE;
                }
                // ANY/ALL/SOME does not change the incoming operator's binding.
                // PostgreSQL reduces a preceding expression using the operator
                // token's precedence before recognizing subquery_Op. Its later
                // %prec Op reduction must not pull "= ANY" into a LIKE operand
                // or move "* ANY" outside an addition.
            }
            if (prec <= min_prec) break;
            if constexpr (D == Dialect::MySQL) {
                if (mysql_simple_expression && prec < Precedence::COLLATION)
                    *mysql_simple_expression = false;
            }
            if constexpr (D == Dialect::PostgreSQL) {
                // IS [NOT] DISTINCT FROM ends in an operand, so, unlike the
                // postfix IS tests, it does not chain with a following IS.
                // So does a BETWEEN or LIKE-family predicate with the
                // predicates of its level (BETWEEN, IN, LIKE, ILIKE, SIMILAR
                // TO and their NOT forms); IN ends in a parenthesis and chains.
                if ((prec == Precedence::PG_COMPARISON && previous == Precedence::PG_COMPARISON) ||
                    (next.type == TokenType::TK_BETWEEN && previous_type == TokenType::TK_BETWEEN) ||
                    (prec == Precedence::PG_IS && previous == Precedence::PG_IS && pg_is_distinct(left)) ||
                    (prec == Precedence::PG_PREDICATE && previous == Precedence::PG_PREDICATE &&
                     pg_predicate_ends_in_operand(left)))
                    return syntax_error();
            }
            const auto left_precedence = previous;
            previous = prec;
            previous_type = next.type;
            // A run of one associative operator counts at most
            // kMaxLeftDeepRun links: a longer one is balanced when it ends.
            const bool associative = associative_operator(next);
            bool continues = false;
            if (run) {
                continues = associative && next.type == run_type;
                if (!continues) left = end_run(left, run);
            }
            if ((!continues || run < kMaxLeftDeepRun) && !chain.add()) return nullptr;

            AstNode* const operand = left;
            left = parse_infix(left, prec, left_precedence);
            if (!left) {
                operand_error_ = true;
                return nullptr;
            }
            if (!associative) {
                run = 0;
            } else if (binary_link(left, operand)) {
                run = continues ? run + 1 : 1;
                run_type = next.type;
            } else {
                run = 0;
            }
            if constexpr (D == Dialect::PostgreSQL) {
                // `a = ANY (...)` reduces at generic-operator precedence.
                if (prec == Precedence::PG_COMPARISON && left->first_child &&
                    left->first_child->next_sibling &&
                    left->first_child->next_sibling->type == NodeType::NODE_PG_QUANTIFIED_OPERAND)
                    previous = Precedence::PG_OPERATOR;
            }
            if (require_complete_operands_ && operand_error_) return nullptr;
            next = tok_.peek();
            if constexpr (D == Dialect::PostgreSQL) {
                if (next.type == TokenType::TK_DOUBLE_COLON) {
                    left = parse_postfix(end_run(left, run));
                    if (!left) return nullptr;
                    next = tok_.peek();
                }
            }
        }

        return end_run(left, run);
    }

    // Operators associative in SQL semantics, in every mode: regrouping a
    // chain of one changes neither its value nor its text (see balance_run),
    // and left-to-right short-circuiting is kept. AND, OR, and MySQL's &&
    // and || (OR, or CONCAT under PIPES_AS_CONCAT). Not arithmetic, which
    // overflows or rounds at each step, and not PostgreSQL's ||, whose
    // operand types resolve pairwise (`'a' || 1 || 2` is valid, `1 || 2`
    // alone is not; array || element): those keep the left-deep shape.
    static bool associative_operator(const Token& op) {
        switch (op.type) {
            case TokenType::TK_AND: case TokenType::TK_OR: return true;
            case TokenType::TK_DOUBLE_PIPE: case TokenType::TK_MYSQL_LOGICAL_AND: return D == Dialect::MySQL;
            default: return false;
        }
    }
    // A plain binary node over `operand` and one more operand (not a
    // quantified ANY/ALL operand): a run link.
    static bool binary_link(const AstNode* node, const AstNode* operand) {
        return node->type == NodeType::NODE_BINARY_OP && !node->flags && node->first_child == operand &&
            operand->next_sibling && !operand->next_sibling->next_sibling &&
            operand->next_sibling->type != NodeType::NODE_PG_QUANTIFIED_OPERAND;
    }
    AstNode* end_run(AstNode* left, size_t& run) {
        if (run > kMaxLeftDeepRun) left = balance_run(left, run, arena_);
        run = 0;
        return left;
    }

    // Named arguments are only valid inside function/procedure argument lists.
    AstNode* parse_argument(bool complete = false) {
        if constexpr (D == Dialect::PostgreSQL) {
            Token name = tok_.peek();
            if (keyword(name, "VARIADIC")) {
                tok_.skip();
                if (keyword(tok_.peek(), "VARIADIC")) return syntax_error();
                AstNode* value = parse_argument(true);
                if (!value || value->type == NodeType::NODE_ASTERISK ||
                    (tok_.peek().type != TokenType::TK_RPAREN && tok_.peek().type != TokenType::TK_ORDER))
                    return syntax_error();
                AstNode* node = make_node(arena_, NodeType::NODE_PG_VARIADIC_ARGUMENT);
                if (!node) return syntax_error();
                node->add_child(value);
                return node;
            }
            {
                auto lookahead = tok_;
                lookahead.skip();
                Token separator = lookahead.peek();
                if (separator.type == TokenType::TK_NAMED_ARGUMENT || separator.type == TokenType::TK_COLON_EQUAL) {
                    if (!pg_type_function_name(name)) return syntax_error();
                    lookahead.skip();
                    tok_ = lookahead;
                    AstNode* value = parse_complete();
                    if (!value) return syntax_error();
                    AstNode* node = make_node(arena_, NodeType::NODE_NAMED_ARGUMENT,
                        name.source.empty() ? name.text : name.source);
                    if (!node) return syntax_error();
                    node->add_child(value);
                    return node;
                }
            }
        }
        return complete ? parse_complete() : parse();
    }

private:
    Tokenizer<D>& tok_;
    Arena& arena_;
    SubqueryParseCallback<D> subquery_cb_ = nullptr;
    // A failed operand fails the whole expression instead of being dropped.
    // Always on for PostgreSQL; MySQL callers opt in (VALUES rows, for one).
    bool require_complete_operands_;
    bool allow_mysql_count_distinct_ = false;
    bool allow_mysql_expanded_distinct_ = false;
    bool operand_error_ = false;
    bool star_allowed_ = false;
    bool json_xml_restricted_ = false;
    bool pattern_operand_ = false;

    static bool pattern_alias_boundary(TokenType type) {
        switch (type) {
            case TokenType::TK_EOF: case TokenType::TK_SEMICOLON: case TokenType::TK_COMMA:
            case TokenType::TK_RPAREN: case TokenType::TK_FROM: case TokenType::TK_WHERE:
            case TokenType::TK_GROUP: case TokenType::TK_HAVING: case TokenType::TK_ORDER:
            case TokenType::TK_LIMIT: case TokenType::TK_OFFSET: case TokenType::TK_FETCH:
            case TokenType::TK_FOR: case TokenType::TK_UNION: case TokenType::TK_INTERSECT:
            case TokenType::TK_EXCEPT: case TokenType::TK_INTO: return true;
            default: return false;
        }
    }

    // Only identify a possible type prefix here. Building modifier expressions
    // before finding its string literal would parse ordinary function arguments
    // twice at every nesting level and retain every discarded AST in the arena.
    static bool scan_type_modifier(Tokenizer<Dialect::PostgreSQL>& tokenizer, void*) {
        unsigned parentheses = 0, brackets = 0;
        bool consumed = false;
        while (true) {
            const TokenType type = tokenizer.peek().type;
            if (type == TokenType::TK_EOF || type == TokenType::TK_ERROR ||
                type == TokenType::TK_SEMICOLON) return false;
            if (!parentheses && !brackets &&
                (type == TokenType::TK_COMMA || type == TokenType::TK_RPAREN)) return consumed;
            if (type == TokenType::TK_LPAREN) {
                // Nested deeper than the parse can recurse: no modifier, and
                // scanning on would rescan the nest at every level.
                if (++parentheses + brackets > tokenizer.depth_left() + 2) return false;
            } else if (type == TokenType::TK_RPAREN) {
                if (!parentheses) return false;
                --parentheses;
            } else if (type == TokenType::TK_LBRACKET) ++brackets;
            else if (type == TokenType::TK_RBRACKET) {
                if (!brackets) return false;
                --brackets;
            }
            tokenizer.skip();
            consumed = true;
        }
    }

    static bool parse_type_modifier(Tokenizer<Dialect::PostgreSQL>& tokenizer, void* context) {
        auto* owner = static_cast<ExpressionParser*>(context);
        ExpressionParser<Dialect::PostgreSQL> parser(tokenizer, owner->arena_, true);
        if constexpr (D == Dialect::PostgreSQL) parser.set_subquery_callback(owner->subquery_cb_);
        AstNode* expression = parser.parse_complete();
        return expression && expression->type != NodeType::NODE_ASTERISK;
    }

    // Parse a subquery: if callback is set, use it; otherwise skip.
    // The tokenizer is positioned right after '(' and on the SELECT keyword.
    // Returns a NODE_SUBQUERY node, possibly with a parsed SELECT child.
    AstNode* parse_subquery_inner() {
        AstNode* node = make_node(arena_, NodeType::NODE_SUBQUERY);
        if (!node) return syntax_error();
        if (subquery_cb_) {
            // Callback parses from current position (on SELECT keyword).
            // It should consume everything up to but NOT including ')'.
            AstNode* inner = subquery_cb_(tok_, arena_);
            if (!inner && (D == Dialect::PostgreSQL || require_complete_operands_)) return syntax_error();
            if (D == Dialect::PostgreSQL || require_complete_operands_) {
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            }
            if (inner) node->add_child(inner);
            // Consume the closing ')'
            if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
        } else {
            // Legacy: skip to matching paren
            const char* start = tok_.peek().text.ptr;
            const char* end = skip_to_matching_paren();
            if (start && end && end >= start) {
                node->set_value(StringRef{start,
                    static_cast<uint32_t>(end - start)});
            }
        }
        return node;
    }

    // Parse a primary expression (atom)
    AstNode* parse_atom() {
        Token t = tok_.peek();
        if constexpr (D == Dialect::MySQL) {
            if (mysql_charset_introducer(t)) return parse_mysql_charset_literal();
            // Reserved statement/join tokens are also native function names.
            if (t.type == TokenType::TK_INSERT || t.type == TokenType::TK_LEFT || t.type == TokenType::TK_RIGHT) {
                auto look = tok_;
                look.skip();
                if (look.peek().type == TokenType::TK_LPAREN) {
                    tok_.skip();
                    return parse_identifier_or_function(t);
                }
            }
            if (keyword(t, "DATE") || keyword(t, "TIME") || keyword(t, "TIMESTAMP") ||
                keyword(t, "N") || keyword(t, "BINARY")) {
                auto look = tok_;
                look.skip();
                Token next = look.peek();
                const bool temporal = keyword(t, "DATE") || keyword(t, "TIME") ||
                                      keyword(t, "TIMESTAMP");
                const bool national = keyword(t, "N") && next.type == TokenType::TK_STRING &&
                    t.source.ptr + t.source.len == next.source.ptr && next.source.ptr[0] == '\'';
                // `BINARY simple_expr`: what can start MySQL's simple_expr.
                // NOT cannot (`BINARY NOT 1` is a syntax error), `!` can.
                const bool binary = keyword(t, "BINARY") &&
                    ((mysql_identifier_word(next) && next.type != TokenType::TK_AS) ||
                     next.type == TokenType::TK_STRING ||
                     next.type == TokenType::TK_INTEGER || next.type == TokenType::TK_FLOAT ||
                     next.type == TokenType::TK_HEX_LITERAL || next.type == TokenType::TK_BIT_LITERAL ||
                     next.type == TokenType::TK_LPAREN || next.type == TokenType::TK_PLUS ||
                     next.type == TokenType::TK_MINUS || next.type == TokenType::TK_TILDE ||
                     next.type == TokenType::TK_EXCLAIM || next.type == TokenType::TK_QUESTION ||
                     next.type == TokenType::TK_USER_VARIABLE || next.type == TokenType::TK_DOUBLE_AT ||
                     next.type == TokenType::TK_NULL || next.type == TokenType::TK_TRUE ||
                     next.type == TokenType::TK_FALSE || next.type == TokenType::TK_CASE ||
                     next.type == TokenType::TK_INTERVAL || next.type == TokenType::TK_NOT);
                if (national || (binary && next.type == TokenType::TK_NOT)) return syntax_error();
                // DATE/TIME/TIMESTAMP 'text': one string token, no introducer
                // and no concatenation (a second string is an alias). The
                // server validates the value.
                if (temporal && next.type == TokenType::TK_STRING) {
                    tok_.skip();
                    const Token text = tok_.next_token();
                    AstNode* node = make_node(arena_, NodeType::NODE_MYSQL_TEMPORAL_LITERAL, t.text);
                    AstNode* literal = make_node_from_token(arena_, NodeType::NODE_LITERAL_STRING, text);
                    if (!node || !literal) return syntax_error();
                    node->add_child(literal);
                    node->set_source({t.source.ptr,
                        static_cast<uint32_t>(text.source.ptr + text.source.len - t.source.ptr)});
                    return node;
                }
                // BINARY binds like a unary minus: `BINARY a COLLATE c` is
                // `BINARY (a COLLATE c)`, `BINARY a + 1` is `(BINARY a) + 1`.
                if (binary) {
                    tok_.skip();
                    AstNode* operand = parse(Precedence::UNARY);
                    if (!operand) return nullptr;
                    AstNode* node = make_node(arena_, NodeType::NODE_MYSQL_BINARY_CAST, t.text);
                    if (!node) return syntax_error();
                    set_span_through_node_(node, t.source, operand);
                    node->add_child(operand);
                    return node;
                }
            }
        }
        if constexpr (D == Dialect::PostgreSQL) {
            if (keyword(t, "COLLATION")) {
                auto look = tok_;
                look.skip();
                if (keyword(look.peek(), "FOR")) {
                    tok_ = look;
                    tok_.skip();
                    if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
                    tok_.skip();
                    auto* value = parse_complete();
                    if (!value || value->type == NodeType::NODE_ASTERISK || tok_.peek().type != TokenType::TK_RPAREN)
                        return syntax_error();
                    tok_.skip();
                    auto* node = make_node(arena_, NodeType::NODE_PG_COLLATION_FOR);
                    if (!node) return syntax_error();
                    node->add_child(value);
                    return node;
                }
            }
            if ((t.type == TokenType::TK_IDENTIFIER || t.type == TokenType::TK_INTERVAL) &&
                (keyword(t, "OPERATOR") || keyword(t, "INTERVAL"))) {
                auto lookahead = tok_;
                lookahead.skip();
                if (keyword(t, "OPERATOR") && lookahead.peek().type == TokenType::TK_LPAREN)
                    return parse_qualified_operator(nullptr);
                if (keyword(t, "INTERVAL") && (lookahead.peek().type == TokenType::TK_STRING ||
                    lookahead.peek().type == TokenType::TK_LPAREN || lookahead.peek().type == TokenType::TK_INTEGER ||
                    lookahead.peek().type == TokenType::TK_FLOAT))
                    return parse_interval_literal(t);
            }
            if (PgTypeParser::name_token(t) && !keyword(t, "INTERVAL")) {
                // Consume the name once. Ordinary references use the real
                // tokenizer's cached next token rather than rescanning a copy.
                tok_.skip();
                const Token next = tok_.peek();
                if (next.type == TokenType::TK_LPAREN && (keyword(t, "POSITION") || keyword(t, "OVERLAY")))
                    return parse_identifier_or_function(t);
                if (next.type == TokenType::TK_STRING && t.text.len == 1 &&
                    !token_was_delimited_(t) && (t.text.ptr[0] == 'b' || t.text.ptr[0] == 'B' ||
                    t.text.ptr[0] == 'x' || t.text.ptr[0] == 'X') &&
                    t.source.ptr + t.source.len == next.source.ptr) {
                    tok_.skip();
                    StringRef literal{t.source.ptr, static_cast<uint32_t>(next.source.ptr + next.source.len - t.source.ptr)};
                    return make_node(arena_, (t.text.ptr[0] == 'b' || t.text.ptr[0] == 'B') ?
                        NodeType::NODE_LITERAL_BIT : NodeType::NODE_LITERAL_HEX, literal);
                }
                // Avoid scanning a complete type for ordinary column references.
                // A reserved keyword names no type.
                if ((next.type == TokenType::TK_STRING || next.type == TokenType::TK_LPAREN ||
                    next.type == TokenType::TK_DOT || keyword(t, "TIMESTAMP") ||
                    keyword(t, "TIME") || keyword(t, "DOUBLE") || keyword(t, "CHARACTER") ||
                    keyword(t, "CHAR") || keyword(t, "NCHAR") || keyword(t, "NATIONAL") || keyword(t, "BIT")) &&
                    (pg_column_name(t) || pg_type_function_name(t))) {
                    // `f(...)` and `a.b...` are nearly always a call or a
                    // column, rarely a typed literal `f(args) 'text'`. Looking
                    // for the literal first would rescan the rest of
                    // f(f(f(...))) at every level, so parse the reference and
                    // look for the literal only when a string follows it.
                    // Such a name always parses as a reference (the literal's
                    // modifiers are call arguments), so a failure is final;
                    // retrying as a literal would double the work per level.
                    // A name that cannot be called (`numeric(12, 2) '1'`) and
                    // keyword-led types (`time(3) with time zone '...'`) keep
                    // the scan.
                    if (next.type == TokenType::TK_DOT ||
                        (next.type == TokenType::TK_LPAREN && pg_type_function_name(t) &&
                         !keyword(t, "TIMESTAMP") && !keyword(t, "TIME") && !keyword(t, "DOUBLE") &&
                         !keyword(t, "CHARACTER") && !keyword(t, "CHAR") && !keyword(t, "NCHAR") &&
                         !keyword(t, "NATIONAL") && !keyword(t, "BIT"))) {
                        const auto saved = tok_;
                        const bool saved_operand_error = operand_error_;
                        AstNode* reference = parse_identifier_or_function(t);
                        if (!reference || tok_.peek().type != TokenType::TK_STRING) return reference;
                        tok_ = saved;
                        operand_error_ = saved_operand_error;
                    }
                    // Of the keywords that cannot name a function (COALESCE,
                    // XMLELEMENT, ...) only the built-in type names begin a
                    // typed literal; the others need no scan.
                    if (next.type == TokenType::TK_LPAREN && !pg_type_function_name(t) &&
                        !keyword(t, "BIGINT") && !keyword(t, "BIT") && !keyword(t, "BOOLEAN") &&
                        !keyword(t, "CHAR") && !keyword(t, "CHARACTER") && !keyword(t, "DEC") &&
                        !keyword(t, "DECIMAL") && !keyword(t, "DOUBLE") && !keyword(t, "FLOAT") &&
                        !keyword(t, "INT") && !keyword(t, "INTEGER") && !keyword(t, "INTERVAL") &&
                        !keyword(t, "JSON") && !keyword(t, "NATIONAL") && !keyword(t, "NCHAR") &&
                        !keyword(t, "NUMERIC") && !keyword(t, "REAL") && !keyword(t, "SMALLINT") &&
                        !keyword(t, "TIME") && !keyword(t, "TIMESTAMP") && !keyword(t, "VARCHAR"))
                        return parse_identifier_or_function(t);
                    auto lookahead = tok_;
                    StringRef type = PgTypeParser(lookahead, scan_type_modifier).parse(false, true, &t);
                    if (!type.empty() && lookahead.peek().type == TokenType::TK_STRING) {
                        lookahead = tok_;
                        type = PgTypeParser(lookahead, parse_type_modifier, this).parse(false, true, &t);
                        if (type.empty() || lookahead.peek().type != TokenType::TK_STRING)
                            return syntax_error();
                        Token literal = lookahead.next_token();
                        tok_ = lookahead;
                        AstNode* value = make_node_from_token(arena_, NodeType::NODE_LITERAL_STRING, literal);
                        return make_cast(value, type);
                    }
                }
                return parse_identifier_or_function(t);
            }
        }

        switch (t.type) {
            case TokenType::TK_INTEGER: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_INT, t);
            }
            case TokenType::TK_FLOAT: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_FLOAT, t);
            }
            case TokenType::TK_HEX_LITERAL: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_HEX, t);
            }
            case TokenType::TK_BIT_LITERAL: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_BIT, t);
            }
            case TokenType::TK_STRING: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_STRING, t);
            }
            case TokenType::TK_UNICODE_STRING: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_UNICODE_STRING, t);
            }
            case TokenType::TK_NULL: {
                tok_.skip();
                AstNode* node = make_node_from_token(arena_, NodeType::NODE_LITERAL_NULL, t);
                if (node) node->set_value(StringRef{"NULL", 4});
                return node;
            }
            case TokenType::TK_TRUE:
            case TokenType::TK_FALSE: {
                tok_.skip();
                return make_node_from_token(arena_, NodeType::NODE_LITERAL_INT, t);
            }
            case TokenType::TK_DEFAULT: {
                tok_.skip();
                return make_node(arena_, NodeType::NODE_IDENTIFIER, t.text);
            }
            case TokenType::TK_INTERVAL: {
                return parse_interval_literal(t);
            }
            case TokenType::TK_ALL:
                return syntax_error();
            case TokenType::TK_ASTERISK: {
                tok_.skip();
                return make_node(arena_, NodeType::NODE_ASTERISK, t.text);
            }
            case TokenType::TK_QUESTION: {
                tok_.skip();
                return make_node(arena_, NodeType::NODE_PLACEHOLDER, t.text);
            }
            case TokenType::TK_DOLLAR_NUM: {
                tok_.skip();
                return make_node(arena_, NodeType::NODE_PLACEHOLDER, t.text);
            }
            case TokenType::TK_AT: {
                tok_.skip();
                Token name = tok_.next_token();
                return parse_at_identifier(t, name, nullptr);
            }
            case TokenType::TK_USER_VARIABLE: {
                tok_.skip();
                return make_mysql_user_variable_node(arena_, t);
            }
            case TokenType::TK_DOUBLE_AT: {
                tok_.skip();
                Token name = tok_.next_token();
                Token qualified;
                if (tok_.peek().type == TokenType::TK_DOT) {
                    tok_.skip();
                    qualified = tok_.next_token();
                    return parse_at_identifier(t, name, &qualified);
                }
                return parse_at_identifier(t, name, nullptr);
            }
            case TokenType::TK_PG_OPERATOR: {
                if constexpr (D == Dialect::PostgreSQL) {
                    tok_.skip();
                    AstNode* operand = parse_complete(Precedence::PG_OPERATOR);
                    if (!operand) return syntax_error();
                    AstNode* node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(t), FLAG_PG_OPERATOR);
                    if (!node) return syntax_error();
                    node->add_child(operand);
                    return node;
                }
                return nullptr;
            }
            case TokenType::TK_MINUS: {
                // Unary minus
                tok_.skip();
                AstNode* operand = parse(Precedence::UNARY);
                if (!operand) return nullptr;
                AstNode* node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(t));
                if (!node) return syntax_error();
                set_span_through_node_(node, t.source, operand);
                node->add_child(operand);
                return node;
            }
            case TokenType::TK_PLUS: {
                // Unary plus
                tok_.skip();
                AstNode* operand = parse(Precedence::UNARY);
                if (!operand) return nullptr;
                AstNode* node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(t));
                if (!node) return syntax_error();
                set_span_through_node_(node, t.source, operand);
                node->add_child(operand);
                return node;
            }
            case TokenType::TK_NOT: {
                tok_.skip();
                AstNode* operand = parse(Precedence::NOT);
                if (!operand) return nullptr;
                AstNode* node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(t));
                if (!node) return syntax_error();
                set_span_through_node_(node, t.source, operand);
                node->add_child(operand);
                return node;
            }
            case TokenType::TK_EXISTS: {
                tok_.skip();
                // EXISTS (subquery)
                if (tok_.peek().type == TokenType::TK_LPAREN) {
                    tok_.skip();
                    // We expect SELECT inside
                    if (starts_query(tok_)) {
                        AstNode* node = parse_subquery_inner();
                        if (!node) return nullptr;
                        // Mark as EXISTS subquery via flags
                        node->flags = 1; // 1 = EXISTS context
                        return node;
                    }
                    if (D == Dialect::PostgreSQL || require_complete_operands_) return syntax_error();
                    // Legacy MySQL fallback.
                    AstNode* node = make_node(arena_, NodeType::NODE_SUBQUERY);
                    if (!node) return syntax_error();
                    node->flags = 1;
                    skip_to_matching_paren();
                    return node;
                }
                if (D == Dialect::PostgreSQL || require_complete_operands_) return syntax_error();
                AstNode* node = make_node(arena_, NodeType::NODE_SUBQUERY);
                if (!node) return syntax_error();
                node->flags = 1;
                return node;
            }
            case TokenType::TK_ARRAY: {
                tok_.skip();
                // ARRAY is a nonreserved MySQL identifier/function name.
                if constexpr (D == Dialect::MySQL) return parse_identifier_or_function(t);
                return parse_array_constructor();
            }
            case TokenType::TK_ROW: {
                // ROW(expr, expr, ...) — explicit row constructor
                tok_.skip();
                if (tok_.peek().type == TokenType::TK_LPAREN) {
                    tok_.skip();
                    AstNode* tuple = make_node(arena_, NodeType::NODE_TUPLE, t.text);
                    if (!tuple) return syntax_error();
                    if (tok_.peek().type != TokenType::TK_RPAREN) {
                        ChildList tuple_children(tuple);
                        while (true) {
                            AstNode* elem = parse();
                            if (D == Dialect::MySQL && !elem && require_complete_operands_) return syntax_error();
                            if (elem) tuple_children.add(elem);
                            if (tok_.peek().type == TokenType::TK_COMMA) tok_.skip();
                            else break;
                        }
                    }
                    if constexpr (D == Dialect::MySQL) {
                        if (require_complete_operands_ && (!tuple->first_child ||
                            !tuple->first_child->next_sibling || tok_.peek().type != TokenType::TK_RPAREN))
                            return syntax_error();
                    }
                    if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
                    return parse_postfix(tuple);
                }
                if (D == Dialect::MySQL && require_complete_operands_) return syntax_error();
                return make_node(arena_, NodeType::NODE_IDENTIFIER, t.text);
            }
            case TokenType::TK_CASE: {
                tok_.skip();
                return parse_case();
            }
            case TokenType::TK_LPAREN: {
                tok_.skip();
                // Could be subquery: (SELECT ...)
                if (starts_query(tok_)) {
                    AstNode* node = parse_subquery_inner();
                    return parse_postfix(node);
                }
                // Empty tuple: ()
                if (tok_.peek().type == TokenType::TK_RPAREN) {
                    if (D == Dialect::PostgreSQL || require_complete_operands_) return syntax_error();
                    tok_.skip();
                    AstNode* tuple = make_node(arena_, NodeType::NODE_TUPLE);
                    if (!tuple) return syntax_error();
                    return parse_postfix(tuple);
                }
                AstNode* expr = parse();
                if (D == Dialect::MySQL && !expr && require_complete_operands_) return syntax_error();
                if (D == Dialect::PostgreSQL && (!expr || expr->type == NodeType::NODE_ASTERISK))
                    return syntax_error();
                if (tok_.peek().type == TokenType::TK_COMMA) {
                    // Tuple: (expr, expr, ...)
                    AstNode* tuple = make_node(arena_, NodeType::NODE_TUPLE);
                    if (!tuple) return syntax_error();
                    if (expr) tuple->add_child(expr);
                    ChildList tuple_children(tuple);
                    while (tok_.peek().type == TokenType::TK_COMMA) {
                        tok_.skip();
                        AstNode* elem = parse();
                        if (D == Dialect::MySQL && !elem && require_complete_operands_) return syntax_error();
                        if (elem) tuple_children.add(elem);
                    }
                    if (D == Dialect::MySQL && require_complete_operands_ && tok_.peek().type != TokenType::TK_RPAREN)
                        return syntax_error();
                    if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
                    return parse_postfix(tuple);
                }
                if (tok_.peek().type == TokenType::TK_RPAREN) {
                    Token close = tok_.next_token();
                    AstNode* wrapper = make_node(arena_, NodeType::NODE_EXPRESSION);
                    if (!wrapper) return syntax_error();
                    wrapper->set_source(StringRef{t.source.ptr,
                        static_cast<uint32_t>(close.source.ptr + close.source.len - t.source.ptr)});
                    wrapper->add_child(expr);
                    return parse_postfix(wrapper);
                }
                if (D == Dialect::MySQL && require_complete_operands_) return syntax_error();
                // Check for postfix: (expr).field or (expr)[index]
                return parse_postfix(expr);
            }
            case TokenType::TK_IDENTIFIER: {
                tok_.skip();
                return parse_identifier_or_function(t);
            }
            // Keywords that can appear as identifiers in expression context
            // (e.g., column names that happen to be keywords)
            default: {
                if constexpr (D == Dialect::PostgreSQL) {
                    auto look = tok_; look.skip();
                    if (pg_type_function_name(t) && look.peek().type == TokenType::TK_LPAREN) {
                        tok_.skip();
                        return parse_identifier_or_function(t);
                    }
                }
                if (is_keyword_as_identifier(t.type)) {
                    tok_.skip();
                    return parse_identifier_or_function(t);
                }
                return nullptr;  // not an expression
            }
        }
    }

    void set_span_through_node_(AstNode* node, StringRef start,
                                       const AstNode* end_node) {
        if (!node || !start.ptr || !end_node) return;
        StringRef end = end_node->source();
        if (end.empty()) end = end_node->value();
        const auto input = reinterpret_cast<uintptr_t>(tok_.input_begin());
        const auto limit = reinterpret_cast<uintptr_t>(tok_.input_end());
        const auto first = reinterpret_cast<uintptr_t>(start.ptr);
        const auto last = reinterpret_cast<uintptr_t>(end.ptr);
        if (first < input || first > limit || last < first || last > limit ||
            end.len > limit - last) return;
        node->set_source(StringRef{start.ptr, static_cast<uint32_t>(last + end.len - first)});
    }

    AstNode* parse_aggregate_order() {
        tok_.skip(); // ORDER
        if (tok_.peek().type != TokenType::TK_BY) return syntax_error();
        tok_.skip();
        AstNode* order = make_node(arena_, NodeType::NODE_AGGREGATE_ORDER_BY);
        if (!order) return syntax_error();
        ChildList order_children(order);
        while (true) {
            AstNode* value = parse_complete();
            if (!value || value->type == NodeType::NODE_ASTERISK) return syntax_error();
            AstNode* item = make_node(arena_, NodeType::NODE_ORDER_BY_ITEM);
            if (!item) return syntax_error();
            item->add_child(value);
            Token direction = tok_.peek();
            if (direction.type == TokenType::TK_ASC || direction.type == TokenType::TK_DESC) {
                tok_.skip();
                AstNode* ordering = make_node(arena_, NodeType::NODE_IDENTIFIER, direction.text);
                if (!ordering) return syntax_error();
                item->add_child(ordering);
            } else if constexpr (D == Dialect::PostgreSQL) {
                if (direction.type == TokenType::TK_USING) {
                    AstNode* ordering = parse_sort_operator();
                    if (!ordering) return syntax_error();
                    item->add_child(ordering);
                }
            }
            if (D == Dialect::PostgreSQL && keyword(tok_.peek(), "NULLS")) {
                tok_.skip();
                Token placement = tok_.peek();
                if (!keyword(placement, "FIRST") && !keyword(placement, "LAST")) return syntax_error();
                tok_.skip();
                item->flags |= FLAG_ORDER_NULLS;
                AstNode* nulls = make_node(arena_, NodeType::NODE_IDENTIFIER,
                    keyword(placement, "FIRST") ? StringRef{"NULLS FIRST", 11} : StringRef{"NULLS LAST", 10});
                if (!nulls) return syntax_error();
                item->add_child(nulls);
            }
            order_children.add(item);
            if (tok_.peek().type != TokenType::TK_COMMA) break;
            tok_.skip();
        }
        return order;
    }

    AstNode* parse_at_identifier(const Token& prefix, const Token& name, const Token* qualified) {
        const StringRef first = name.source;
        const StringRef second = qualified ? qualified->source : StringRef{};
        if (first.empty() || (qualified && second.empty())) return syntax_error();
        const size_t size = prefix.text.len + first.len + (qualified ? 1 + second.len : 0);
        char* buffer = static_cast<char*>(arena_.allocate(size));
        if (!buffer) return syntax_error();
        std::memcpy(buffer, prefix.text.ptr, prefix.text.len);
        std::memcpy(buffer + prefix.text.len, first.ptr, first.len);
        if (qualified) {
            buffer[prefix.text.len + first.len] = '.';
            std::memcpy(buffer + prefix.text.len + first.len + 1, second.ptr, second.len);
        }
        auto* node = make_node(arena_, NodeType::NODE_COLUMN_REF,
            StringRef{buffer, static_cast<uint32_t>(size)});
        if (!node) return syntax_error();
        StringRef last = qualified ? second : first;
        node->set_source(StringRef{prefix.source.ptr,
            static_cast<uint32_t>(last.ptr + last.len - prefix.source.ptr)});
        return node;
    }

    StringRef canonical_function_name(StringRef source, bool qualified) {
        if constexpr (D == Dialect::MySQL) {
            if (!qualified) return arena_.allocate_upper(source);
        }
        if (!qualified) {
            // Quoted and U&"..." names keep their spelling.
            if (source.len && (source.ptr[0] == '"' ||
                (source.len > 2 && (source.ptr[0] == 'U' || source.ptr[0] == 'u') && source.ptr[1] == '&')))
                return source;
            return arena_.allocate_lower(source);
        }
        // Qualified function names may mix quoted and unquoted components.
        // Tokenize the name alone to remove whitespace/comments around dots.
        Tokenizer<D> names;
        if constexpr (D == Dialect::MySQL) names.set_mysql_ansi_quotes(tok_.mysql_ansi_quotes());
        names.reset(source.ptr, source.len);
        char* buffer = static_cast<char*>(arena_.allocate(source.len));
        if (!buffer) return {};
        uint32_t length = 0;
        for (Token part = names.next_token(); part.type != TokenType::TK_EOF; part = names.next_token()) {
            StringRef spelling = part.source;
            const bool quoted = spelling.len && (spelling.ptr[0] == '"' || spelling.ptr[0] == '`');
            for (uint32_t i = 0; i < spelling.len; ++i) {
                char c = spelling.ptr[i];
                if constexpr (D == Dialect::PostgreSQL) {
                    if (!quoted && c >= 'A' && c <= 'Z') c += 'a' - 'A';
                }
                buffer[length++] = c;
            }
        }
        return StringRef{buffer, length};
    }

    AstNode* parse_identifier_or_function(const Token& name_token) {
        if constexpr (D == Dialect::MySQL) {
            // REPLACE is both a hintable statement keyword and a native
            // string function. MySQL discards its hint payload in the latter.
            if (name_token.type == TokenType::TK_REPLACE &&
                tok_.peek().type == TokenType::TK_MYSQL_OPTIMIZER_HINT) tok_.skip();
            if (tok_.peek().type == TokenType::TK_LPAREN &&
                (keyword(name_token, "CAST") || keyword(name_token, "CONVERT")))
                return parse_mysql_conversion(keyword(name_token, "CONVERT"));
            if (keyword(name_token, "MATCH")) return parse_mysql_match();
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "TRIM") &&
                name_token.source.ptr + name_token.source.len == tok_.peek().source.ptr)
                return parse_trim();
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "POSITION") &&
                name_token.source.ptr + name_token.source.len == tok_.peek().source.ptr)
                return parse_position();
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "JSON_VALUE"))
                return parse_mysql_json_value();
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "CHAR"))
                return parse_mysql_char(name_token);
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "EXTRACT") &&
                name_token.source.ptr + name_token.source.len == tok_.peek().source.ptr)
                return parse_mysql_extract();
            // Native SUBSTRING aliases require adjacency unless IGNORE_SPACE is enabled.
            if (tok_.peek().type == TokenType::TK_LPAREN &&
                name_token.source.ptr + name_token.source.len == tok_.peek().source.ptr &&
                (keyword(name_token, "SUBSTRING") || keyword(name_token, "SUBSTR") || keyword(name_token, "MID")))
                return parse_mysql_substring(name_token);
            if (tok_.peek().type == TokenType::TK_LPAREN && keyword(name_token, "GROUP_CONCAT"))
                return parse_mysql_group_concat();
            // Native JSON aggregates require adjacency with IGNORE_SPACE off.
            if (tok_.peek().type == TokenType::TK_LPAREN &&
                name_token.source.ptr + name_token.source.len == tok_.peek().source.ptr &&
                (keyword(name_token, "JSON_ARRAYAGG") || keyword(name_token, "JSON_OBJECTAGG")))
                return parse_mysql_json_aggregate(name_token);
        }
        if constexpr (D == Dialect::PostgreSQL) {
            const bool has_arguments = tok_.peek().type == TokenType::TK_LPAREN;
            // PG_GAPS_JSON_XML_EXPRESSION_HOOK
            if (has_arguments &&
                PgSqlJsonParser<D, ExpressionParser<D>>::recognizes(name_token))
                return PgSqlJsonParser<D, ExpressionParser<D>>(tok_, arena_, *this).parse(name_token);
            if (has_arguments && keyword(name_token, "EXTRACT"))
                return parse_extract();
            if (has_arguments && keyword(name_token, "TRIM"))
                return parse_trim();
            if (has_arguments && keyword(name_token, "POSITION"))
                return parse_position();
            if (has_arguments && keyword(name_token, "OVERLAY"))
                return parse_overlay(name_token);
            if (has_arguments && keyword(name_token, "NORMALIZE")) {
                tok_.skip();
                AstNode* value = parse_complete();
                if (!value || value->type == NodeType::NODE_ASTERISK) return syntax_error();
                StringRef form;
                if (tok_.peek().type == TokenType::TK_COMMA) {
                    tok_.skip();
                    Token name = tok_.peek();
                    if (!keyword(name, "NFC") && !keyword(name, "NFD") &&
                        !keyword(name, "NFKC") && !keyword(name, "NFKD")) return syntax_error();
                    form = tok_.next_token().source;
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                tok_.skip();
                AstNode* node = make_node(arena_, NodeType::NODE_PG_NORMALIZE, form);
                if (!node) return syntax_error();
                node->add_child(value);
                return node;
            }
            if (has_arguments &&
                (keyword(name_token, "MERGE_ACTION") || keyword(name_token, "CURRENT_TIMESTAMP") ||
                 keyword(name_token, "CURRENT_TIME") || keyword(name_token, "LOCALTIMESTAMP") ||
                 keyword(name_token, "LOCALTIME"))) {
                tok_.skip();
                AstNode* function = make_node(arena_, NodeType::NODE_FUNCTION_CALL, name_token.source);
                if (!function) return syntax_error();
                if (!keyword(name_token, "MERGE_ACTION")) {
                    if (tok_.peek().type != TokenType::TK_INTEGER) return syntax_error();
                    AstNode* precision = make_node_from_token(arena_, NodeType::NODE_LITERAL_INT, tok_.next_token());
                    if (!precision) return syntax_error();
                    function->add_child(precision);
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                tok_.skip();
                return function;
            }
            if (has_arguments && keyword(name_token, "SUBSTRING")) {
                // Plain comma-separated substring calls remain ordinary function calls.
                auto saved = tok_;
                tok_.skip();
                if (tok_.peek().type != TokenType::TK_RPAREN) {
                    AstNode* first = parse_complete();
                    if (!first) return syntax_error();
                    if (keyword(tok_.peek(), "FROM") || keyword(tok_.peek(), "FOR") ||
                        keyword(tok_.peek(), "SIMILAR")) return parse_substring(first);
                }
                tok_ = saved;
            }
            if (keyword(name_token, "CAST") && has_arguments) {
                tok_.skip();
                AstNode* value = parse_complete();
                if (!value || tok_.peek().type != TokenType::TK_AS) return syntax_error();
                tok_.skip();
                StringRef type = parse_type_name();
                if (type.empty() || tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                Token close = tok_.next_token();
                AstNode* cast = make_cast(value, type);
                if (cast) cast->set_source(StringRef{name_token.source.ptr,
                    static_cast<uint32_t>(close.source.ptr + close.source.len - name_token.source.ptr)});
                return cast;
            }
        }
        StringRef function_name = name_token.source.empty() ? name_token.text : name_token.source;
        bool mysql_space = false;
        if constexpr (D == Dialect::MySQL) {
            // Retain the separation that makes these names ordinary UDF calls.
            if (tok_.peek().type == TokenType::TK_LPAREN &&
                (keyword(name_token, "JSON_ARRAYAGG") || keyword(name_token, "JSON_OBJECTAGG") ||
                 keyword(name_token, "TRIM") || keyword(name_token, "POSITION")))
                mysql_space = true;
        }
        bool qualified_function = false;
        if constexpr (D == Dialect::MySQL) {
            if (tok_.peek().type == TokenType::TK_DOT) {
                auto lookahead = tok_;
                lookahead.skip();
                const Token field = lookahead.next_token();
                if ((field.type == TokenType::TK_IDENTIFIER ||
                     (field.type >= TokenType::TK_SELECT && field.type <= TokenType::TK_RECURSIVE)) &&
                    lookahead.peek().type == TokenType::TK_LPAREN) {
                    function_name.len = static_cast<uint32_t>(field.source.ptr + field.source.len - function_name.ptr);
                    tok_ = lookahead;
                    qualified_function = true;
                }
            }
        }
        if constexpr (D == Dialect::PostgreSQL) {
            // Probe dotted names without consuming a column reference. Keep the
            // source spelling so quoted components and intervening comments survive.
            if (tok_.peek().type == TokenType::TK_DOT) {
                auto lookahead = tok_;
                StringRef span = function_name;
                while (lookahead.peek().type == TokenType::TK_DOT) {
                    lookahead.skip();
                    Token field = lookahead.next_token();
                    if (!pg_column_label(field)) break;
                    span.len = static_cast<uint32_t>(field.source.ptr + field.source.len - span.ptr);
                    if (lookahead.peek().type == TokenType::TK_LPAREN) {
                        tok_ = lookahead;
                        function_name = span;
                        qualified_function = true;
                        break;
                    }
                }
            }
        }
        // Check for function call: name(
        if (tok_.peek().type == TokenType::TK_LPAREN) {
            if constexpr (D == Dialect::PostgreSQL) {
                // These SQL productions use ordinary comma-separated operands.
                const bool special_list = !qualified_function &&
                    (keyword(name_token, "COALESCE") || keyword(name_token, "NULLIF") ||
                     keyword(name_token, "GREATEST") || keyword(name_token, "LEAST") ||
                     keyword(name_token, "GROUPING") || keyword(name_token, "SUBSTRING"));
                if (!pg_type_function_name(name_token) && !special_list) return syntax_error();
                // COALESCE, NULLIF, GREATEST, LEAST and GROUPING take a plain,
                // nonempty expression list (NULLIF exactly two): no `*`,
                // DISTINCT, ORDER BY, named or VARIADIC arguments, and no
                // window or filter clause.
                if (special_list && !keyword(name_token, "SUBSTRING")) {
                    tok_.skip();  // consume (
                    const StringRef canonical = canonical_function_name(function_name, false);
                    AstNode* func = canonical.empty() ? nullptr :
                        make_node(arena_, NodeType::NODE_FUNCTION_CALL, canonical);
                    if (!func) return syntax_error();
                    std::size_t count = 0;
                    ChildList func_children(func);
                    while (true) {
                        AstNode* arg = parse_complete();
                        if (!arg || arg->type == NodeType::NODE_ASTERISK) return syntax_error();
                        func_children.add(arg);
                        ++count;
                        if (tok_.peek().type != TokenType::TK_COMMA) break;
                        tok_.skip();
                    }
                    if (tok_.peek().type != TokenType::TK_RPAREN ||
                        (keyword(name_token, "NULLIF") && count != 2)) return syntax_error();
                    const Token close = tok_.next_token();
                    func->set_source(StringRef{function_name.ptr,
                        static_cast<uint32_t>(close.source.ptr + close.source.len - function_name.ptr)});
                    return func;
                }
            }
            tok_.skip();  // consume (
            const StringRef function_source = function_name;
            function_name = canonical_function_name(function_source, qualified_function);
            if (function_name.empty()) return syntax_error();
            AstNode* func = make_node(arena_, NodeType::NODE_FUNCTION_CALL, function_name,
                qualified_function ? FLAG_FUNCTION_QUALIFIED : (mysql_space ? FLAG_FUNCTION_MYSQL_SPACE : 0));
            if (!func) return syntax_error();
            // Aggregate modifiers precede a nonempty expression list.
            if constexpr (D == Dialect::PostgreSQL) {
                Token modifier = tok_.peek();
                if (modifier.type == TokenType::TK_DISTINCT || modifier.type == TokenType::TK_ALL) {
                    func->flags |= modifier.type == TokenType::TK_DISTINCT
                        ? FLAG_FUNCTION_DISTINCT : FLAG_FUNCTION_ALL;
                    tok_.skip();
                    if (tok_.peek().type == TokenType::TK_RPAREN || tok_.peek().type == TokenType::TK_ASTERISK)
                        return syntax_error();
                }
            }
            if constexpr (D == Dialect::MySQL) {
                if (allow_mysql_expanded_distinct_ && tok_.peek().type == TokenType::TK_DISTINCT &&
                    !qualified_function && name_token.source.ptr == name_token.text.ptr &&
                    (keyword(name_token, "COUNT") || keyword(name_token, "SUM") ||
                     keyword(name_token, "AVG") || keyword(name_token, "MIN") || keyword(name_token, "MAX"))) {
                    tok_.skip();
                    func->flags |= FLAG_FUNCTION_DISTINCT;
                    if (tok_.peek().type == TokenType::TK_RPAREN || tok_.peek().type == TokenType::TK_ASTERISK)
                        return syntax_error();
                }
            }
            // Parse argument list
            if (tok_.peek().type != TokenType::TK_RPAREN) {
                ChildList func_children(func);
                while (true) {
                    const bool saved_operand_error = operand_error_;
                    // `f(*)`, not for COALESCE and the other special lists.
                    if (tok_.peek().type == TokenType::TK_ASTERISK &&
                        (D == Dialect::MySQL || pg_type_function_name(name_token) || qualified_function))
                        allow_star();
                    AstNode* arg = parse_argument(D == Dialect::PostgreSQL);
                    if (!arg && D == Dialect::MySQL && allow_mysql_count_distinct_ &&
                        !(func->flags & FLAG_FUNCTION_DISTINCT) &&
                        func->first_child == nullptr && tok_.peek().type == TokenType::TK_DISTINCT &&
                        !qualified_function && keyword(name_token, "COUNT") &&
                        name_token.source.ptr == name_token.text.ptr) {
                        operand_error_ = saved_operand_error;
                        tok_.skip();
                        func->flags |= FLAG_FUNCTION_DISTINCT;
                        if (tok_.peek().type == TokenType::TK_RPAREN ||
                            tok_.peek().type == TokenType::TK_ASTERISK)
                            return syntax_error();
                        arg = parse_complete();
                        if (!arg) return syntax_error();
                        bool direct_source = false;
                        if (arg->type == NodeType::NODE_IDENTIFIER || arg->type == NodeType::NODE_COLUMN_REF)
                            direct_source = !arg->first_child;
                        else if (arg->type == NodeType::NODE_QUALIFIED_NAME && arg->first_child != nullptr) {
                            direct_source = true;
                            for (auto* child = arg->first_child; child; child = child->next_sibling) {
                                if (child->type != NodeType::NODE_IDENTIFIER || child->first_child) {
                                    direct_source = false;
                                    break;
                                }
                            }
                        }
                        if (!direct_source) return syntax_error();
                        if (tok_.peek().type == TokenType::TK_COMMA) return syntax_error();
                        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                    }
                    if (!arg) return syntax_error();
                    if constexpr (D == Dialect::PostgreSQL) {
                        if (arg->type == NodeType::NODE_PG_VARIADIC_ARGUMENT &&
                            ((func->flags & (FLAG_FUNCTION_DISTINCT | FLAG_FUNCTION_ALL)) ||
                             !pg_type_function_name(name_token))) return syntax_error();
                    }
                    if (arg) func_children.add(arg);
                    if constexpr (D == Dialect::PostgreSQL) {
                        if (arg && arg->type == NodeType::NODE_ASTERISK &&
                            (func->first_child != arg || tok_.peek().type != TokenType::TK_RPAREN))
                            return syntax_error();
                    }
                    if (tok_.peek().type == TokenType::TK_COMMA) {
                        tok_.skip();
                    } else {
                        break;
                    }
                }
            }
            if constexpr (D == Dialect::MySQL) {
                if (allow_mysql_expanded_distinct_ && (func->flags & FLAG_FUNCTION_DISTINCT) &&
                    !keyword(name_token, "COUNT") && func->first_child && func->first_child->next_sibling)
                    return syntax_error();
            }
            if constexpr (D == Dialect::PostgreSQL) {
                if (tok_.peek().type == TokenType::TK_ORDER) {
                    AstNode* order = parse_aggregate_order();
                    if (!order) return nullptr;
                    func->add_child(order);
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            }
            if (tok_.peek().type == TokenType::TK_RPAREN) {
                Token close = tok_.next_token();
                func->set_source(StringRef{function_source.ptr,
                    static_cast<uint32_t>(close.source.ptr + close.source.len - function_source.ptr)});
            }
            if constexpr (D == Dialect::PostgreSQL) {
                // SUBSTRING(a, b) is a production of its own, not a function
                // application: it takes none of WITHIN GROUP, FILTER, a null
                // treatment or OVER. What follows is left to the caller.
                if (!qualified_function && keyword(name_token, "SUBSTRING")) return func;
                if (keyword(tok_.peek(), "WITHIN")) {
                    if (func->flags & FLAG_FUNCTION_DISTINCT) return syntax_error();
                    for (auto* child = func->first_child; child; child = child->next_sibling)
                        if (child->type == NodeType::NODE_AGGREGATE_ORDER_BY ||
                            child->type == NodeType::NODE_PG_VARIADIC_ARGUMENT) return syntax_error();
                    tok_.skip();
                    if (!keyword(tok_.peek(), "GROUP")) return syntax_error();
                    tok_.skip();
                    if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
                    tok_.skip();
                    if (tok_.peek().type != TokenType::TK_ORDER) return syntax_error();
                    AstNode* order = parse_aggregate_order();
                    if (!order || tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                    tok_.skip();
                    func->flags |= FLAG_FUNCTION_WITHIN_GROUP;
                    func->add_child(order);
                }
                if (keyword(tok_.peek(), "FILTER")) {
                    tok_.skip();
                    if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
                    tok_.skip();
                    if (tok_.peek().type != TokenType::TK_WHERE) return syntax_error();
                    tok_.skip();
                    AstNode* predicate = parse_complete();
                    if (!predicate || tok_.peek().type != TokenType::TK_RPAREN)
                        return syntax_error();
                    tok_.skip();
                    AstNode* filter = make_node(arena_, NodeType::NODE_AGGREGATE_FILTER);
                    if (!filter) return syntax_error();
                    filter->add_child(func);
                    filter->add_child(predicate);
                    func = filter;
                }
                // { IGNORE | RESPECT } NULLS (PostgreSQL 19), before OVER. The
                // server decides with the same lookahead: NULLS followed by
                // FIRST or LAST belongs to a sort order, and IGNORE or RESPECT
                // is then a name for the caller (an operator class after an
                // index key, `f(a) ignore NULLS FIRST`), as it is when no
                // NULLS follows.
                const bool ignore_nulls = keyword(tok_.peek(), "IGNORE");
                bool null_treatment = false;
                if (ignore_nulls || keyword(tok_.peek(), "RESPECT")) {
                    auto lookahead = tok_;
                    lookahead.skip();
                    if (keyword(lookahead.peek(), "NULLS")) {
                        lookahead.skip();
                        null_treatment = !keyword(lookahead.peek(), "FIRST") && !keyword(lookahead.peek(), "LAST");
                    }
                }
                if (null_treatment) {
                    tok_.skip();
                    tok_.skip();
                    AstNode* treatment = make_node(arena_, NodeType::NODE_PG_NULL_TREATMENT,
                        ignore_nulls ? StringRef{"IGNORE NULLS", 12} : StringRef{"RESPECT NULLS", 13});
                    if (!treatment) return syntax_error();
                    treatment->add_child(func);
                    func = treatment;
                }
            }
            // Check for OVER clause (window function)
            if (tok_.peek().type == TokenType::TK_OVER) {
                return parse_window_function(func);
            }
            return func;
        }

        if constexpr (D == Dialect::PostgreSQL) {
            // A column reference starts with a ColId: no reserved or
            // type/function-name keyword, except the SQL value functions
            // spelled as bare keywords.
            if (!pg_column_name(name_token) && !pg_sql_value_function(name_token))
                return syntax_error();
        }
        // Check for qualified name: table.column
        if (tok_.peek().type == TokenType::TK_DOT) {
            tok_.skip();  // consume dot
            Token col = tok_.next_token();
            if constexpr (D == Dialect::PostgreSQL) {
                if (!pg_column_label(col) && col.type != TokenType::TK_ASTERISK) return syntax_error();
            } else {
                if (!(col.type == TokenType::TK_IDENTIFIER || col.type == TokenType::TK_ASTERISK ||
                      (col.type >= TokenType::TK_SELECT && col.type <= TokenType::TK_RECURSIVE)))
                    return syntax_error();
            }
            AstNode* qname = make_node(arena_, NodeType::NODE_QUALIFIED_NAME);
            AstNode* schema_node = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, name_token);
            AstNode* col_node = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, col);
            if (!qname || !schema_node || !col_node) return syntax_error();
            if (schema_node && token_was_delimited_(name_token))
                schema_node->flags |= FLAG_IDENT_DELIMITED;
            if (col_node && token_was_delimited_(col))
                col_node->flags |= FLAG_IDENT_DELIMITED;
            qname->add_child(schema_node);
            qname->add_child(col_node);
            if constexpr (D == Dialect::MySQL) {
                // MySQL simple_ident permits column, table.column and db.table.column.
                if (tok_.peek().type == TokenType::TK_DOT) {
                    tok_.skip();
                    Token field = tok_.next_token();
                    if (col.type == TokenType::TK_ASTERISK ||
                        !(field.type == TokenType::TK_IDENTIFIER || field.type == TokenType::TK_ASTERISK ||
                          (field.type >= TokenType::TK_SELECT && field.type <= TokenType::TK_RECURSIVE)))
                        return syntax_error();
                    auto* field_node = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, field,
                        token_was_delimited_(field) ? FLAG_IDENT_DELIMITED : 0);
                    if (!field_node) return syntax_error();
                    qname->add_child(field_node);
                }
                return parse_mysql_json_extract(qname);
            }
            return qname;
        }

        AstNode* col_ref = make_node_from_token(arena_, NodeType::NODE_COLUMN_REF, name_token);
        if (col_ref && token_was_delimited_(name_token))
            col_ref->flags |= FLAG_IDENT_DELIMITED;
        if constexpr (D == Dialect::MySQL) return parse_mysql_json_extract(col_ref);
        return col_ref;
    }

    // CURRENT_DATE, USER and the other keyword-spelled SQL value functions.
    static bool pg_sql_value_function(const Token& token) {
        if (token.source.ptr != token.text.ptr) return false;
        static constexpr const char* names[] = {
            "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME",
            "CURRENT_TIMESTAMP", "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "SESSION_USER",
            "SYSTEM_USER", "USER"};
        for (const char* name : names)
            if (keyword(token, name)) return true;
        return false;
    }

    AstNode* parse_mysql_charset_literal() {
        const Token introducer = tok_.next_token();
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_CHARSET_LITERAL, introducer.source);
        if (!node) return syntax_error();
        Token value = tok_.peek();
        const bool text = value.type == TokenType::TK_STRING;
        // Unlike quoted X'/B' forms, numeric introducers use lowercase x/b.
        if (value.source.len >= 2 && value.source.ptr[0] == '0' &&
            (value.source.ptr[1] == 'X' || value.source.ptr[1] == 'B')) return syntax_error();
        if (!text && value.type != TokenType::TK_HEX_LITERAL && value.type != TokenType::TK_BIT_LITERAL)
            return syntax_error();
        ChildList node_children(node);
        do {
            tok_.skip();
            auto kind = text ? NodeType::NODE_LITERAL_STRING : value.type == TokenType::TK_HEX_LITERAL ?
                NodeType::NODE_LITERAL_HEX : NodeType::NODE_LITERAL_BIT;
            auto* literal = make_node_from_token(arena_, kind, value);
            if (!literal) return syntax_error();
            node_children.add(literal);
            value = tok_.peek();
        } while (text && value.type == TokenType::TK_STRING);
        return node;
    }

    AstNode* parse_mysql_conversion(bool convert) {
        tok_.skip(); // (
        auto* value = parse_complete();
        if (!value || !mysql_value_expression(value)) return syntax_error();
        const bool using_charset = convert && tok_.peek().type == TokenType::TK_USING;
        StringRef type;
        if (using_charset) {
            tok_.skip();
            Token name = tok_.next_token();
            if (mysql_charset_introducer(name) ||
                (!mysql_identifier_token(name) && name.type != TokenType::TK_STRING && !keyword(name, "BINARY")))
                return syntax_error();
            type = name.source;
        } else {
            if (tok_.peek().type != (convert ? TokenType::TK_COMMA : TokenType::TK_AS)) return syntax_error();
            tok_.skip();
            type = MySQLCastTypeParser(tok_).parse();
        }
        if (type.empty() || tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        if (!convert) return make_cast(value, type);
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_CONVERT, {}, using_charset ? 1 : 0);
        auto* metadata = make_node(arena_, NodeType::NODE_TYPE_NAME, type);
        if (!node || !metadata) return syntax_error();
        node->add_child(value); node->add_child(metadata);
        return node;
    }

    AstNode* parse_mysql_json_value() {
        tok_.skip(); // (
        auto* document = parse_complete();
        if (!document || !mysql_value_expression(document) || tok_.peek().type != TokenType::TK_COMMA)
            return syntax_error();
        tok_.skip();
        auto* path = mysql_json_literal(tok_, arena_, false);
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_JSON_VALUE);
        if (!path || !node) return syntax_error();
        node->add_child(document);
        node->add_child(path);
        if (keyword(tok_.peek(), "RETURNING")) {
            tok_.skip();
            const Token first = tok_.peek();
            bool supported = false;
            for (auto type : {"FLOAT", "DOUBLE", "DECIMAL", "DEC", "SIGNED", "UNSIGNED", "DATE",
                              "TIME", "DATETIME", "YEAR", "CHAR", "CHARACTER", "JSON"})
                if (keyword(first, type)) { supported = true; break; }
            if (!supported) return syntax_error();
            StringRef type = MySQLCastTypeParser(tok_).parse();
            auto* type_node = type.empty() ? nullptr : make_node(arena_, NodeType::NODE_TYPE_NAME, type);
            if (!type_node) return syntax_error();
            node->add_child(type_node);
        }
        unsigned previous = 0;
        while (keyword(tok_.peek(), "NULL") || keyword(tok_.peek(), "ERROR") || keyword(tok_.peek(), "DEFAULT")) {
            const Token response = tok_.next_token();
            AstNode* value = nullptr;
            if (keyword(response, "DEFAULT")) {
                value = mysql_json_literal(tok_, arena_, true);
                if (!value) return syntax_error();
            }
            if (tok_.peek().type != TokenType::TK_ON) return syntax_error();
            tok_.skip();
            const Token target = tok_.next_token();
            const unsigned order = keyword(target, "EMPTY") ? 1 : keyword(target, "ERROR") ? 2 : 0;
            if (order <= previous) return syntax_error();
            previous = order;
            StringRef phrase = keyword(response, "NULL") ? (order == 1 ? StringRef{"NULL ON EMPTY", 13} : StringRef{"NULL ON ERROR", 13}) :
                keyword(response, "ERROR") ? (order == 1 ? StringRef{"ERROR ON EMPTY", 14} : StringRef{"ERROR ON ERROR", 14}) :
                (order == 1 ? StringRef{"DEFAULT ON EMPTY", 16} : StringRef{"DEFAULT ON ERROR", 16});
            auto* clause = make_node(arena_, NodeType::NODE_MYSQL_JSON_TABLE_RESPONSE, phrase);
            if (!clause) return syntax_error();
            if (value) clause->add_child(value);
            node->add_child(clause);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return node;
    }

    AstNode* parse_mysql_char(const Token& name) {
        tok_.skip(); // (
        auto* node = make_node(arena_, NodeType::NODE_FUNCTION_CALL, canonical_function_name(name.source, false));
        if (!node || node->value().empty()) return syntax_error();
        ChildList children(node);
        do {
            AstNode* arg = parse_complete();
            if (!arg || !mysql_value_expression(arg)) return syntax_error();
            children.add(arg);
            if (tok_.peek().type != TokenType::TK_COMMA) break;
            tok_.skip();
        } while (true);
        if (tok_.peek().type == TokenType::TK_USING) {
            tok_.skip();
            Token charset = tok_.next_token();
            if (charset.type != TokenType::TK_STRING && !mysql_identifier_token(charset) && !keyword(charset, "BINARY")) return syntax_error();
            node->type = NodeType::NODE_MYSQL_CHAR_USING;
            node->set_value(charset.source);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        const Token close = tok_.next_token();
        node->set_source({name.source.ptr, static_cast<uint32_t>(close.source.ptr + close.source.len - name.source.ptr)});
        return node;
    }

    AstNode* parse_mysql_extract() {
        tok_.skip(); // (
        Token unit = tok_.next_token();
        static constexpr std::string_view units[] = {
            "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MICROSECOND",
            "YEAR_MONTH", "DAY_HOUR", "DAY_MINUTE", "DAY_SECOND", "DAY_MICROSECOND",
            "HOUR_MINUTE", "HOUR_SECOND", "HOUR_MICROSECOND", "MINUTE_SECOND",
            "MINUTE_MICROSECOND", "SECOND_MICROSECOND"
        };
        bool valid = false;
        for (auto name : units) if (keyword(unit, name)) { valid = true; break; }
        if (!valid || tok_.peek().type != TokenType::TK_FROM) return syntax_error();
        tok_.skip();
        auto* value = parse_complete();
        if (!value || !mysql_value_expression(value) || tok_.peek().type != TokenType::TK_RPAREN)
            return syntax_error();
        tok_.skip();
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_EXTRACT, unit.source);
        if (!node) return syntax_error();
        node->add_child(value);
        return node;
    }

    AstNode* parse_mysql_substring(const Token& name) {
        tok_.skip(); // (
        auto* source = parse_complete();
        if (!source || !mysql_value_expression(source)) return syntax_error();
        const bool comma = tok_.peek().type == TokenType::TK_COMMA;
        if (!comma && tok_.peek().type != TokenType::TK_FROM) return syntax_error();
        tok_.skip();
        auto* position = parse_complete();
        if (!position || !mysql_value_expression(position)) return syntax_error();
        auto* node = make_node(arena_, comma ? NodeType::NODE_FUNCTION_CALL : NodeType::NODE_MYSQL_SUBSTRING,
                               name.source);
        if (!node) return syntax_error();
        node->add_child(source); node->add_child(position);
        if (tok_.peek().type == (comma ? TokenType::TK_COMMA : TokenType::TK_FOR)) {
            tok_.skip();
            auto* length = parse_complete();
            if (!length || !mysql_value_expression(length)) return syntax_error();
            node->add_child(length);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return node;
    }

    AstNode* parse_mysql_match() {
        const bool grouped = tok_.peek().type == TokenType::TK_LPAREN;
        if (grouped) tok_.skip();
        auto* columns = make_node(arena_, NodeType::NODE_MYSQL_MATCH_COLUMNS);
        if (!columns) return syntax_error();
        ChildList columns_children(columns);
        do {
            Token name = tok_.next_token();
            if (!mysql_identifier_token(name)) return syntax_error();
            auto* column = make_node_from_token(arena_, NodeType::NODE_COLUMN_REF, name,
                token_was_delimited_(name) ? FLAG_IDENT_DELIMITED : 0);
            if (!column) return syntax_error();
            if (tok_.peek().type == TokenType::TK_DOT) {
                auto* qualified = make_node(arena_, NodeType::NODE_QUALIFIED_NAME);
                if (!qualified) return syntax_error();
                qualified->add_child(column);
                unsigned parts = 1;
                ChildList qualified_children(qualified);
                do {
                    tok_.skip();
                    Token part = tok_.next_token();
                    if (++parts > 3 || !mysql_identifier_word(part)) return syntax_error();
                    auto* item = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, part,
                        token_was_delimited_(part) ? FLAG_IDENT_DELIMITED : 0);
                    if (!item) return syntax_error();
                    qualified_children.add(item);
                } while (tok_.peek().type == TokenType::TK_DOT);
                column = qualified;
            }
            columns_children.add(column);
            if (tok_.peek().type != TokenType::TK_COMMA) break;
            tok_.skip();
        } while (true);
        if (grouped) {
            if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            tok_.skip();
        }
        if (!keyword(tok_.peek(), "AGAINST")) return syntax_error();
        tok_.skip();
        if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
        tok_.skip();
        // MySQL bit_expr stops before IN, comparisons and boolean operators.
        // Parenthesized expressions still admit those operators internally.
        auto* search = parse_complete(Precedence::COMPARISON);
        if (!search || !mysql_value_expression(search) || !restricted_scalar(search)) return syntax_error();
        StringRef mode;
        bool boolean = false;
        auto take = [&](std::string_view word) {
            if (!keyword(tok_.peek(), word)) return false;
            tok_.skip(); return true;
        };
        if (take("IN")) {
            if (take("BOOLEAN")) {
                boolean = true;
                mode = {"IN BOOLEAN MODE", 15};
            } else {
                if (!take("NATURAL") || !take("LANGUAGE")) return syntax_error();
                mode = {"IN NATURAL LANGUAGE MODE", 24};
            }
            if (!take("MODE")) return syntax_error();
        }
        if (!boolean && take("WITH")) {
            if (!take("QUERY") || !take("EXPANSION")) return syntax_error();
            mode = mode.empty() ? StringRef{"WITH QUERY EXPANSION", 20} :
                                  StringRef{"IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION", 45};
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_MATCH, mode);
        if (!node) return syntax_error();
        node->add_child(columns); node->add_child(search);
        return node;
    }

    AstNode* parse_mysql_group_concat() {
        tok_.skip(); // (
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_GROUP_CONCAT, {"GROUP_CONCAT", 12});
        if (!node) return syntax_error();
        if (tok_.peek().type == TokenType::TK_DISTINCT) {
            tok_.skip();
            node->flags |= FLAG_FUNCTION_DISTINCT;
        }
        ChildList node_children(node);
        do {
            auto* arg = parse_complete();
            if (!arg || arg->type == NodeType::NODE_ASTERISK) return syntax_error();
            if (arg->type == NodeType::NODE_QUALIFIED_NAME) {
                for (auto* part = arg->first_child; part; part = part->next_sibling)
                    if (!(part->flags & FLAG_IDENT_DELIMITED) && part->value().equals_ci("*", 1))
                        return syntax_error();
            }
            node_children.add(arg);
            if (tok_.peek().type != TokenType::TK_COMMA) break;
            tok_.skip();
        } while (true);
        if (tok_.peek().type == TokenType::TK_ORDER) {
            auto* order = parse_aggregate_order();
            if (!order) return syntax_error();
            node->add_child(order);
        }
        if (keyword(tok_.peek(), "SEPARATOR")) {
            tok_.skip();
            const Token text = tok_.next_token();
            NodeType literal_type;
            if (text.type == TokenType::TK_STRING) literal_type = NodeType::NODE_LITERAL_STRING;
            else if (text.type == TokenType::TK_HEX_LITERAL) literal_type = NodeType::NODE_LITERAL_HEX;
            else if (text.type == TokenType::TK_BIT_LITERAL) literal_type = NodeType::NODE_LITERAL_BIT;
            else return syntax_error();
            auto* separator = make_node(arena_, NodeType::NODE_MYSQL_SEPARATOR);
            auto* literal = make_node_from_token(arena_, literal_type, text);
            if (!separator || !literal) return syntax_error();
            separator->add_child(literal);
            node->add_child(separator);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return tok_.peek().type == TokenType::TK_OVER ? parse_window_function(node) : node;
    }

    AstNode* parse_mysql_json_aggregate(const Token& name) {
        tok_.skip(); // (
        const bool array = keyword(name, "JSON_ARRAYAGG");
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_JSON_AGGREGATE, name.source);
        if (!node) return syntax_error();
        // MySQL in_sum_expr permits ALL independently before each operand.
        ChildList node_children(node);
        for (unsigned i = 0; i < (array ? 1u : 2u); ++i) {
            if (i) {
                if (tok_.peek().type != TokenType::TK_COMMA) return syntax_error();
                tok_.skip();
            }
            const bool all = tok_.peek().type == TokenType::TK_ALL;
            if (all) tok_.skip();
            auto* value = parse_complete();
            if (!value || !mysql_value_expression(value)) return syntax_error();
            if (all) {
                auto* argument = make_node(arena_, NodeType::NODE_MYSQL_JSON_AGG_ARGUMENT, {}, 1);
                if (!argument) return syntax_error();
                argument->add_child(value);
                value = argument;
            }
            node_children.add(value);
        }
        // MySQL 9.7 adds the null clause to JSON_ARRAYAGG only.
        if (array && (keyword(tok_.peek(), "NULL") || keyword(tok_.peek(), "ABSENT"))) {
            node->flags = keyword(tok_.peek(), "NULL") ? 1 : 2;
            tok_.skip();
            if (!keyword(tok_.peek(), "ON")) return syntax_error();
            tok_.skip();
            if (!keyword(tok_.peek(), "NULL")) return syntax_error();
            tok_.skip();
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return tok_.peek().type == TokenType::TK_OVER ? parse_window_function(node) : node;
    }

    AstNode* parse_mysql_json_extract(AstNode* column) {
        if (tok_.peek().type != TokenType::TK_MYSQL_JSON_ARROW) return column;
        Token op = tok_.next_token();
        if (!column || tok_.peek().type != TokenType::TK_STRING) return syntax_error();
        if (column->type == NodeType::NODE_QUALIFIED_NAME) {
            for (auto* part = column->first_child; part; part = part->next_sibling)
                if (!(part->flags & FLAG_IDENT_DELIMITED) && part->value().equals_ci("*", 1)) return syntax_error();
        }
        Token path = tok_.next_token();
        AstNode* node = make_node(arena_, NodeType::NODE_MYSQL_JSON_EXTRACT, op.text);
        AstNode* literal = make_node_from_token(arena_, NodeType::NODE_LITERAL_STRING, path);
        if (!node || !literal) return syntax_error();
        node->add_child(column);
        node->add_child(literal);
        return node;
    }

    // True iff `t` is a TK_IDENTIFIER token whose source bytes were
    // surrounded by backticks (MySQL) or double quotes (PostgreSQL).
    // Uses lookback against the tokenizer's input buffer so the check is
    // safe even when t.text starts at the very beginning of input.
    // A delimited identifier's text is not its source: `name`, "name" and
    // PostgreSQL U&"name".
    static bool token_was_delimited_(const Token& t) {
        return t.type == TokenType::TK_IDENTIFIER && t.text.ptr && t.source.ptr != t.text.ptr;
    }

    // Infix precedence for a token type.
    // Returns NONE if not an infix operator (stops the Pratt loop).
    static Precedence infix_precedence(TokenType type) {
        if constexpr (D == Dialect::PostgreSQL) {
            switch (type) {
                case TokenType::TK_PG_OPERATOR: return Precedence::PG_OPERATOR;
                case TokenType::TK_CARET: return Precedence::EXPONENT;
                case TokenType::TK_COLLATE: return Precedence::COLLATION;
                case TokenType::TK_IS: return Precedence::PG_IS;
                case TokenType::TK_EQUAL: case TokenType::TK_NOT_EQUAL:
                case TokenType::TK_LESS: case TokenType::TK_GREATER:
                case TokenType::TK_LESS_EQUAL: case TokenType::TK_GREATER_EQUAL:
                    return Precedence::PG_COMPARISON;
                case TokenType::TK_IN: case TokenType::TK_BETWEEN:
                case TokenType::TK_LIKE: case TokenType::TK_NOT:
                    return Precedence::PG_PREDICATE;
                default: break;
            }
        }
        if constexpr (D == Dialect::MySQL) {
            if (type == TokenType::TK_COLLATE) return Precedence::POSTFIX;
            if (type == TokenType::TK_MYSQL_NULL_SAFE_EQUAL) return Precedence::COMPARISON;
            if (type == TokenType::TK_MYSQL_LOGICAL_AND) return Precedence::AND;
        }
        switch (type) {
            case TokenType::TK_OR:             return Precedence::OR;
            case TokenType::TK_XOR:            return Precedence::XOR;
            case TokenType::TK_AND:            return Precedence::AND;
            case TokenType::TK_NOT:            return Precedence::COMPARISON; // NOT IN/BETWEEN/LIKE
            case TokenType::TK_EQUAL:
            case TokenType::TK_NOT_EQUAL:
            case TokenType::TK_LESS:
            case TokenType::TK_GREATER:
            case TokenType::TK_LESS_EQUAL:
            case TokenType::TK_GREATER_EQUAL:
            case TokenType::TK_REGEXP:
            case TokenType::TK_SOUNDS:
            case TokenType::TK_MEMBER:
            case TokenType::TK_LIKE:           return Precedence::COMPARISON;
            case TokenType::TK_IS:             return Precedence::COMPARISON;
            case TokenType::TK_IN:             return Precedence::COMPARISON;
            case TokenType::TK_BETWEEN:        return Precedence::COMPARISON;
            case TokenType::TK_PIPE:           return Precedence::BIT_OR;
            case TokenType::TK_CARET:          return Precedence::BIT_XOR;
            case TokenType::TK_AMPERSAND:      return Precedence::BIT_AND;
            case TokenType::TK_SHIFT_LEFT:
            case TokenType::TK_SHIFT_RIGHT:    return Precedence::SHIFT;
            case TokenType::TK_PLUS:
            case TokenType::TK_MINUS:          return Precedence::ADDITION;
            case TokenType::TK_ASTERISK:
            case TokenType::TK_SLASH:
            case TokenType::TK_PERCENT:
            case TokenType::TK_DIV:
            case TokenType::TK_MOD:            return Precedence::MULTIPLICATION;
            case TokenType::TK_DOUBLE_PIPE:    return Precedence::ADDITION; // string concat
            default:                           return Precedence::NONE;
        }
    }

    AstNode* parse_infix(AstNode* left, Precedence prec, Precedence left_precedence) {
        if constexpr (D == Dialect::PostgreSQL) {
            const Token next = tok_.peek();
            if (next.type == TokenType::TK_LIKE ||
                (next.type == TokenType::TK_IDENTIFIER && (keyword(next, "ILIKE") || keyword(next, "SIMILAR"))))
                return parse_pattern_predicate(left, false);
            if (next.type == TokenType::TK_NOT) {
                auto lookahead = tok_; lookahead.skip();
                if (keyword(lookahead.peek(), "LIKE") || keyword(lookahead.peek(), "ILIKE") ||
                    keyword(lookahead.peek(), "SIMILAR")) {
                    tok_.skip();
                    return parse_pattern_predicate(left, true);
                }
            }
            if (next.type == TokenType::TK_IDENTIFIER && keyword(next, "OPERATOR")) return parse_qualified_operator(left);
            // x ISNULL and x NOTNULL: IS NULL and IS NOT NULL.
            if (next.type == TokenType::TK_IDENTIFIER && (keyword(next, "ISNULL") || keyword(next, "NOTNULL"))) {
                if (left->type == NodeType::NODE_ASTERISK) return syntax_error();
                tok_.skip();
                AstNode* node = make_node(arena_, keyword(next, "ISNULL") ? NodeType::NODE_IS_NULL
                                                                          : NodeType::NODE_IS_NOT_NULL);
                if (!node) return syntax_error();
                node->add_child(left);
                return node;
            }
            if (next.type == TokenType::TK_IDENTIFIER && keyword(next, "AT")) {
                if (left->type == NodeType::NODE_ASTERISK) return syntax_error();
                tok_.skip();
                AstNode* node = make_node(arena_, NodeType::NODE_PG_TIME_ZONE);
                if (!node) return syntax_error();
                node->add_child(left);
                if (keyword(tok_.peek(), "LOCAL")) {
                    tok_.skip();
                    node->flags = 1;
                } else {
                    if (!keyword(tok_.peek(), "TIME")) return syntax_error();
                    tok_.skip();
                    if (!keyword(tok_.peek(), "ZONE")) return syntax_error();
                    tok_.skip();
                    AstNode* zone = parse_complete(Precedence::TIME_ZONE);
                    if (!zone || zone->type == NodeType::NODE_ASTERISK) return syntax_error();
                    node->add_child(zone);
                }
                return node;
            }
        }
        Token op = tok_.next_token();

        switch (op.type) {
            case TokenType::TK_COLLATE: {
                if constexpr (D == Dialect::PostgreSQL) {
                    Token name = tok_.peek();
                    if (name.type != TokenType::TK_IDENTIFIER) return syntax_error();
                    tok_.skip();
                    StringRef span = name.source;
                    while (tok_.peek().type == TokenType::TK_DOT) {
                        tok_.skip();
                        Token field = tok_.peek();
                        if (field.type != TokenType::TK_IDENTIFIER) return syntax_error();
                        tok_.skip();
                        span.len = static_cast<uint32_t>(field.source.ptr + field.source.len - span.ptr);
                    }
                    AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP, StringRef{"COLLATE", 7}, FLAG_PG_OPERATOR);
                    if (!node) return syntax_error();
                    node->add_child(left);
                    node->add_child(make_node(arena_, NodeType::NODE_TYPE_NAME, span));
                    return node;
                }
                if constexpr (D == Dialect::MySQL) {
                    Token name = tok_.next_token();
                    if (mysql_charset_introducer(name) ||
                        (!mysql_identifier_token(name) && name.type != TokenType::TK_STRING) ||
                        !left || !mysql_value_expression(left)) return syntax_error();
                    auto* node = make_node(arena_, NodeType::NODE_MYSQL_COLLATE, name.source);
                    if (!node) return syntax_error();
                    node->add_child(left);
                    return node;
                }
                return nullptr;
            }
            case TokenType::TK_NOT: {
                // NOT IN / NOT BETWEEN / NOT LIKE / NOT REGEXP — compound negated infix
                Token actual_op = tok_.peek();
                if (actual_op.type == TokenType::TK_IN) {
                    tok_.skip();
                    AstNode* in_node = parse_in(left);
                    // Wrap in NOT
                    AstNode* not_node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(op));
                    if (!not_node) return syntax_error();
                    not_node->add_child(in_node);
                    return not_node;
                }
                if (actual_op.type == TokenType::TK_BETWEEN) {
                    tok_.skip();
                    AstNode* between_node = parse_between(left);
                    AstNode* not_node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(op));
                    if (!not_node) return syntax_error();
                    not_node->add_child(between_node);
                    return not_node;
                }
                if (actual_op.type == TokenType::TK_LIKE ||
                    actual_op.type == TokenType::TK_REGEXP) {
                    tok_.skip();
                    bool simple_pattern = true;
                    auto* simple_operand = D == Dialect::MySQL && actual_op.type == TokenType::TK_LIKE
                        ? &simple_pattern : nullptr;
                    AstNode* right = D == Dialect::PostgreSQL && quantifier(tok_.peek())
                        ? parse_quantified_operand() : parse(prec, simple_operand);
                    if constexpr (D == Dialect::MySQL) {
                        if (actual_op.type == TokenType::TK_LIKE && keyword(tok_.peek(), "ESCAPE")) {
                            if (!simple_pattern || left_precedence == Precedence::COMPARISON)
                                return syntax_error();
                            return parse_mysql_like_escape(left, right, true);
                        }
                    }
                    AstNode* like_node = make_node(arena_, NodeType::NODE_BINARY_OP, canonical_keyword(actual_op));
                    if (!like_node) return syntax_error();
                    like_node->add_child(left);
                    if (right) like_node->add_child(right);
                    AstNode* not_node = make_node(arena_, NodeType::NODE_UNARY_OP, canonical_keyword(op));
                    if (!not_node) return syntax_error();
                    not_node->add_child(like_node);
                    return not_node;
                }
                // Standalone NOT is incomplete in an operand-checked context.
                return require_complete_operands_ ? nullptr : left;
            }
            case TokenType::TK_IS: {
                // IS [NOT] NULL
                bool is_not = false;
                if (tok_.peek().type == TokenType::TK_NOT) {
                    is_not = true;
                    tok_.skip();
                }
                if constexpr (D == Dialect::PostgreSQL) {
                    if (keyword(tok_.peek(), "JSON")) return parse_json_predicate(left, op);
                    if (tok_.peek().type == TokenType::TK_DISTINCT) {
                        if (left->type == NodeType::NODE_ASTERISK) return syntax_error();
                        tok_.skip();
                        if (tok_.peek().type != TokenType::TK_FROM) return syntax_error();
                        tok_.skip();
                        AstNode* right = parse_complete(prec);
                        if (!right || right->type == NodeType::NODE_ASTERISK) return syntax_error();
                        AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP,
                            is_not ? StringRef{"IS NOT DISTINCT FROM", 20} : StringRef{"IS DISTINCT FROM", 16},
                            FLAG_PG_OPERATOR);
                        if (!node) return syntax_error();
                        node->add_child(left);
                        node->add_child(right);
                        return node;
                    }
                    if (const char* predicate = pg_is_predicate(is_not)) {
                        if (left->type == NodeType::NODE_ASTERISK) return syntax_error();
                        AstNode* node = make_node(arena_, NodeType::NODE_PG_IS_PREDICATE,
                            StringRef{predicate, static_cast<uint32_t>(std::strlen(predicate))});
                        if (!node) return syntax_error();
                        node->add_child(left);
                        return node;
                    }
                }
                if (tok_.peek().type == TokenType::TK_NULL) {
                    tok_.skip();
                    NodeType nt = is_not ? NodeType::NODE_IS_NOT_NULL : NodeType::NODE_IS_NULL;
                    AstNode* node = make_node(arena_, nt);
                    if (!node) return syntax_error();
                    node->add_child(left);
                    return node;
                }
                // IS TRUE / IS FALSE / IS NOT TRUE / IS NOT FALSE
                if (tok_.peek().type == TokenType::TK_TRUE || tok_.peek().type == TokenType::TK_FALSE) {
                    Token val = tok_.next_token();
                    AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP,
                        is_not ? StringRef{"IS NOT", 6} : StringRef{"IS", 2});
                    if (!node) return syntax_error();
                    node->add_child(left);
                    node->add_child(make_node(arena_, NodeType::NODE_LITERAL_INT, val.text));
                    return node;
                }
                return require_complete_operands_ ? nullptr : left;
            }
            case TokenType::TK_IN:
                return parse_in(left);
            case TokenType::TK_BETWEEN:
                return parse_between(left);
            case TokenType::TK_SOUNDS:
                return parse_sounds_like(left, op, prec);
            case TokenType::TK_MEMBER:
                return parse_member_of(left, op, prec);
            default: {
                // Standard binary operator
                // Keep PostgreSQL's generic-operator precedence/tokenization,
                // but allow its builtin concatenation through the evaluator.
                const bool pg_operator = D == Dialect::PostgreSQL &&
                    ((op.type == TokenType::TK_PG_OPERATOR && !op.text.equals_ci("||", 2)) ||
                     op.type == TokenType::TK_CARET);
                bool quantified = false;
                if constexpr (D == Dialect::MySQL)
                    quantified = mysql_comparison_operator(op.type) && quantifier(tok_.peek());
                else
                    quantified = quantifiable_operator(op.type) && quantifier(tok_.peek());
                bool simple_pattern = true;
                AstNode* right = quantified ? parse_quantified_operand()
                    : D == Dialect::PostgreSQL ? parse_complete(prec)
                    : parse(prec, op.type == TokenType::TK_LIKE ? &simple_pattern : nullptr);
                if (!right) {
                    if (quantified || D == Dialect::PostgreSQL) return syntax_error();
                    return require_complete_operands_ ? nullptr : left;
                }
                if constexpr (D == Dialect::MySQL) {
                    if (op.type == TokenType::TK_LIKE && !quantified && keyword(tok_.peek(), "ESCAPE")) {
                        // The comparison parser puts a preceding comparison
                        // on the left. Do not rewrite that into a parenthesized
                        // LIKE operand; MySQL can bind it differently.
                        if (!simple_pattern || left_precedence == Precedence::COMPARISON)
                            return syntax_error();
                        return parse_mysql_like_escape(left, right, false);
                    }
                }
                AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP, canonical_keyword(op),
                    pg_operator ? FLAG_PG_OPERATOR : 0);
                if (!node) return syntax_error();
                node->add_child(left);
                node->add_child(right);
                return node;
            }
        }
    }

    AstNode* parse_mysql_like_escape(AstNode* left, AstNode* pattern, bool negated) {
        tok_.skip();
        // MySQL's escape operand is a simple expression. A parenthesized
        // expression may contain arithmetic; a bare infix operator cannot
        // follow an escaped LIKE predicate.
        AstNode* escape = parse_complete(Precedence::COLLATION);
        const auto next = tok_.peek().type;
        if (!left || !pattern || pattern->type == NodeType::NODE_ASTERISK ||
            !escape || escape->type == NodeType::NODE_ASTERISK ||
            infix_precedence(next) > Precedence::COMPARISON)
            return syntax_error();
        // These predicates take a bit expression on the left. A LIKE
        // predicate qualifies only when parenthesized.
        switch (next) {
            case TokenType::TK_LIKE: case TokenType::TK_REGEXP:
            case TokenType::TK_BETWEEN: case TokenType::TK_IN:
            case TokenType::TK_SOUNDS: case TokenType::TK_MEMBER:
            case TokenType::TK_NOT:
                return syntax_error();
            default:
                break;
        }
        AstNode* node = make_node(arena_, NodeType::NODE_MYSQL_LIKE_ESCAPE,
            negated ? StringRef{"NOT LIKE", 8} : StringRef{"LIKE", 4});
        if (!node) return syntax_error();
        node->add_child(left);
        node->add_child(pattern);
        node->add_child(escape);
        return node;
    }

    // IN (value_list) or IN (subquery)
    AstNode* parse_in(AstNode* left) {
        AstNode* node = make_node(arena_, NodeType::NODE_IN_LIST);
        if (!node) return syntax_error();
        node->add_child(left);
        if constexpr (D == Dialect::PostgreSQL) {
            // IN ( query ) or IN ( expr [, ...] ): a nonempty list of complete
            // expressions in parentheses.
            if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
            tok_.skip();
            if (starts_query(tok_)) {
                AstNode* sq = parse_subquery_inner();
                if (!sq) return nullptr;
                node->add_child(sq);
                return node;
            }
            AstNode* tail = left;
            while (true) {
                AstNode* val = parse_complete();
                if (!val || val->type == NodeType::NODE_ASTERISK) return syntax_error();
                tail->next_sibling = val;
                tail = val;
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
            if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            tok_.skip();
            return node;
        }
        if (tok_.peek().type == TokenType::TK_LPAREN) {
            const auto open = tok_.next_token();
            if (starts_query(tok_)) {
                AstNode* sq = parse_subquery_inner();
                if (!sq) return nullptr;
                node->add_child(sq);
            } else {
                // Expression roots are single, unattached nodes. Keep the tail
                // locally so appending N IN-list values takes O(N), not O(N^2).
                AstNode* tail = left;
                bool complete = true;
                while (true) {
                    AstNode* val = parse();
                    if (val) {
                        tail->next_sibling = val;
                        tail = val;
                    } else complete = false;
                    if (tok_.peek().type == TokenType::TK_COMMA) {
                        tok_.skip();
                    } else {
                        break;
                    }
                }
                if (tok_.peek().type == TokenType::TK_RPAREN) {
                    tok_.skip();
                    // This node's source covers the parenthesized operand list.
                    if (complete)
                        node->set_source({open.source.ptr,
                            static_cast<uint32_t>(tok_.consumed_token_end() - open.source.ptr)});
                }
            }
        }
        return node;
    }

    AstNode* parse_sounds_like(AstNode* left, const Token& sounds, Precedence prec) {
        Token like = tok_.peek();
        StringRef op_text = sounds.text;
        if (like.type == TokenType::TK_LIKE) {
            tok_.skip();
            op_text = StringRef{sounds.text.ptr,
                static_cast<uint32_t>((like.text.ptr + like.text.len) - sounds.text.ptr)};
        }
        AstNode* right = parse(prec);
        AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP, op_text);
        if (!node) return syntax_error();
        node->add_child(left);
        if (right) node->add_child(right);
        return node;
    }

    AstNode* parse_member_of(AstNode* left, const Token& member, Precedence prec) {
        Token of = tok_.peek();
        StringRef op_text = member.text;
        if (of.type == TokenType::TK_OF) {
            tok_.skip();
            op_text = StringRef{member.text.ptr,
                static_cast<uint32_t>((of.text.ptr + of.text.len) - member.text.ptr)};
        }

        AstNode* right = nullptr;
        if (tok_.peek().type == TokenType::TK_LPAREN) {
            tok_.skip();
            AstNode* tuple = make_node(arena_, NodeType::NODE_TUPLE);
            if (tok_.peek().type != TokenType::TK_RPAREN) {
                ChildList tuple_children(tuple);
                while (true) {
                    AstNode* elem = parse();
                    if (elem) tuple_children.add(elem);
                    if (tok_.peek().type == TokenType::TK_COMMA) tok_.skip();
                    else break;
                }
            }
            if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
            right = tuple;
        } else {
            right = parse(prec);
        }

        AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP, op_text);
        if (!node) return syntax_error();
        node->add_child(left);
        if (right) node->add_child(right);
        return node;
    }

    static bool pg_is_distinct(const AstNode* node) {
        return node && node->type == NodeType::NODE_BINARY_OP &&
            (node->value().equals_ci("IS DISTINCT FROM", 16) || node->value().equals_ci("IS NOT DISTINCT FROM", 20));
    }

    // A [NOT] BETWEEN predicate, or a [NOT] LIKE / ILIKE / SIMILAR TO
    // predicate whose pattern is no quantified operand: grammar rules that end
    // in an expression.
    static bool pg_predicate_ends_in_operand(const AstNode* node) {
        if (node && node->type == NodeType::NODE_UNARY_OP && node->value().equals_ci("NOT", 3))
            node = node->first_child;
        if (!node) return false;
        if (node->type == NodeType::NODE_BETWEEN || node->type == NodeType::NODE_PG_BETWEEN) return true;
        if (node->type != NodeType::NODE_PG_PATTERN_PREDICATE &&
            !(node->type == NodeType::NODE_BINARY_OP && node->value().equals_ci("LIKE", 4))) return false;
        const AstNode* pattern = node->first_child ? node->first_child->next_sibling : nullptr;
        return pattern && pattern->type != NodeType::NODE_PG_QUANTIFIED_OPERAND;
    }

    // The keyword after IS [NOT] of a PostgreSQL predicate with one operand,
    // consumed; null when the next tokens are none of them. The value is the
    // predicate's canonical spelling.
    const char* pg_is_predicate(bool negated) {
        if (keyword(tok_.peek(), "UNKNOWN")) {
            tok_.skip(); return negated ? "IS NOT UNKNOWN" : "IS UNKNOWN";
        }
        if (keyword(tok_.peek(), "DOCUMENT")) {
            tok_.skip(); return negated ? "IS NOT DOCUMENT" : "IS DOCUMENT";
        }
        if (keyword(tok_.peek(), "NORMALIZED")) {
            tok_.skip(); return negated ? "IS NOT NORMALIZED" : "IS NORMALIZED";
        }
        // IS [NOT] { NFC | NFD | NFKC | NFKD } NORMALIZED
        static constexpr const char* forms[][3] = {
            {"NFC", "IS NFC NORMALIZED", "IS NOT NFC NORMALIZED"},
            {"NFD", "IS NFD NORMALIZED", "IS NOT NFD NORMALIZED"},
            {"NFKC", "IS NFKC NORMALIZED", "IS NOT NFKC NORMALIZED"},
            {"NFKD", "IS NFKD NORMALIZED", "IS NOT NFKD NORMALIZED"},
        };
        for (const auto& form : forms) {
            if (!keyword(tok_.peek(), form[0])) continue;
            auto lookahead = tok_; lookahead.skip();
            if (!keyword(lookahead.peek(), "NORMALIZED")) return nullptr;
            tok_.skip(); tok_.skip();
            return form[negated ? 2 : 1];
        }
        return nullptr;
    }

    // BETWEEN low AND high
    AstNode* parse_between(AstNode* left) {
        AstNode* node = make_node(arena_, NodeType::NODE_BETWEEN);
        if (!node) return syntax_error();
        if constexpr (D == Dialect::PostgreSQL) {
            // BETWEEN { SYMMETRIC | ASYMMETRIC }: a node of its own, the
            // keyword as its value.
            const bool symmetric = keyword(tok_.peek(), "SYMMETRIC");
            if (symmetric || keyword(tok_.peek(), "ASYMMETRIC")) {
                tok_.skip();
                node->type = NodeType::NODE_PG_BETWEEN;
                node->set_value(symmetric ? StringRef{"SYMMETRIC", 9} : StringRef{"ASYMMETRIC", 10});
            }
        }
        node->add_child(left);
        // x BETWEEN low AND high: both bounds and the AND are required.
        AstNode* low = nullptr;
        if constexpr (D == Dialect::PostgreSQL) {
            // The lower bound is a restricted expression (b_expr): it takes
            // comparisons and IS [NOT] DISTINCT FROM / DOCUMENT, but no NOT,
            // COLLATE, AT TIME ZONE or other predicate without parentheses.
            low = parse_json_xml_restricted();
            if (low && !restricted_scalar(low)) return syntax_error();
        } else {
            low = parse(Precedence::COMPARISON);
        }
        if (!low || tok_.peek().type != TokenType::TK_AND) return syntax_error();
        node->add_child(low);
        tok_.skip();
        AstNode* high = parse(Precedence::COMPARISON);
        if (!high) return syntax_error();
        node->add_child(high);
        return node;
    }

    AstNode* parse_pattern_predicate(AstNode* left, bool negated) {
        const AstNode* previous = left;
        if (previous && previous->type == NodeType::NODE_UNARY_OP && previous->value().equals_ci("NOT", 3))
            previous = previous->first_child;
        const bool previous_pattern = previous && (previous->type == NodeType::NODE_PG_PATTERN_PREDICATE ||
            (previous->type == NodeType::NODE_BINARY_OP && previous->value().equals_ci("LIKE", 4)));
        const AstNode* previous_operand = previous_pattern && previous->first_child ? previous->first_child->next_sibling : nullptr;
        if (!left || left->type == NodeType::NODE_ASTERISK ||
            (previous_pattern && (!previous_operand || previous_operand->type != NodeType::NODE_PG_QUANTIFIED_OPERAND)))
            return syntax_error();
        Token operation = tok_.next_token();
        const bool similar = keyword(operation, "SIMILAR");
        const bool insensitive = keyword(operation, "ILIKE");
        if (similar) {
            if (!keyword(tok_.peek(), "TO")) return syntax_error();
            tok_.skip();
        }
        const bool quantified = quantifier(tok_.peek());
        if (similar && quantified) return syntax_error();
        const bool previous_pattern_operand = pattern_operand_;
        pattern_operand_ = !quantified;
        AstNode* pattern = quantified ? parse_quantified_operand() : parse_complete(Precedence::PG_PREDICATE);
        pattern_operand_ = previous_pattern_operand;
        if (!pattern || pattern->type == NodeType::NODE_ASTERISK) return syntax_error();
        AstNode* escape = nullptr;
        if (keyword(tok_.peek(), "ESCAPE")) {
            if (quantified) return syntax_error();
            tok_.skip();
            escape = parse_complete(Precedence::PG_ESCAPE);
            if (!escape || escape->type == NodeType::NODE_ASTERISK) return syntax_error();
        }
        // Retain the established locally executable LIKE representation when no new syntax is present.
        // Negating the operator inside ANY/ALL differs from negating the whole
        // comparison. Keep quantified NOT LIKE in its explicit predicate node.
        if (!similar && !insensitive && !escape && !(negated && quantified)) {
            AstNode* node = make_node(arena_, NodeType::NODE_BINARY_OP, {"LIKE", 4});
            if (!node) return syntax_error();
            node->add_child(left); node->add_child(pattern);
            if (!negated) return node;
            AstNode* inverse = make_node(arena_, NodeType::NODE_UNARY_OP, {"NOT", 3});
            if (!inverse) return syntax_error();
            inverse->add_child(node);
            return inverse;
        }
        const char* spelling = similar ? (negated ? "NOT SIMILAR TO" : "SIMILAR TO") :
            insensitive ? (negated ? "NOT ILIKE" : "ILIKE") : (negated ? "NOT LIKE" : "LIKE");
        AstNode* node = make_node(arena_, NodeType::NODE_PG_PATTERN_PREDICATE,
            {spelling, static_cast<uint32_t>(std::strlen(spelling))});
        if (!node) return syntax_error();
        node->add_child(left); node->add_child(pattern); node->add_child(escape);
        return node;
    }

    AstNode* parse_json_predicate(AstNode* left, const Token& start) {
        if (!left || left->type == NodeType::NODE_ASTERISK)
            return syntax_error();
        Token last = tok_.next_token(); // JSON
        if (keyword(tok_.peek(), "VALUE") || keyword(tok_.peek(), "ARRAY") ||
            keyword(tok_.peek(), "OBJECT") || keyword(tok_.peek(), "SCALAR")) last = tok_.next_token();
        if (keyword(tok_.peek(), "WITH") || keyword(tok_.peek(), "WITHOUT")) {
            tok_.skip();
            if (!keyword(tok_.peek(), "UNIQUE")) return syntax_error();
            last = tok_.next_token();
            if (keyword(tok_.peek(), "KEYS")) last = tok_.next_token();
        }
        StringRef spelling{start.source.ptr,
            static_cast<uint32_t>(last.source.ptr + last.source.len - start.source.ptr)};
        AstNode* node = make_node(arena_, NodeType::NODE_PG_JSON_PREDICATE, spelling);
        if (!node) return syntax_error();
        node->add_child(left);
        return node;
    }

    static bool restricted_scalar(const AstNode* root) {
        return root && walk_subtree(root, [](const AstNode* expression, const AstNode*) {
            if (expression->type == NodeType::NODE_ASTERISK) return WalkStep::Stop;
            // PostgreSQL: a quantified comparison (`= ANY (...)`) is no restricted expression.
            if (D == Dialect::PostgreSQL && expression->type == NodeType::NODE_PG_QUANTIFIED_OPERAND)
                return WalkStep::Stop;
            if (expression->type == NodeType::NODE_UNARY_OP && expression->value().equals_ci("NOT", 3)) return WalkStep::Stop;
            return expression->type == NodeType::NODE_UNARY_OP || expression->type == NodeType::NODE_BINARY_OP
                ? WalkStep::Into : WalkStep::Over;
        });
    }

    AstNode* parse_position() {
        tok_.skip(); // (
        AstNode* needle = D == Dialect::MySQL ? parse_complete(Precedence::COMPARISON) : parse_json_xml_restricted();
        if (!restricted_scalar(needle) || (D == Dialect::MySQL && !mysql_value_expression(needle)) ||
            tok_.peek().type != TokenType::TK_IN) return syntax_error();
        tok_.skip();
        AstNode* haystack = D == Dialect::MySQL ? parse_complete() : parse_json_xml_restricted();
        if (!(D == Dialect::MySQL ? mysql_value_expression(haystack) : restricted_scalar(haystack)) ||
            tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        AstNode* node = make_node(arena_, D == Dialect::MySQL ? NodeType::NODE_MYSQL_POSITION : NodeType::NODE_PG_POSITION);
        if (!node) return syntax_error();
        node->add_child(needle); node->add_child(haystack);
        return node;
    }

    AstNode* parse_overlay(const Token&) {
        auto saved = tok_;
        tok_.skip(); // (
        if (tok_.peek().type != TokenType::TK_RPAREN) {
            AstNode* source = parse_complete();
            if (!source || source->type == NodeType::NODE_ASTERISK) return syntax_error();
            if (keyword(tok_.peek(), "PLACING")) {
                tok_.skip();
                AstNode* replacement = parse_complete();
                if (!replacement || replacement->type == NodeType::NODE_ASTERISK ||
                    tok_.peek().type != TokenType::TK_FROM) return syntax_error();
                tok_.skip();
                AstNode* start = parse_complete();
                if (!start || start->type == NodeType::NODE_ASTERISK) return syntax_error();
                AstNode* length = nullptr;
                if (tok_.peek().type == TokenType::TK_FOR) {
                    tok_.skip();
                    length = parse_complete();
                    if (!length || length->type == NodeType::NODE_ASTERISK) return syntax_error();
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                tok_.skip();
                AstNode* node = make_node(arena_, NodeType::NODE_PG_OVERLAY);
                if (!node) return syntax_error();
                node->add_child(source); node->add_child(replacement);
                node->add_child(start); node->add_child(length);
                return node;
            }
        }
        tok_ = saved;
        tok_.skip();
        AstNode* node = make_node(arena_, NodeType::NODE_PG_OVERLAY, {}, 1);
        if (!node) return syntax_error();
        if (tok_.peek().type != TokenType::TK_RPAREN) {
            ChildList node_children(node);
            while (true) {
                AstNode* value = parse_argument(true);
                if (!value || value->type == NodeType::NODE_ASTERISK ||
                    value->type == NodeType::NODE_PG_VARIADIC_ARGUMENT) return syntax_error();
                node_children.add(value);
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return node;
    }

    AstNode* parse_trim() {
        tok_.skip(); // (
        StringRef direction;
        if (keyword(tok_.peek(), "BOTH") || keyword(tok_.peek(), "LEADING") || keyword(tok_.peek(), "TRAILING"))
            direction = tok_.next_token().source;
        AstNode* node = make_node(arena_, D == Dialect::MySQL ? NodeType::NODE_MYSQL_TRIM : NodeType::NODE_PG_TRIM, direction);
        if (!node) return syntax_error();
        if (tok_.peek().type != TokenType::TK_FROM) {
            AstNode* first = parse_complete();
            if (!first || first->type == NodeType::NODE_ASTERISK) return syntax_error();
            node->add_child(first);
            if (tok_.peek().type == TokenType::TK_FROM) node->flags |= 2;
        }
        if (tok_.peek().type == TokenType::TK_FROM) {
            tok_.skip();
            node->flags |= 1;
            AstNode* first = parse_complete();
            if (!first || first->type == NodeType::NODE_ASTERISK) return syntax_error();
            node->add_child(first);
        }
        ChildList node_children(node);
        while (tok_.peek().type == TokenType::TK_COMMA) {
            tok_.skip();
            AstNode* next = parse_complete();
            if (!next || next->type == NodeType::NODE_ASTERISK) return syntax_error();
            node_children.add(next);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        if constexpr (D == Dialect::MySQL) {
            if (!node->first_child || (node->first_child->next_sibling && !(node->flags & 2)) ||
                (node->first_child->next_sibling && node->first_child->next_sibling->next_sibling)) return syntax_error();
            if ((node->flags & 1) && !(node->flags & 2) && direction.empty()) return syntax_error();
            if (!(node->flags & 1)) {
                if (!direction.empty() || node->first_child->next_sibling) return syntax_error();
                node->type = NodeType::NODE_FUNCTION_CALL;
                node->set_value({"TRIM", 4});
            }
        }
        return node;
    }

    AstNode* parse_extract() {
        tok_.skip(); // (
        Token field = tok_.peek();
        const bool interval_field = keyword(field, "YEAR") || keyword(field, "MONTH") ||
            keyword(field, "DAY") || keyword(field, "HOUR") || keyword(field, "MINUTE") ||
            keyword(field, "SECOND");
        // extract_arg: an identifier that is no keyword, one of the interval
        // field keywords, or a string constant.
        if ((field.type != TokenType::TK_IDENTIFIER && field.type != TokenType::TK_STRING && !interval_field) ||
            (field.type == TokenType::TK_IDENTIFIER && !interval_field && pg_keyword(field)))
            return syntax_error();
        tok_.skip();
        if (tok_.peek().type != TokenType::TK_FROM) return syntax_error();
        tok_.skip();
        AstNode* value = parse_complete();
        if (!value || value->type == NodeType::NODE_ASTERISK || tok_.peek().type != TokenType::TK_RPAREN)
            return syntax_error();
        tok_.skip();
        AstNode* node = make_node(arena_, NodeType::NODE_PG_EXTRACT, field.source);
        if (!node) return syntax_error();
        node->add_child(value);
        return node;
    }

    AstNode* parse_substring(AstNode* first) {
        if (!first || first->type == NodeType::NODE_ASTERISK) return syntax_error();
        Token delimiter = tok_.next_token();
        uint16_t form = keyword(delimiter, "SIMILAR") ? 2 : keyword(delimiter, "FOR") ? 1 : 0;
        AstNode* node = make_node(arena_, NodeType::NODE_PG_SUBSTRING, {}, form);
        if (!node) return syntax_error();
        node->add_child(first);
        AstNode* second = parse_complete();
        if (!second || second->type == NodeType::NODE_ASTERISK) return syntax_error();
        node->add_child(second);
        const char* separator = form == 2 ? "ESCAPE" : form == 1 ? "FROM" : "FOR";
        if (keyword(tok_.peek(), separator)) {
            tok_.skip();
            AstNode* third = parse_complete();
            if (!third || third->type == NodeType::NODE_ASTERISK) return syntax_error();
            node->add_child(third);
        } else if (form == 2) return syntax_error();
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return node;
    }

    AstNode* parse_qualified_operator(AstNode* left) {
        if (left && left->type == NodeType::NODE_ASTERISK) return syntax_error();
        Token start = tok_.next_token(); // OPERATOR
        if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
        tok_.skip();
        // any_operator: ColId '.' any_operator | all_Op
        while (pg_column_name(tok_.peek())) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_DOT) return syntax_error();
            tok_.skip();
        }
        Token symbol = tok_.peek();
        switch (symbol.type) {
            case TokenType::TK_PG_OPERATOR: case TokenType::TK_PLUS: case TokenType::TK_MINUS:
            case TokenType::TK_ASTERISK: case TokenType::TK_SLASH: case TokenType::TK_PERCENT:
            case TokenType::TK_CARET: case TokenType::TK_LESS: case TokenType::TK_GREATER:
            case TokenType::TK_EQUAL: case TokenType::TK_LESS_EQUAL: case TokenType::TK_GREATER_EQUAL:
            case TokenType::TK_NOT_EQUAL:
                break;
            default: return syntax_error();
        }
        tok_.skip();
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        Token close = tok_.next_token();
        AstNode* right = left && quantifier(tok_.peek())
            ? parse_quantified_operand() : parse_complete(Precedence::PG_OPERATOR);
        if (!right || right->type == NodeType::NODE_ASTERISK) return syntax_error();
        StringRef spelling{start.source.ptr,
            static_cast<uint32_t>(close.source.ptr + close.source.len - start.source.ptr)};
        AstNode* node = make_node(arena_, left ? NodeType::NODE_BINARY_OP : NodeType::NODE_UNARY_OP,
            spelling, FLAG_PG_OPERATOR);
        if (!node) return syntax_error();
        if (left) node->add_child(left);
        node->add_child(right);
        return node;
    }

    AstNode* parse_interval_literal(const Token& interval) {
        if constexpr (D == Dialect::PostgreSQL) {
            tok_.skip();
            StringRef prefix = interval.source;
            const bool precision = tok_.peek().type == TokenType::TK_LPAREN;
            if (precision) {
                tok_.skip();
                if (tok_.peek().type != TokenType::TK_INTEGER) return syntax_error();
                tok_.skip();
                if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
                Token close = tok_.next_token();
                prefix.len = static_cast<uint32_t>(close.source.ptr + close.source.len - prefix.ptr);
            }
            if (tok_.peek().type != TokenType::TK_STRING) return syntax_error();
            Token amount = tok_.next_token();
            StringRef qualifier;
            if (!PgTypeParser(tok_).interval_qualifier(qualifier) || (precision && !qualifier.empty()))
                return syntax_error();
            AstNode* node = make_node(arena_, NodeType::NODE_PG_INTERVAL, prefix);
            if (!node) return syntax_error();
            node->add_child(make_node_from_token(arena_, NodeType::NODE_LITERAL_STRING, amount));
            if (!qualifier.empty()) node->add_child(make_node(arena_, NodeType::NODE_TYPE_NAME, qualifier));
            return node;
        }
        tok_.skip();
        // INTERVAL(expr, ...) is a regular function. INTERVAL expr unit is
        // an interval operand with a data-bearing expression child.
        if (tok_.peek().type == TokenType::TK_LPAREN) {
            auto probe = tok_;
            probe.skip();
            unsigned depth = 1;
            bool top_level_comma = false;
            while (depth && probe.peek().type != TokenType::TK_EOF && probe.peek().type != TokenType::TK_ERROR) {
                Token t = probe.next_token();
                if (t.type == TokenType::TK_LPAREN) ++depth;
                if (t.type == TokenType::TK_RPAREN) --depth;
                if (depth == 1 && t.type == TokenType::TK_COMMA) { top_level_comma = true; break; }
            }
            if (top_level_comma) return parse_identifier_or_function(interval);
        }
        AstNode* amount = parse_complete();
        if (!amount || !mysql_value_expression(amount)) return syntax_error();
        const Token unit = tok_.next_token();
        static constexpr std::string_view units[] = {
            "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MICROSECOND",
            "SQL_TSI_YEAR", "SQL_TSI_QUARTER", "SQL_TSI_MONTH", "SQL_TSI_WEEK",
            "SQL_TSI_DAY", "SQL_TSI_HOUR", "SQL_TSI_MINUTE", "SQL_TSI_SECOND",
            "YEAR_MONTH", "DAY_HOUR", "DAY_MINUTE", "DAY_SECOND", "DAY_MICROSECOND",
            "HOUR_MINUTE", "HOUR_SECOND", "HOUR_MICROSECOND", "MINUTE_SECOND", "MINUTE_MICROSECOND", "SECOND_MICROSECOND"
        };
        bool valid_unit = false;
        for (auto name : units) valid_unit |= keyword(unit, name);
        if (!valid_unit) return syntax_error();
        auto* node = make_node(arena_, NodeType::NODE_MYSQL_INTERVAL, unit.source);
        if (!node) return syntax_error();
        node->add_child(amount);
        return node;
    }

    static bool quantifier(const Token& token) {
        return keyword(token, "ANY") || keyword(token, "ALL") || keyword(token, "SOME");
    }

    static bool mysql_comparison_operator(TokenType type) {
        return type == TokenType::TK_EQUAL || type == TokenType::TK_NOT_EQUAL ||
            type == TokenType::TK_LESS || type == TokenType::TK_GREATER ||
            type == TokenType::TK_LESS_EQUAL || type == TokenType::TK_GREATER_EQUAL;
    }

    static bool quantifiable_operator(TokenType type) {
        switch (type) {
            case TokenType::TK_PG_OPERATOR: case TokenType::TK_PLUS: case TokenType::TK_MINUS:
            case TokenType::TK_ASTERISK: case TokenType::TK_SLASH: case TokenType::TK_PERCENT:
            case TokenType::TK_CARET: case TokenType::TK_LESS: case TokenType::TK_GREATER:
            case TokenType::TK_EQUAL: case TokenType::TK_LESS_EQUAL: case TokenType::TK_GREATER_EQUAL:
            case TokenType::TK_NOT_EQUAL: case TokenType::TK_LIKE: return true;
            default: return false;
        }
    }

    AstNode* parse_quantified_operand() {
        Token kind = tok_.next_token();
        if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
        tok_.skip();
        bool query = starts_query(tok_);
        if constexpr (D == Dialect::MySQL) {
            if (!query) return syntax_error();
        }
        AstNode* value = nullptr;
        if (query) {
            if (D == Dialect::PostgreSQL && !subquery_cb_) return syntax_error();
            value = parse_subquery_inner();
        } else {
            value = parse_complete();
            if (!value || value->type == NodeType::NODE_ASTERISK ||
                tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
            tok_.skip();
        }
        if (!value) return syntax_error();
        AstNode* node = make_node(arena_, NodeType::NODE_PG_QUANTIFIED_OPERAND, kind.source, query ? 1 : 0);
        if (!node) return syntax_error();
        node->add_child(value);
        return node;
    }

    // CASE [expr] WHEN ... THEN ... [ELSE ...] END
    AstNode* parse_case() {
        AstNode* node = make_node(arena_, NodeType::NODE_CASE_WHEN);
        if (!node) return syntax_error();
        // Optional simple CASE expression: CASE expr WHEN ...
        if (tok_.peek().type != TokenType::TK_WHEN) {
            node->flags = 1;  // simple CASE (has case_expr)
            AstNode* case_expr = D == Dialect::PostgreSQL ? parse_complete() : parse();
            if (D == Dialect::PostgreSQL || require_complete_operands_) { if (!case_expr) return syntax_error(); }
            if (case_expr) node->add_child(case_expr);
        }
        if (D == Dialect::PostgreSQL || require_complete_operands_) {
            if (tok_.peek().type != TokenType::TK_WHEN) return syntax_error();
        }
        // WHEN ... THEN ... pairs
        ChildList node_children(node);
        while (tok_.peek().type == TokenType::TK_WHEN) {
            tok_.skip();
            AstNode* when_expr = D == Dialect::PostgreSQL ? parse_complete() : parse();
            if (D == Dialect::PostgreSQL || require_complete_operands_) {
                if (!when_expr || tok_.peek().type != TokenType::TK_THEN) return syntax_error();
            }
            if (when_expr) node_children.add(when_expr);
            if (tok_.peek().type == TokenType::TK_THEN) tok_.skip();
            AstNode* then_expr = D == Dialect::PostgreSQL ? parse_complete() : parse();
            if (D == Dialect::PostgreSQL || require_complete_operands_) { if (!then_expr) return syntax_error(); }
            if (then_expr) node_children.add(then_expr);
        }
        // Optional ELSE
        if (tok_.peek().type == TokenType::TK_ELSE) {
            tok_.skip();
            AstNode* else_expr = D == Dialect::PostgreSQL ? parse_complete() : parse();
            if (D == Dialect::PostgreSQL || require_complete_operands_) { if (!else_expr) return syntax_error(); }
            if (else_expr) node->add_child(else_expr);
        }
        // END
        if (D == Dialect::PostgreSQL || require_complete_operands_) {
            if (tok_.peek().type != TokenType::TK_END) return syntax_error();
        }
        if (tok_.peek().type == TokenType::TK_END) tok_.skip();
        return node;
    }

    // ARRAY[val, val, ...] constructor
    // ARRAY[...] or ARRAY(subquery); only PostgreSQL reaches this (ARRAY is
    // a MySQL identifier or function name).
    AstNode* parse_array_constructor() {
        if (tok_.peek().type == TokenType::TK_LPAREN) {
            tok_.skip();
            if (!starts_query(tok_) || !subquery_cb_) return syntax_error();
            AstNode* query = parse_subquery_inner();
            if (!query) return syntax_error();
            AstNode* array = make_node(arena_, NodeType::NODE_PG_ARRAY_QUERY);
            if (!array) return syntax_error();
            array->add_child(query);
            return array;
        }
        AstNode* array = parse_array_brackets();
        return array ? parse_postfix(array) : nullptr;
    }

    // `[...]` after ARRAY, or a bare nested `[...]` inside it. Its elements are
    // either all expressions or all bare bracket lists (a bare bracket is not
    // an expression): `ARRAY[[1, 2], [3, 4]]`. Each nested list becomes a
    // NODE_ARRAY_CONSTRUCTOR child, so the emitter writes `ARRAY[ARRAY[1, 2],
    // ARRAY[3, 4]]`, which PostgreSQL defines as the same array. The
    // dimensions are left to the server (a ragged list is its error 2202E).
    // Each nested list counts against the parse depth limit; the outermost
    // one costs no more depth than before nested lists were accepted.
    AstNode* parse_array_brackets(bool inner = false) {
        if (inner) {
            ParseDepthGuard<D> depth(tok_);
            if (!depth) return nullptr;
            return parse_array_brackets(false);
        }
        if (tok_.peek().type != TokenType::TK_LBRACKET) return syntax_error();
        tok_.skip();
        AstNode* array = make_node(arena_, NodeType::NODE_ARRAY_CONSTRUCTOR);
        if (!array) return syntax_error();
        if (tok_.peek().type != TokenType::TK_RBRACKET) {
            const bool nested = tok_.peek().type == TokenType::TK_LBRACKET;
            ChildList elements(array);
            while (true) {
                AstNode* element = nested ? parse_array_brackets(true) : parse_complete();
                if (!element) return syntax_error();
                elements.add(element);
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
        }
        if (tok_.peek().type != TokenType::TK_RBRACKET) return syntax_error();
        tok_.skip();
        return array;
    }

    AstNode* make_cast(AstNode* value, StringRef type) {
        AstNode* node = make_node(arena_, NodeType::NODE_TYPE_CAST);
        AstNode* name = make_node(arena_, NodeType::NODE_TYPE_NAME, type);
        if (!node || !name) return syntax_error();
        node->add_child(value);
        node->add_child(name);
        return node;
    }

    // Handle postfix operators: ::type, .field, [index]
    AstNode* parse_postfix(AstNode* expr) {
        // A subscript or a type modifier is a full expression, whatever
        // restriction applies to the operator chain around it.
        struct Unrestricted {
            bool& flag;
            const bool saved;
            explicit Unrestricted(bool& f) : flag(f), saved(f) { flag = false; }
            ~Unrestricted() { flag = saved; }
        } unrestricted(json_xml_restricted_);
        ParseChainDepth<D> chain(tok_);
        while (true) {
            Token t = tok_.peek();
            if ((t.type == TokenType::TK_DOT || t.type == TokenType::TK_LBRACKET ||
                 (D == Dialect::PostgreSQL && t.type == TokenType::TK_DOUBLE_COLON)) && !chain.add())
                return nullptr;
            if constexpr (D == Dialect::PostgreSQL) {
                if (t.type == TokenType::TK_DOUBLE_COLON) {
                    tok_.skip();
                    StringRef type = parse_type_name();
                    if (type.empty()) return syntax_error();
                    expr = make_cast(expr, type);
                    if (!expr) return nullptr;
                    continue;
                }
            }
            if constexpr (D == Dialect::PostgreSQL) {
                // Indirection follows a column reference, a parameter or a
                // parenthesized expression or query, never a literal, function
                // call or constructor: `(ARRAY[1])[1]`, not `ARRAY[1][1]`.
                if ((t.type == TokenType::TK_DOT || t.type == TokenType::TK_LBRACKET) &&
                    !pg_indirection_base(expr)) return syntax_error();
            }
            if (t.type == TokenType::TK_DOT) {
                // Field access: (expr).field or (expr).*
                tok_.skip();
                Token field = tok_.next_token();
                if constexpr (D == Dialect::PostgreSQL) {
                    if (!pg_column_label(field) && field.type != TokenType::TK_ASTERISK) return syntax_error();
                }
                AstNode* access = make_node(arena_, NodeType::NODE_FIELD_ACCESS);
                if (!access) return syntax_error();
                access->add_child(expr);
                AstNode* field_node = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, field);
                if (!field_node) return syntax_error();
                if (field_node && token_was_delimited_(field)) field_node->flags |= FLAG_IDENT_DELIMITED;
                access->add_child(field_node);
                expr = access;
            } else if (t.type == TokenType::TK_LBRACKET) {
                // Array subscript: expr[index]
                tok_.skip();
                if constexpr (D == Dialect::PostgreSQL) {
                    if (!expr || expr->type == NodeType::NODE_ASTERISK) return syntax_error();
                    AstNode* lower = nullptr;
                    if (tok_.peek().type != TokenType::TK_COLON) {
                        lower = parse_complete();
                        if (!lower || lower->type == NodeType::NODE_ASTERISK) return syntax_error();
                    }
                    AstNode* upper = nullptr;
                    const bool slice = tok_.peek().type == TokenType::TK_COLON;
                    if (slice) {
                        tok_.skip();
                        if (tok_.peek().type != TokenType::TK_RBRACKET) {
                            upper = parse_complete();
                            if (!upper || upper->type == NodeType::NODE_ASTERISK) return syntax_error();
                        }
                    }
                    if (tok_.peek().type != TokenType::TK_RBRACKET) return syntax_error();
                    tok_.skip();
                    AstNode* subscript = make_node(arena_, slice ? NodeType::NODE_PG_ARRAY_SLICE : NodeType::NODE_ARRAY_SUBSCRIPT);
                    if (!subscript) return syntax_error();
                    subscript->add_child(expr);
                    subscript->add_child(lower);
                    subscript->add_child(upper);
                    if (slice) subscript->flags = (lower ? 1 : 0) | (upper ? 2 : 0);
                    expr = subscript;
                    continue;
                }
                AstNode* index = parse();
                if (tok_.peek().type == TokenType::TK_RBRACKET) tok_.skip();
                AstNode* subscript = make_node(arena_, NodeType::NODE_ARRAY_SUBSCRIPT);
                if (!subscript) return syntax_error();
                subscript->add_child(expr);
                if (index) subscript->add_child(index);
                expr = subscript;
            } else {
                break;
            }
        }
        return expr;
    }

    static bool pg_indirection_base(const AstNode* expr) {
        if (!expr) return false;
        switch (expr->type) {
            case NodeType::NODE_FUNCTION_CALL: case NodeType::NODE_ARRAY_CONSTRUCTOR:
            case NodeType::NODE_TUPLE: case NodeType::NODE_TYPE_CAST:
            case NodeType::NODE_LITERAL_INT: case NodeType::NODE_LITERAL_FLOAT:
            case NodeType::NODE_LITERAL_STRING: case NodeType::NODE_LITERAL_UNICODE_STRING:
            case NodeType::NODE_LITERAL_BIT: case NodeType::NODE_LITERAL_HEX:
            case NodeType::NODE_LITERAL_NULL: case NodeType::NODE_ASTERISK:
            case NodeType::NODE_WINDOW_FUNCTION: case NodeType::NODE_AGGREGATE_FILTER:
            case NodeType::NODE_PG_NULL_TREATMENT:
                return false;
            default:
                return true;
        }
    }

    AstNode* parse_window_function(AstNode* func) {
        tok_.skip(); // OVER
        AstNode* win = make_node(arena_, NodeType::NODE_WINDOW_FUNCTION);
        if (!win) return syntax_error();
        win->add_child(func);
        {
            if (window_name_token(tok_.peek())) {
                Token name = tok_.next_token();
                auto* reference = make_node(arena_, NodeType::NODE_WINDOW_REFERENCE,
                    name.source.empty() ? name.text : name.source);
                if (!reference) return syntax_error();
                win->add_child(reference);
                return win;
            }
        }
        AstNode* spec = parse_window_spec();
        if (!spec) return syntax_error();
        win->add_child(spec);
        return win;
    }

public:
    // Shared by OVER (...) and WINDOW name AS (...).
    AstNode* parse_window_spec() {
        AstNode* spec = make_node(arena_, NodeType::NODE_WINDOW_SPEC);
        if (!spec) return syntax_error();
        if (tok_.peek().type != TokenType::TK_LPAREN) return syntax_error();
        tok_.skip();
        {
            Token name = tok_.peek();
            if (window_name_token(name) &&
                !keyword(name, "ROWS") && !keyword(name, "RANGE") && !keyword(name, "GROUPS")) {
                tok_.skip();
                auto* reference = make_node(arena_, NodeType::NODE_WINDOW_REFERENCE,
                    name.source.empty() ? name.text : name.source);
                if (!reference) return syntax_error();
                spec->add_child(reference);
            }
        }
        if (tok_.peek().type == TokenType::TK_PARTITION) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_BY) return syntax_error();
            tok_.skip();
            AstNode* part = make_node(arena_, NodeType::NODE_WINDOW_PARTITION);
            if (!part) return syntax_error();
            ChildList part_children(part);
            while (true) {
                AstNode* expr = parse_complete();
                if (!expr) return syntax_error();
                part_children.add(expr);
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
            spec->add_child(part);
        }
        if (tok_.peek().type == TokenType::TK_ORDER) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_BY) return syntax_error();
            tok_.skip();
            AstNode* ord = make_node(arena_, NodeType::NODE_WINDOW_ORDER);
            if (!ord) return syntax_error();
            ChildList ord_children(ord);
            while (true) {
                AstNode* expr = parse_complete();
                if (!expr) return syntax_error();
                AstNode* item = make_node(arena_, NodeType::NODE_ORDER_BY_ITEM);
                if (!item) return syntax_error();
                item->add_child(expr);
                Token dir = tok_.peek();
                if (dir.type == TokenType::TK_ASC || dir.type == TokenType::TK_DESC) {
                    tok_.skip();
                    AstNode* ordering = make_node(arena_, NodeType::NODE_IDENTIFIER, canonical_keyword(dir));
                    if (!ordering) return syntax_error();
                    item->add_child(ordering);
                } else if constexpr (D == Dialect::PostgreSQL) {
                    if (dir.type == TokenType::TK_USING) {
                        AstNode* ordering = parse_sort_operator();
                        if (!ordering) return syntax_error();
                        item->add_child(ordering);
                    }
                }
                if (D == Dialect::PostgreSQL && keyword(tok_.peek(), "NULLS")) {
                    tok_.skip();
                    item->flags |= FLAG_ORDER_NULLS;
                    Token placement = tok_.peek();
                    if (!keyword(placement, "FIRST") && !keyword(placement, "LAST"))
                        return syntax_error();
                    tok_.skip();
                    AstNode* nulls = make_node(arena_, NodeType::NODE_IDENTIFIER,
                        keyword(placement, "FIRST") ? StringRef{"NULLS FIRST", 11} : StringRef{"NULLS LAST", 10});
                    if (!nulls) return syntax_error();
                    item->add_child(nulls);
                }
                ord_children.add(item);
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
            spec->add_child(ord);
        }
        if (keyword(tok_.peek(), "ROWS") || keyword(tok_.peek(), "RANGE") ||
            (D == Dialect::PostgreSQL && keyword(tok_.peek(), "GROUPS"))) {
            AstNode* frame = parse_window_frame();
            if (!frame) return nullptr;
            spec->add_child(frame);
        }
        if (tok_.peek().type != TokenType::TK_RPAREN) return syntax_error();
        tok_.skip();
        return spec;
    }

private:
    AstNode* parse_window_bound(int& rank) {
        AstNode* bound = make_node(arena_, NodeType::NODE_WINDOW_BOUND);
        if (!bound) return syntax_error();
        if (keyword(tok_.peek(), "CURRENT")) {
            tok_.skip();
            if (!keyword(tok_.peek(), "ROW")) return syntax_error();
            tok_.skip();
            bound->set_value(StringRef{"CURRENT ROW", 11});
            rank = 2;
            return bound;
        }
        bool unbounded = keyword(tok_.peek(), "UNBOUNDED");
        if (unbounded) tok_.skip();
        else {
            AstNode* offset = parse_complete(Precedence::COMPARISON);
            if (!offset) return syntax_error();
            bound->add_child(offset);
        }
        Token direction = tok_.peek();
        if (!keyword(direction, "PRECEDING") && !keyword(direction, "FOLLOWING"))
            return syntax_error();
        tok_.skip();
        bool preceding = keyword(direction, "PRECEDING");
        rank = preceding ? (unbounded ? 0 : 1) : (unbounded ? 4 : 3);
        bound->set_value(unbounded ?
            (preceding ? StringRef{"UNBOUNDED PRECEDING", 19} : StringRef{"UNBOUNDED FOLLOWING", 19}) :
            (preceding ? StringRef{"PRECEDING", 9} : StringRef{"FOLLOWING", 9}));
        return bound;
    }

    AstNode* parse_window_frame() {
        Token unit = tok_.next_token();
        AstNode* frame = make_node(arena_, NodeType::NODE_WINDOW_FRAME, unit.text);
        if (!frame) return syntax_error();
        bool between = tok_.peek().type == TokenType::TK_BETWEEN;
        if (between) { tok_.skip(); frame->flags = FLAG_WINDOW_BETWEEN; }
        int start_rank = 0, end_rank = 2;
        AstNode* start = parse_window_bound(start_rank);
        if (!start || start_rank == 4) return syntax_error();
        frame->add_child(start);
        if (between) {
            if (tok_.peek().type != TokenType::TK_AND) return syntax_error();
            tok_.skip();
            AstNode* end = parse_window_bound(end_rank);
            if (!end || end_rank == 0) return syntax_error();
            frame->add_child(end);
        }
        if (start_rank > end_rank) return syntax_error();
        if (D == Dialect::PostgreSQL && keyword(tok_.peek(), "EXCLUDE")) {
            tok_.skip();
            Token exclusion = tok_.next_token();
            StringRef value;
            if (keyword(exclusion, "CURRENT")) {
                if (!keyword(tok_.peek(), "ROW")) return syntax_error();
                tok_.skip(); value = StringRef{"CURRENT ROW", 11};
            } else if (keyword(exclusion, "NO")) {
                if (!keyword(tok_.peek(), "OTHERS")) return syntax_error();
                tok_.skip(); value = StringRef{"NO OTHERS", 9};
            } else if (keyword(exclusion, "GROUP") || keyword(exclusion, "TIES")) {
                value = exclusion.text;
            } else return syntax_error();
            AstNode* clause = make_node(arena_, NodeType::NODE_WINDOW_EXCLUSION, value);
            if (!clause) return syntax_error();
            frame->add_child(clause);
        }
        return frame;
    }

    // Skip tokens until matching closing paren (handles nesting)
    const char* skip_to_matching_paren() {
        int depth = 1;
        while (depth > 0) {
            Token t = tok_.next_token();
            if (t.type == TokenType::TK_LPAREN) ++depth;
            else if (t.type == TokenType::TK_RPAREN) {
                --depth;
                if (depth == 0) return t.text.ptr;
            }
            else if (t.type == TokenType::TK_EOF) break;
        }
        return tok_.input_end();
    }

    // Some keywords can appear as identifiers in expression context
    static bool is_keyword_as_identifier(TokenType type) {
        switch (type) {
            // Keywords commonly used as column/table names
            case TokenType::TK_COUNT:
            case TokenType::TK_SUM:
            case TokenType::TK_AVG:
            case TokenType::TK_MIN:
            case TokenType::TK_MAX:
            case TokenType::TK_IF:
            case TokenType::TK_VALUES:
            case TokenType::TK_DATABASE:
            case TokenType::TK_SCHEMA:
            case TokenType::TK_TABLE:
            case TokenType::TK_INDEX:
            case TokenType::TK_VIEW:
            case TokenType::TK_NAMES:
            case TokenType::TK_CHARACTER:
            case TokenType::TK_CHARSET:
            case TokenType::TK_GLOBAL:
            case TokenType::TK_SESSION:
            case TokenType::TK_LOCAL:
            case TokenType::TK_LEVEL:
            case TokenType::TK_READ:
            case TokenType::TK_WRITE:
            case TokenType::TK_ONLY:
            case TokenType::TK_TRANSACTION:
            case TokenType::TK_ISOLATION:
            case TokenType::TK_COMMITTED:
            case TokenType::TK_UNCOMMITTED:
            case TokenType::TK_REPEATABLE:
            case TokenType::TK_SERIALIZABLE:
            case TokenType::TK_SHARE:
            case TokenType::TK_DATA:
            case TokenType::TK_RESET:
            case TokenType::TK_KEY:
            case TokenType::TK_ON:
            case TokenType::TK_DO:
            case TokenType::TK_NOTHING:
            case TokenType::TK_CONFLICT:
            case TokenType::TK_CONSTRAINT:
            case TokenType::TK_RETURNING:
            case TokenType::TK_DUPLICATE:
            case TokenType::TK_DELAYED:
            case TokenType::TK_HIGH_PRIORITY:
            case TokenType::TK_EXPLAIN:
            case TokenType::TK_DESCRIBE:
            case TokenType::TK_CALL:
            case TokenType::TK_PROCEDURE:
            case TokenType::TK_FORMAT:
            case TokenType::TK_ANALYZE:
            case TokenType::TK_VERBOSE:
            case TokenType::TK_COSTS:
            case TokenType::TK_SETTINGS:
            case TokenType::TK_BUFFERS:
            case TokenType::TK_WAL:
            case TokenType::TK_TIMING:
            case TokenType::TK_SUMMARY:
            case TokenType::TK_INFILE:
            case TokenType::TK_LINES:
            case TokenType::TK_TERMINATED:
            case TokenType::TK_ENCLOSED:
            case TokenType::TK_ESCAPED:
            case TokenType::TK_OPTIONALLY:
            case TokenType::TK_CONCURRENT:
            case TokenType::TK_STARTING:
            case TokenType::TK_COLUMNS:
            case TokenType::TK_FIELDS:
            case TokenType::TK_ROWS:
            case TokenType::TK_ARRAY:
            case TokenType::TK_ROW:
            case TokenType::TK_ROW_NUMBER:
            case TokenType::TK_RANK:
            case TokenType::TK_DENSE_RANK:
            case TokenType::TK_LAG:
            case TokenType::TK_LEAD:
            case TokenType::TK_FIRST_VALUE:
            case TokenType::TK_LAST_VALUE:
            case TokenType::TK_PARTITION:
            case TokenType::TK_RECURSIVE:
            case TokenType::TK_REPLACE:
            case TokenType::TK_DIV:
            case TokenType::TK_MOD:
                return true;
            default:
                return false;
        }
    }
};

} // namespace sql_parser

#endif // SQL_PARSER_EXPRESSION_PARSER_H
