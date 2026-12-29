#ifndef SQL_PARSER_TABLE_REF_PARSER_H
#define SQL_PARSER_TABLE_REF_PARSER_H

#include "sql_parser/common.h"
#include "sql_parser/token.h"
#include "sql_parser/tokenizer.h"
#include "sql_parser/ast.h"
#include "sql_parser/arena.h"
#include "sql_parser/expression_parser.h"
#include "sql_parser/mysql_identifier.h"
#include "sql_parser/mysql_json_table_parser.h"

namespace sql_parser {

template <Dialect D>
class TableRefParser {
public:
    TableRefParser(Tokenizer<D>& tokenizer, Arena& arena,
                   ExpressionParser<D>& expr_parser)
        : tok_(tokenizer), arena_(arena), expr_parser_(expr_parser) {}

    void set_subquery_callback(SubqueryParseCallback<D> cb) { subquery_cb_ = cb; }

    // Parse a FROM clause: table_ref [, table_ref | JOIN ...]*
    AstNode* parse_from_clause() {
        if constexpr (D == Dialect::PostgreSQL) return parse_pg_from();
        return parse_mysql_table_list(NodeType::NODE_FROM_CLAUSE);
    }

    // A MySQL table reference list, kept flat: the first table reference,
    // then a comma-separated table reference or a NODE_JOIN_CLAUSE (join
    // operator, right operand, optional ON/USING) per entry. It is a FROM
    // clause, the table list of a multi-table UPDATE or DELETE, or the
    // contents of a parenthesized NODE_MYSQL_TABLE_GROUP.
    //
    // The right operand of a MySQL inner or outer join is itself a table
    // reference, so a join can follow it before its own condition does:
    // `a LEFT JOIN b JOIN c ON x ON y` is `a LEFT JOIN (b JOIN c ON x) ON y`.
    // The list gives each ON/USING to the latest join that has none (`ON x`
    // above); an ON/USING that finds every later join complete goes to the
    // latest open join, the latest one without a condition that is not
    // NATURAL and is not followed by a comma entry (commas bind looser than
    // joins). Its right operand and every entry after it then become one
    // unparenthesized NODE_MYSQL_TABLE_GROUP (flag 1), its first child.
    // Without an open join the list ends at that ON/USING, as it did before,
    // and so does it at `ON DUPLICATE` (INSERT ... SELECT). A NATURAL join
    // that took a condition closes the earlier joins (see open_join). A list
    // that holds a group must have complete joins (complete_nested_list).
    AstNode* parse_mysql_table_list(NodeType type) {
        AstNode* list = make_node(arena_, type);
        if (!list) return nullptr;

        // First table reference
        AstNode* last = parse_table_reference(true);
        if (last) list->add_child(last);

        // Additional table refs (comma join), explicit JOINs, and the
        // conditions of joins with a nested right operand.
        ParseChainDepth<D> chain(tok_);
        while (true) {
            Token t = tok_.peek();
            AstNode* entry = nullptr;
            if (t.type == TokenType::TK_COMMA) {
                // Comma join: FROM t1, t2
                tok_.skip();
                entry = parse_table_reference(true);
                if (!entry) return expr_parser_.syntax_error();
            } else if (is_join_start(t.type) || mysql_straight_join(t)) {
                // Explicit JOIN
                entry = parse_join(list->first_child);
                if (!entry) return expr_parser_.syntax_error();
            } else if (t.type == TokenType::TK_ON || t.type == TokenType::TK_USING) {
                AstNode* join = open_join(list);
                if (!join || (t.type == TokenType::TK_ON && on_duplicate())) break;
                AstNode* group = make_node(arena_, NodeType::NODE_MYSQL_TABLE_GROUP);
                if (!group || !chain.add()) return expr_parser_.syntax_error();
                group->flags = 1;
                group->first_child = join->first_child;
                group->first_child->next_sibling = join->next_sibling;
                join->first_child = group;
                join->next_sibling = nullptr;
                if (!parse_join_condition(join) || !group->next_sibling)
                    return expr_parser_.syntax_error();
                last = join;
                continue;
            } else {
                break;
            }
            if (last) last->next_sibling = entry;
            else list->first_child = entry;
            last = entry;
        }

        const bool group = type == NodeType::NODE_MYSQL_TABLE_GROUP && list->first_child &&
                           list->first_child->next_sibling;  // `(t)` stays `t`, as before
        if ((group || holds_group(list)) && !complete_nested_list(list))
            return expr_parser_.syntax_error();
        return list;
    }

    // Parse a single table reference (simple name, qualified name, subquery)
    AstNode* parse_table_reference(bool from_context = false) {
        ParseDepthGuard<D> depth(tok_);
        if (!depth) return nullptr;
        Token t = tok_.peek();

        if constexpr (D == Dialect::MySQL) {
            if (from_context && ExpressionParser<D>::keyword(t, "JSON_TABLE")) {
                auto* function = MySQLJsonTableParser<ExpressionParser<D>>(tok_, arena_, expr_parser_).parse();
                if (!function) return expr_parser_.syntax_error();
                auto* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
                if (!ref) return expr_parser_.syntax_error();
                ref->add_child(function);
                parse_optional_alias(ref, true);
                auto* alias = function->next_sibling;
                if (!alias || alias->type != NodeType::NODE_ALIAS || tok_.peek().type == TokenType::TK_LPAREN)
                    return expr_parser_.syntax_error();
                return ref;
            }
            if (from_context && ExpressionParser<D>::keyword(t, "LATERAL")) {
                tok_.skip();
                if (!take(TokenType::TK_LPAREN) || !subquery_cb_)
                    return expr_parser_.syntax_error();
                auto* query = subquery_cb_(tok_, arena_);
                if (!query || !take(TokenType::TK_RPAREN)) return expr_parser_.syntax_error();
                auto* subquery = make_node(arena_, NodeType::NODE_SUBQUERY);
                auto* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
                auto* lateral = make_node(arena_, NodeType::NODE_LATERAL);
                if (!subquery || !ref || !lateral) return expr_parser_.syntax_error();
                subquery->add_child(query);
                ref->add_child(subquery);
                if (!parse_mysql_derived_alias(ref)) return expr_parser_.syntax_error();
                lateral->add_child(ref);
                return lateral;
            }
        }

        if constexpr (D == Dialect::PostgreSQL) {
            if (from_context && ExpressionParser<D>::keyword(t, "ROWS")) {
                auto look = tok_; look.skip();
                if (look.peek().type == TokenType::TK_FROM) return parse_rows_from();
            }
            if (from_context && ExpressionParser<D>::keyword(t, "LATERAL")) {
                tok_.skip();
                AstNode* ref = parse_table_reference(true);
                if (!ref || !ref->first_child ||
                    (ref->first_child->type != NodeType::NODE_SUBQUERY &&
                     ref->first_child->type != NodeType::NODE_FUNCTION_CALL &&
                     ref->first_child->type != NodeType::NODE_PG_JSON_XML &&
                     ref->first_child->type != NodeType::NODE_PG_ROWS_FROM))
                    return expr_parser_.syntax_error();
                AstNode* lateral = make_node(arena_, NodeType::NODE_LATERAL);
                if (!lateral) return expr_parser_.syntax_error();
                lateral->add_child(ref);
                return lateral;
            }
            if (from_context && (ExpressionParser<D>::keyword(t, "JSON_TABLE") ||
                                 ExpressionParser<D>::keyword(t, "XMLTABLE"))) {
                tok_.skip();
                auto* structured = PgSqlJsonParser<D, ExpressionParser<D>>(tok_, arena_, expr_parser_).parse(t);
                if (!structured) return expr_parser_.syntax_error();
                auto* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
                if (!ref) return expr_parser_.syntax_error();
                ref->add_child(structured);
                parse_optional_alias(ref, from_context);
                return ref;
            }
        }

        // Subquery: (SELECT ...)
        if (t.type == TokenType::TK_LPAREN) {
            tok_.skip();
            if (ExpressionParser<D>::starts_query(tok_)) {
                AstNode* subq = nullptr;
                if (subquery_cb_) {
                    subq = make_node(arena_, NodeType::NODE_SUBQUERY);
                    if (!subq) return expr_parser_.syntax_error();
                    AstNode* inner = subquery_cb_(tok_, arena_);
                    if (!inner || tok_.peek().type != TokenType::TK_RPAREN)
                        return expr_parser_.syntax_error();
                    if (inner) subq->add_child(inner);
                    if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
                } else {
                    subq = make_node(arena_, NodeType::NODE_SUBQUERY);
                    // Legacy: skip to matching paren
                    int depth = 1;
                    while (depth > 0) {
                        Token st = tok_.next_token();
                        if (st.type == TokenType::TK_LPAREN) ++depth;
                        else if (st.type == TokenType::TK_RPAREN) --depth;
                        else if (st.type == TokenType::TK_EOF) break;
                    }
                }
                // Optional alias
                AstNode* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
                if (!ref) return expr_parser_.syntax_error();
                ref->add_child(subq);
                if constexpr (D == Dialect::MySQL) {
                    if (!parse_mysql_derived_alias(ref)) return expr_parser_.syntax_error();
                } else parse_optional_alias(ref, from_context);
                return ref;
            }
            // MySQL `(t)`, `(t1, t2)`, `(t1 JOIN t2 ON ...)` and nested
            // groups. A group of one entry is that entry, as before; any
            // other is a NODE_MYSQL_TABLE_GROUP, whose source includes the
            // parentheses. MySQL accepts no alias after either.
            if constexpr (D == Dialect::MySQL) {
                if (from_context) {
                    AstNode* group = parse_mysql_table_list(NodeType::NODE_MYSQL_TABLE_GROUP);
                    if (!group || !group->first_child || tok_.peek().type != TokenType::TK_RPAREN)
                        return expr_parser_.syntax_error();
                    const Token close = tok_.next_token();
                    if (!group->first_child->next_sibling) return group->first_child;
                    group->set_source({t.source.ptr,
                        static_cast<uint32_t>(close.source.ptr + close.source.len - t.source.ptr)});
                    return group;
                }
            }
            // Parenthesized table reference -- parse inner
            AstNode* inner = nullptr;
            if constexpr (D == Dialect::PostgreSQL) inner = parse_pg_joined();
            else inner = parse_table_reference(from_context);
            if constexpr (D == Dialect::PostgreSQL) {
                if (!inner || tok_.peek().type != TokenType::TK_RPAREN)
                    return expr_parser_.syntax_error();
                if (inner->type == NodeType::NODE_PG_JOIN_TREE ||
                    (inner->type == NodeType::NODE_TABLE_REF && inner->first_child &&
                     inner->first_child->type == NodeType::NODE_PG_TABLE_GROUP)) {
                    auto* group = make_node(arena_, NodeType::NODE_PG_TABLE_GROUP);
                    auto* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
                    if (!group || !ref) return expr_parser_.syntax_error();
                    group->add_child(inner); ref->add_child(group); inner = ref;
                } else if (!inner->first_child || inner->first_child->type != NodeType::NODE_SUBQUERY ||
                           inner->first_child->next_sibling) return expr_parser_.syntax_error();
            }
            if (tok_.peek().type == TokenType::TK_RPAREN) tok_.skip();
            if constexpr (D == Dialect::PostgreSQL) {
                if (inner) parse_optional_alias(inner, from_context);
            }
            return inner;
        }

        // Simple table name or schema.table
        AstNode* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
        if (!ref) return expr_parser_.syntax_error();
        bool only_parens = false;
        if constexpr (D == Dialect::PostgreSQL) {
            if (tok_.peek().type == TokenType::TK_ONLY) {
                tok_.skip(); ref->flags |= FLAG_TABLE_ONLY;
                only_parens = tok_.peek().type == TokenType::TK_LPAREN;
                if (only_parens) tok_.skip();
            }
            if (!pg_column_name(tok_.peek()) || starts_json_format(tok_)) return expr_parser_.syntax_error();
        }
        if constexpr (D == Dialect::MySQL) {
            if (!mysql_identifier_token(tok_.peek()) && !ExpressionParser<D>::keyword(tok_.peek(), "DUAL"))
                return expr_parser_.syntax_error();
        }
        Token name = tok_.next_token();
        unsigned name_parts = 1;

        if (tok_.peek().type == TokenType::TK_DOT) {
            // Qualified: schema.table
            tok_.skip();
            Token table_name = tok_.next_token();
            if constexpr (D == Dialect::MySQL) {
                if (!mysql_identifier_word(table_name)) return expr_parser_.syntax_error();
            }
            if constexpr (D == Dialect::PostgreSQL) {
                if (!pg_column_label(table_name)) return expr_parser_.syntax_error();
            }
            AstNode* qname = make_node(arena_, NodeType::NODE_QUALIFIED_NAME);
            if (!qname) return expr_parser_.syntax_error();
            qname->add_child(make_identifier(name));
            qname->add_child(make_identifier(table_name));
            if constexpr (D == Dialect::PostgreSQL) {
                name_parts = 2;
                ChildList qname_children(qname);
                while (tok_.peek().type == TokenType::TK_DOT) {
                    ++name_parts;
                    tok_.skip(); auto part = tok_.next_token();
                    if (!pg_column_label(part)) return expr_parser_.syntax_error();
                    qname_children.add(make_identifier(part));
                }
            }
            ref->add_child(qname);
        } else {
            ref->add_child(make_identifier(name));
        }

        if constexpr (D == Dialect::PostgreSQL) {
            // RangeVar permits at most catalog.schema.relation; func_name can
            // contain more dotted names in PostgreSQL's raw grammar.
            if (name_parts > 3 && (!from_context || only_parens || tok_.peek().type != TokenType::TK_LPAREN))
                return expr_parser_.syntax_error();
            if (only_parens) {
                if (tok_.peek().type != TokenType::TK_RPAREN) return expr_parser_.syntax_error();
                tok_.skip();
            }
            if (!(ref->flags & FLAG_TABLE_ONLY) && tok_.peek().type == TokenType::TK_ASTERISK) {
                tok_.skip(); ref->flags |= FLAG_TABLE_INHERIT;
            }
            if (from_context && tok_.peek().type == TokenType::TK_LPAREN) {
                if (ref->flags & (FLAG_TABLE_ONLY | FLAG_TABLE_INHERIT)) return expr_parser_.syntax_error();
                // Table functions retain a structured name (including schema).
                AstNode* name_node = ref->first_child;
                AstNode* func = make_node(arena_, NodeType::NODE_FUNCTION_CALL);
                if (!func) return expr_parser_.syntax_error();
                func->flags = FLAG_FUNCTION_TABLE; // first child is the function name
                ref->first_child = nullptr;
                ref->add_child(func);
                func->add_child(name_node);
                tok_.skip();
                if (tok_.peek().type != TokenType::TK_RPAREN) {
                    ChildList func_children(func);
                    while (true) {
                        AstNode* arg = expr_parser_.parse_argument(true);
                        if (!arg) return expr_parser_.syntax_error();
                        func_children.add(arg);
                        if (tok_.peek().type != TokenType::TK_COMMA) break;
                        tok_.skip();
                    }
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) return expr_parser_.syntax_error();
                tok_.skip();
                if (tok_.peek().type == TokenType::TK_WITH) {
                    tok_.skip();
                    if (!ExpressionParser<D>::keyword(tok_.peek(), "ORDINALITY")) return expr_parser_.syntax_error();
                    tok_.skip();
                    auto* ordinality = make_node(arena_, NodeType::NODE_ORDINALITY);
                    if (!ordinality) return expr_parser_.syntax_error();
                    ref->add_child(ordinality);
                }
            }
        }

        if constexpr (D == Dialect::MySQL) {
            if (from_context && tok_.peek().type == TokenType::TK_PARTITION) {
                auto* partition = parse_mysql_partition_selection();
                if (!partition) return expr_parser_.syntax_error();
                ref->add_child(partition);
            }
        }
        // Optional alias
        parse_optional_alias(ref, from_context);
        if constexpr (D == Dialect::MySQL) {
            if (from_context) {
                ChildList ref_children(ref);
                while (mysql_index_hint_start(tok_.peek())) {
                    auto* hint = parse_mysql_index_hint();
                    if (!hint) return expr_parser_.syntax_error();
                    ref_children.add(hint);
                }
            }
        }
        if constexpr (D == Dialect::PostgreSQL) {
            if (from_context && ExpressionParser<D>::keyword(tok_.peek(), "TABLESAMPLE")) {
                if (!ref->first_child || (ref->first_child->type != NodeType::NODE_IDENTIFIER &&
                    ref->first_child->type != NodeType::NODE_QUALIFIED_NAME)) return expr_parser_.syntax_error();
                auto* sample = parse_sample();
                if (!sample) return expr_parser_.syntax_error();
                ref->add_child(sample);
            }
        }
        return ref;
    }

    // Shared with single-table DELETE, whose PARTITION clause follows its alias.
    AstNode* parse_mysql_partition_selection() {
        const auto start = tok_.peek().source;
        if (!take(TokenType::TK_PARTITION) || !take(TokenType::TK_LPAREN))
            return expr_parser_.syntax_error();
        auto* partition = make_node(arena_, NodeType::NODE_MYSQL_PARTITION_SELECTION);
        StringRef closing;
        if (!partition || !parse_mysql_name_list(partition, false, &closing))
            return expr_parser_.syntax_error();
        partition->set_source({start.ptr, static_cast<std::uint32_t>(closing.ptr + closing.len - start.ptr)});
        return partition;
    }

    // Parse a JOIN clause
    AstNode* parse_join(AstNode* /* left_ref */) {
        AstNode* join = make_node(arena_, NodeType::NODE_JOIN_CLAUSE);
        if (!join) return expr_parser_.syntax_error();

        // Consume join type tokens
        Token t = tok_.peek();
        StringRef parts[8];
        size_t count = 0;
        size_t length = 0;

        // Optional: NATURAL, LEFT, RIGHT, FULL, INNER, OUTER, CROSS
        while (t.type == TokenType::TK_NATURAL || t.type == TokenType::TK_LEFT ||
               t.type == TokenType::TK_RIGHT || t.type == TokenType::TK_FULL ||
               t.type == TokenType::TK_INNER || t.type == TokenType::TK_OUTER ||
               t.type == TokenType::TK_CROSS) {
            tok_.skip();
            if (count == 8) return expr_parser_.syntax_error();
            parts[count] = ExpressionParser<D>::canonical_keyword(t);
            length += parts[count++].len;
            t = tok_.peek();
        }

        // Every modifier sequence must end in JOIN. MySQL's STRAIGHT_JOIN is a
        // complete join operator of its own and takes no modifiers.
        const bool straight = mysql_straight_join(t);
        if (count == 8 || (t.type != TokenType::TK_JOIN && (!straight || count)))
            return expr_parser_.syntax_error();
        parts[count] = straight ? StringRef{"STRAIGHT_JOIN", 13} : ExpressionParser<D>::canonical_keyword(t);
        length += parts[count++].len;
        tok_.skip();

        char* value = static_cast<char*>(arena_.allocate(length + count - 1));
        if (!value) return expr_parser_.syntax_error();
        size_t offset = 0;
        for (size_t i = 0; i < count; ++i) {
            if (i) value[offset++] = ' ';
            std::memcpy(value + offset, parts[i].ptr, parts[i].len);
            offset += parts[i].len;
        }
        join->set_value(StringRef{value, static_cast<uint32_t>(offset)});

        // Right table reference
        AstNode* right_ref = parse_table_reference(true);
        if (!right_ref) return expr_parser_.syntax_error();
        join->add_child(right_ref);

        if (!parse_join_condition(join)) return expr_parser_.syntax_error();
        return join;
    }

    // Optional join condition: ON expr or USING (col_list), appended to join.
    bool parse_join_condition(AstNode* join) {
        if (tok_.peek().type == TokenType::TK_ON) {
            tok_.skip();
            AstNode* on_expr = expr_parser_.parse();
            if (!on_expr) { expr_parser_.syntax_error(); return false; }
            join->add_child(on_expr);
        } else if (tok_.peek().type == TokenType::TK_USING) {
            tok_.skip();
            if (tok_.peek().type != TokenType::TK_LPAREN) { expr_parser_.syntax_error(); return false; }
            tok_.skip();
            auto* using_list = make_node(arena_, NodeType::NODE_IDENTIFIER, StringRef{"USING", 5});
            if (!using_list) { expr_parser_.syntax_error(); return false; }
            ChildList using_list_children(using_list);
            while (true) {
                Token col = tok_.next_token();
                if (!mysql_identifier_token(col)) { expr_parser_.syntax_error(); return false; }
                auto* name = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, col,
                    col.source.ptr != col.text.ptr ? FLAG_IDENT_DELIMITED : 0);
                if (!name) { expr_parser_.syntax_error(); return false; }
                using_list_children.add(name);
                if (tok_.peek().type != TokenType::TK_COMMA) break;
                tok_.skip();
            }
            if (tok_.peek().type != TokenType::TK_RPAREN) { expr_parser_.syntax_error(); return false; }
            tok_.skip();
            join->add_child(using_list);
        }
        return true;
    }

    // Parse optional alias (AS name or implicit alias)
    void parse_optional_alias(AstNode* parent, bool from_context = false) {
        Token t = tok_.peek();
        if (starts_json_format(tok_)) return;
        AstNode* alias = nullptr;
        if (t.type == TokenType::TK_AS) {
            tok_.skip();
            if constexpr (D == Dialect::PostgreSQL) {
                if (from_context && tok_.peek().type == TokenType::TK_LPAREN && parent->first_child &&
                    parent->first_child->type == NodeType::NODE_FUNCTION_CALL) {
                    alias = make_node(arena_, NodeType::NODE_ALIAS);
                    if (!alias) { expr_parser_.syntax_error(); return; }
                }
            }
            if (!alias) t = tok_.next_token();
            if constexpr (D == Dialect::PostgreSQL) {
                if (!alias && !pg_column_name(t)) { expr_parser_.syntax_error(); return; }
            } else {
                if (!mysql_identifier_token(t)) { expr_parser_.syntax_error(); return; }
            }
            if (!alias && !is_alias_start(t.type)) { expr_parser_.syntax_error(); return; }
            if (!alias) alias = make_node_from_token(arena_, NodeType::NODE_ALIAS, t,
                t.source.ptr != t.text.ptr ? FLAG_IDENT_DELIMITED : 0);
            if (!alias) { expr_parser_.syntax_error(); return; }
        } else if (is_alias_token(t) && (D != Dialect::PostgreSQL || pg_column_name(t)) &&
                   (D != Dialect::MySQL || mysql_identifier_token(t))) {
            tok_.skip();
            alias = make_node_from_token(arena_, NodeType::NODE_ALIAS, t,
                t.source.ptr != t.text.ptr ? FLAG_IDENT_DELIMITED : 0);
            if (!alias) { expr_parser_.syntax_error(); return; }
        }
        if (!alias) return;
        parent->add_child(alias);
        if constexpr (D == Dialect::PostgreSQL) {
            if (from_context && tok_.peek().type == TokenType::TK_LPAREN) {
                tok_.skip();
                bool typed = false, names_only = false;
                bool function = parent->first_child && parent->first_child->type == NodeType::NODE_FUNCTION_CALL;
                ChildList alias_children(alias);
                while (true) {
                    Token column = tok_.peek();
                    if (!pg_column_name(column)) { expr_parser_.syntax_error(); return; }
                    tok_.skip();
                    AstNode* name = make_identifier(column);
                    if (tok_.peek().type != TokenType::TK_COMMA && tok_.peek().type != TokenType::TK_RPAREN) {
                        if (!function || names_only) { expr_parser_.syntax_error(); return; }
                        StringRef type = expr_parser_.parse_type_name();
                        if (type.empty()) { expr_parser_.syntax_error(); return; }
                        auto* definition = make_node(arena_, NodeType::NODE_FUNCTION_COLUMN);
                        if (!definition) { expr_parser_.syntax_error(); return; }
                        definition->add_child(name);
                        definition->add_child(make_node(arena_, NodeType::NODE_TYPE_NAME, type));
                        alias_children.add(definition); typed = true;
                    } else {
                        if (typed || alias->value().empty()) { expr_parser_.syntax_error(); return; }
                        names_only = true; alias_children.add(name);
                    }
                    if (tok_.peek().type != TokenType::TK_COMMA) break;
                    tok_.skip();
                }
                if (tok_.peek().type != TokenType::TK_RPAREN) { expr_parser_.syntax_error(); return; }
                tok_.skip();
            }
        }
    }

    // Check if a token can start a JOIN
    static bool is_join_start(TokenType type) {
        return type == TokenType::TK_JOIN || type == TokenType::TK_INNER ||
               type == TokenType::TK_LEFT || type == TokenType::TK_RIGHT ||
               type == TokenType::TK_FULL || type == TokenType::TK_OUTER ||
               type == TokenType::TK_CROSS || type == TokenType::TK_NATURAL;
    }

    // MySQL `t1 STRAIGHT_JOIN t2`: an inner join that reads t1 first.
    static bool mysql_straight_join(const Token& token) {
        return D == Dialect::MySQL && ExpressionParser<D>::keyword(token, "STRAIGHT_JOIN");
    }

    static bool starts_json_format(Tokenizer<D> tokenizer) {
        if constexpr (D == Dialect::PostgreSQL) {
            if (ExpressionParser<D>::keyword(tokenizer.peek(), "FORMAT")) {
                tokenizer.skip();
                return ExpressionParser<D>::keyword(tokenizer.peek(), "JSON");
            }
        }
        return false;
    }

    static bool is_alias_token(const Token& token) {
        if constexpr (D == Dialect::MySQL) {
            if (ExpressionParser<D>::keyword(token, "WINDOW") ||
                ExpressionParser<D>::keyword(token, "LATERAL") || mysql_index_hint_start(token)) return false;
        }
        if constexpr (D == Dialect::PostgreSQL) {
            if (!pg_column_label(token)) return false;
            if (ExpressionParser<D>::keyword(token, "WINDOW") ||
                ExpressionParser<D>::keyword(token, "FILTER") ||
                ExpressionParser<D>::keyword(token, "LATERAL") ||
                ExpressionParser<D>::keyword(token, "TABLESAMPLE") ||
                ExpressionParser<D>::keyword(token, "REPEATABLE")) return false;
        }
        return is_alias_start(token.type);
    }

    // Check if a token can start an implicit alias (identifier-like, not a clause keyword)
    static bool is_alias_start(TokenType type) {
        if (type == TokenType::TK_IDENTIFIER) return true;
        // Some keywords are NOT valid alias starts because they start clauses
        switch (type) {
            case TokenType::TK_FROM:
            case TokenType::TK_WHERE:
            case TokenType::TK_GROUP:
            case TokenType::TK_HAVING:
            case TokenType::TK_ORDER:
            case TokenType::TK_LIMIT:
            case TokenType::TK_OFFSET:
            case TokenType::TK_FETCH:
            case TokenType::TK_FOR:
            case TokenType::TK_INTO:
            case TokenType::TK_JOIN:
            case TokenType::TK_INNER:
            case TokenType::TK_LEFT:
            case TokenType::TK_RIGHT:
            case TokenType::TK_FULL:
            case TokenType::TK_OUTER:
            case TokenType::TK_CROSS:
            case TokenType::TK_NATURAL:
            case TokenType::TK_ON:
            case TokenType::TK_USING:
            case TokenType::TK_UNION:
            case TokenType::TK_INTERSECT:
            case TokenType::TK_EXCEPT:
            case TokenType::TK_SEMICOLON:
            case TokenType::TK_RPAREN:
            case TokenType::TK_LPAREN:
            case TokenType::TK_EOF:
            case TokenType::TK_COMMA:
            case TokenType::TK_SET:
            case TokenType::TK_LOCK:
            case TokenType::TK_UNLOCK:
            case TokenType::TK_VALUES:
            case TokenType::TK_SELECT:
            case TokenType::TK_DEFAULT:
            case TokenType::TK_RETURNING:
            case TokenType::TK_CONFLICT:
            case TokenType::TK_DO:
            case TokenType::TK_NOTHING:
            case TokenType::TK_DUPLICATE:
            case TokenType::TK_OVER:
            case TokenType::TK_WITH:
            case TokenType::TK_PARTITION:
            case TokenType::TK_REPLACE:
                return false;
            default:
                return true;  // Keywords not in the blocklist can be implicit aliases
        }
    }

private:
    // The join an ON/USING after a complete join belongs to (see
    // parse_mysql_table_list), or nullptr.
    static AstNode* open_join(AstNode* list) {
        AstNode* open = nullptr;
        for (AstNode* entry = list->first_child ? list->first_child->next_sibling : nullptr; entry;
             entry = entry->next_sibling) {
            // A comma entry closes every earlier join. So does a NATURAL join
            // that took a condition: MySQL gives that condition to an
            // earlier join (`a LEFT JOIN b NATURAL JOIN c ON x` is
            // `a LEFT JOIN (b NATURAL JOIN c) ON x`), a reading this flat
            // list does not hold, so such a list is not nested further.
            if (entry->type != NodeType::NODE_JOIN_CLAUSE ||
                (natural_join(entry) && entry->first_child && entry->first_child->next_sibling))
                open = nullptr;
            else if (entry->first_child && !entry->first_child->next_sibling &&
                     !natural_join(entry)) open = entry;
        }
        return open;
    }

    static bool natural_join(const AstNode* join) {
        const StringRef type = join->value();  // canonical spelling
        return type.len >= 7 && std::memcmp(type.ptr, "NATURAL", 7) == 0;
    }

    // The joins of a list that holds a group (written or from nesting) must
    // be complete as MySQL requires: a LEFT/RIGHT join has a condition and a
    // NATURAL join has none. DUAL is no table reference there. Lists without
    // groups keep the reading they always had.
    static bool complete_nested_list(const AstNode* list) {
        for (const AstNode* entry = list->first_child; entry; entry = entry->next_sibling) {
            const AstNode* table = entry;
            if (entry->type == NodeType::NODE_JOIN_CLAUSE) {
                table = entry->first_child;
                if (!table) return false;
                const bool condition = table->next_sibling != nullptr;
                const StringRef type = entry->value();
                const bool outer = (type.len >= 4 && std::memcmp(type.ptr, "LEFT", 4) == 0) ||
                                   (type.len >= 5 && std::memcmp(type.ptr, "RIGHT", 5) == 0);
                if (natural_join(entry) ? condition : (outer && !condition)) return false;
            }
            if (table->type == NodeType::NODE_MYSQL_TABLE_GROUP) {
                if ((table->flags & 1) && !complete_nested_list(table)) return false;
            } else if (dual(table)) return false;
        }
        return true;
    }

    static bool dual(const AstNode* ref) {
        const AstNode* name = ref->type == NodeType::NODE_TABLE_REF ? ref->first_child : nullptr;
        return name && name->type == NodeType::NODE_IDENTIFIER && !(name->flags & FLAG_IDENT_DELIMITED) &&
               name->value().equals_ci("DUAL", 4);
    }

    static bool holds_group(const AstNode* list) {
        for (const AstNode* entry = list->first_child; entry; entry = entry->next_sibling) {
            const AstNode* table = entry->type == NodeType::NODE_JOIN_CLAUSE ? entry->first_child : entry;
            if (table && table->type == NodeType::NODE_MYSQL_TABLE_GROUP) return true;
        }
        return false;
    }

    bool on_duplicate() const {
        auto look = tok_;
        look.skip();
        return ExpressionParser<D>::keyword(look.peek(), "DUPLICATE");
    }

    static bool mysql_index_hint_start(const Token& token) {
        return ExpressionParser<D>::keyword(token, "USE") ||
            ExpressionParser<D>::keyword(token, "FORCE") || ExpressionParser<D>::keyword(token, "IGNORE");
    }

    bool parse_mysql_name_list(AstNode* parent, bool allow_empty, StringRef* closing = nullptr) {
        if (tok_.peek().type == TokenType::TK_RPAREN) {
            if (!allow_empty) return false;
        } else {
            ChildList parent_children(parent);
            do {
                Token name = tok_.next_token();
                if (!mysql_identifier_token(name) &&
                    !(parent->type == NodeType::NODE_MYSQL_INDEX_HINT && ExpressionParser<D>::keyword(name, "PRIMARY")))
                    return false;
                auto* item = make_identifier(name);
                if (!item) return false;
                parent_children.add(item);
                if (!take(TokenType::TK_COMMA)) break;
            } while (true);
        }
        const auto end = tok_.peek();
        if (!take(TokenType::TK_RPAREN)) return false;
        if (closing) *closing = end.source;
        return true;
    }

    bool parse_mysql_derived_alias(AstNode* ref) {
        parse_optional_alias(ref, true);
        auto* alias = ref->first_child ? ref->first_child->next_sibling : nullptr;
        if (!alias || alias->type != NodeType::NODE_ALIAS) return false;
        if (take(TokenType::TK_LPAREN) && !parse_mysql_name_list(alias, false)) return false;
        return true;
    }

    AstNode* parse_mysql_index_hint() {
        Token action = tok_.next_token();
        StringRef kind = ExpressionParser<D>::keyword(action, "USE") ? StringRef{"USE", 3} :
            ExpressionParser<D>::keyword(action, "FORCE") ? StringRef{"FORCE", 5} : StringRef{"IGNORE", 6};
        auto* hint = make_node(arena_, NodeType::NODE_MYSQL_INDEX_HINT, kind);
        if (!hint) return expr_parser_.syntax_error();
        if (take(TokenType::TK_KEY)) hint->flags |= 1;
        else if (!take(TokenType::TK_INDEX)) return expr_parser_.syntax_error();
        if (take(TokenType::TK_FOR)) {
            if (take(TokenType::TK_JOIN)) hint->flags |= 2;
            else {
                if (take(TokenType::TK_ORDER)) hint->flags |= 4;
                else if (take(TokenType::TK_GROUP)) hint->flags |= 8;
                else return expr_parser_.syntax_error();
                if (!take(TokenType::TK_BY)) return expr_parser_.syntax_error();
            }
        }
        if (!take(TokenType::TK_LPAREN) || !parse_mysql_name_list(hint, kind.equals_ci("USE", 3)))
            return expr_parser_.syntax_error();
        return hint;
    }

    bool take(TokenType type) {
        if (tok_.peek().type != type) return false;
        tok_.skip(); return true;
    }
    AstNode* parse_pg_from() {
        auto* from = make_node(arena_, NodeType::NODE_FROM_CLAUSE);
        if (!from) return expr_parser_.syntax_error();
        ChildList from_children(from);
        while (true) {
            auto* item = parse_pg_joined();
            if (!item) return expr_parser_.syntax_error();
            from_children.add(item);
            if (!take(TokenType::TK_COMMA)) break;
        }
        // Preserve the execution engine's established representation for a
        // single simple join chain. Comma items retain their own join scope.
        if (from->first_child && !from->first_child->next_sibling && flattenable(from->first_child)) {
            auto* tree = from->first_child; from->first_child = nullptr;
            flatten_join(from, tree);
        }
        return from;
    }
    // A join chain over table references, without USING aliases. Iterative:
    // the chain is as long as the statement makes it.
    static bool flattenable(const AstNode* node) {
        for (; node->type == NodeType::NODE_PG_JOIN_TREE; node = node->first_child) {
            const auto* right = node->first_child->next_sibling;
            const auto* qual = right->next_sibling;
            if (right->type != NodeType::NODE_TABLE_REF ||
                (qual && qual->type == NodeType::NODE_PG_JOIN_USING && !qual->value().empty())) return false;
        }
        return node->type == NodeType::NODE_TABLE_REF;
    }
    // Appends the chain's table and then its joins, innermost first. The
    // spine is threaded through next_sibling in reverse instead of recursing.
    static void flatten_join(AstNode* from, AstNode* node) {
        AstNode* joins = nullptr;  // innermost join first
        while (node->type == NodeType::NODE_PG_JOIN_TREE) {
            auto* left = node->first_child;
            auto* right = left->next_sibling;
            left->next_sibling = nullptr;
            node->type = NodeType::NODE_JOIN_CLAUSE; node->first_child = right;
            if (right->next_sibling && right->next_sibling->type == NodeType::NODE_PG_JOIN_USING) {
                auto* qual = right->next_sibling; qual->type = NodeType::NODE_IDENTIFIER;
                qual->value_ptr = "USING"; qual->value_len = 5;
            }
            node->next_sibling = joins;
            joins = node;
            node = left;
        }
        ChildList children(from);
        children.add(node);
        while (joins) {
            AstNode* next = joins->next_sibling;
            joins->next_sibling = nullptr;
            children.add(joins);
            joins = next;
        }
    }
    AstNode* parse_pg_joined() {
        ParseDepthGuard<D> depth(tok_);
        if (!depth) return nullptr;
        auto* left = parse_table_reference(true);
        if (!left) return expr_parser_.syntax_error();
        // The join tree grows left-deep without recursion. A chain over table
        // references is flattened (parse_pg_from); any other tree deeper than
        // kMaxAstDepth is refused after the parse.
        while (is_join_start(tok_.peek().type)) {
            Token start = tok_.peek();
            bool natural = take(TokenType::TK_NATURAL);
            bool cross = !natural && take(TokenType::TK_CROSS);
            if (!cross) {
                if (take(TokenType::TK_LEFT) || take(TokenType::TK_RIGHT) || take(TokenType::TK_FULL))
                    take(TokenType::TK_OUTER);
                else take(TokenType::TK_INNER);
            }
            Token end = tok_.peek();
            if (!take(TokenType::TK_JOIN)) return expr_parser_.syntax_error();
            auto* right = (natural || cross) ? parse_table_reference(true) : parse_pg_joined();
            if (!right) return expr_parser_.syntax_error();
            AstNode* qual = nullptr;
            if (!natural && !cross) {
                if (take(TokenType::TK_ON)) {
                    qual = expr_parser_.parse_complete();
                    if (!qual || qual->type == NodeType::NODE_ASTERISK) return expr_parser_.syntax_error();
                } else if (take(TokenType::TK_USING)) {
                    if (!take(TokenType::TK_LPAREN)) return expr_parser_.syntax_error();
                    qual = make_node(arena_, NodeType::NODE_PG_JOIN_USING);
                    if (!qual) return expr_parser_.syntax_error();
                    ChildList qual_children(qual);
                    do {
                        auto col = tok_.next_token();
                        if (!pg_column_name(col)) return expr_parser_.syntax_error();
                        qual_children.add(make_identifier(col));
                    } while (take(TokenType::TK_COMMA));
                    if (!take(TokenType::TK_RPAREN)) return expr_parser_.syntax_error();
                    if (take(TokenType::TK_AS)) {
                        auto alias = tok_.next_token();
                        if (!pg_column_name(alias)) return expr_parser_.syntax_error();
                        qual->set_value(alias.text);
                        qual->set_source(alias.source);
                        if (alias.source.ptr != alias.text.ptr) qual->flags |= FLAG_IDENT_DELIMITED;
                    }
                } else return expr_parser_.syntax_error();
            }
            auto* join = make_node(arena_, NodeType::NODE_PG_JOIN_TREE,
                {start.text.ptr, static_cast<uint32_t>(end.text.ptr + end.text.len - start.text.ptr)});
            if (!join) return expr_parser_.syntax_error();
            join->add_child(left); join->add_child(right); join->add_child(qual); left = join;
        }
        return left;
    }
    AstNode* parse_sample() {
        tok_.skip();
        auto* node = make_node(arena_, NodeType::NODE_PG_TABLESAMPLE);
        auto* name = make_node(arena_, NodeType::NODE_QUALIFIED_NAME);
        auto* args = make_node(arena_, NodeType::NODE_TUPLE);
        if (!node || !name || !args) return expr_parser_.syntax_error();
        auto token = tok_.next_token();
        const bool qualified = tok_.peek().type == TokenType::TK_DOT;
        if (!(qualified ? pg_column_name(token) : pg_type_function_name(token)))
            return expr_parser_.syntax_error();
        name->add_child(make_identifier(token));
        ChildList name_children(name);
        while (take(TokenType::TK_DOT)) {
            token = tok_.next_token();
            if (!pg_column_label(token)) return expr_parser_.syntax_error();
            name_children.add(make_identifier(token));
        }
        if (!take(TokenType::TK_LPAREN)) return expr_parser_.syntax_error();
        ChildList args_children(args);
        do {
            auto* arg = expr_parser_.parse_complete();
            if (!arg || arg->type == NodeType::NODE_ASTERISK) return expr_parser_.syntax_error();
            args_children.add(arg);
        } while (take(TokenType::TK_COMMA));
        if (!take(TokenType::TK_RPAREN)) return expr_parser_.syntax_error();
        node->add_child(name); node->add_child(args);
        if (ExpressionParser<D>::keyword(tok_.peek(), "REPEATABLE")) {
            tok_.skip(); if (!take(TokenType::TK_LPAREN)) return expr_parser_.syntax_error();
            auto* repeat = expr_parser_.parse_complete();
            if (!repeat || repeat->type == NodeType::NODE_ASTERISK || !take(TokenType::TK_RPAREN))
                return expr_parser_.syntax_error();
            node->add_child(repeat);
        }
        return node;
    }
    AstNode* parse_rows_from() {
        tok_.skip(); tok_.skip();
        if (!take(TokenType::TK_LPAREN)) return expr_parser_.syntax_error();
        auto* ref = make_node(arena_, NodeType::NODE_TABLE_REF);
        auto* rows = make_node(arena_, NodeType::NODE_PG_ROWS_FROM);
        if (!ref || !rows) return expr_parser_.syntax_error();
        ChildList rows_children(rows);
        do {
            auto* item = parse_table_reference(true);
            if (!item || item->type != NodeType::NODE_TABLE_REF || !item->first_child ||
                item->first_child->type != NodeType::NODE_FUNCTION_CALL) return expr_parser_.syntax_error();
            auto* alias = item->first_child->next_sibling;
            if (alias && (alias->type != NodeType::NODE_ALIAS || !alias->value().empty()))
                return expr_parser_.syntax_error();
            rows_children.add(item);
        } while (take(TokenType::TK_COMMA));
        if (!take(TokenType::TK_RPAREN)) return expr_parser_.syntax_error();
        ref->add_child(rows);
        if (take(TokenType::TK_WITH)) {
            if (!ExpressionParser<D>::keyword(tok_.peek(), "ORDINALITY")) return expr_parser_.syntax_error();
            tok_.skip(); auto* ord = make_node(arena_, NodeType::NODE_ORDINALITY);
            if (!ord) return expr_parser_.syntax_error();
            ref->add_child(ord);
        }
        parse_optional_alias(ref, true);
        return ref;
    }
    AstNode* make_identifier(const Token& token) {
        AstNode* node = make_node_from_token(arena_, NodeType::NODE_IDENTIFIER, token);
        if (!node) return expr_parser_.syntax_error();
        if (node && token.type == TokenType::TK_IDENTIFIER && token.source.ptr != token.text.ptr)
            node->flags |= FLAG_IDENT_DELIMITED;
        return node;
    }

    Tokenizer<D>& tok_;
    Arena& arena_;
    ExpressionParser<D>& expr_parser_;
    SubqueryParseCallback<D> subquery_cb_ = nullptr;
};

} // namespace sql_parser

#endif // SQL_PARSER_TABLE_REF_PARSER_H
