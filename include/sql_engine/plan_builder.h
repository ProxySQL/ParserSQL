// plan_builder.h — AST-to-logical-plan translation
//
// PlanBuilder<D> translates a parsed SELECT statement AST into a tree of
// PlanNode objects (arena-allocated). The translation follows standard
// SQL clause ordering:
//
//   FROM   → Scan nodes (one per table), joined via Join nodes
//   WHERE  → Filter node above the scan/join subtree
//   GROUP BY → Aggregate node with group-by expressions
//   HAVING → Filter node above Aggregate
//   SELECT → Project node with expression list and aliases
//   DISTINCT → Distinct node above Project
//   ORDER BY → Sort node with key expressions and directions
//   LIMIT  → Limit node with count and offset
//
// Also handles compound queries (UNION/INTERSECT/EXCEPT) via SetOp nodes.
// Currently supports SELECT statements only; returns nullptr for others.

#ifndef SQL_ENGINE_PLAN_BUILDER_H
#define SQL_ENGINE_PLAN_BUILDER_H

#include "sql_engine/plan_node.h"
#include "sql_engine/engine_depth.h"
#include "sql_engine/catalog.h"
#include "sql_parser/ast.h"
#include "sql_parser/common.h"
#include "sql_parser/arena.h"
#include <cstring>
#include <vector>
#include <limits>

namespace sql_engine {

template <sql_parser::Dialect D>
class PlanBuilder {
public:
    PlanBuilder(const Catalog& catalog, sql_parser::Arena& arena)
        : catalog_(catalog), arena_(arena) { arena_.throw_on_exhaustion(); }

    // Build a logical plan from a parsed statement AST.
    // Returns nullptr for non-SELECT statements.
    // Throws for a statement nested too deeply for the engine (see
    // engine_depth.h) and when the arena runs out.
    PlanNode* build(const sql_parser::AstNode* stmt_ast) {
        if (!stmt_ast) return nullptr;
        if (ast_engine_depth_exceeds(stmt_ast)) engine_too_deep();
        if (has_unsupported_query_feature(stmt_ast)) return nullptr;

        PlanNode* plan = nullptr;
        if (stmt_ast->type == sql_parser::NodeType::NODE_SELECT_STMT) {
            plan = build_select(stmt_ast);
        } else if (stmt_ast->type == sql_parser::NodeType::NODE_COMPOUND_QUERY) {
            plan = build_compound(stmt_ast);
        } else if (stmt_ast->type == sql_parser::NodeType::NODE_CTE) {
            plan = build_cte(stmt_ast);
        }
        if (plan_depth_exceeds(plan)) engine_plan_too_deep();
        return plan;
    }

    static bool supports_query_features(const sql_parser::AstNode* ast) {
        return ast && !has_unsupported_query_feature(ast);
    }

    // DML owns its VALUES rows; all expression/query restrictions still apply.
    static bool supports_dml_features(const sql_parser::AstNode* ast) {
        return ast && !has_unsupported_query_feature(ast, true, true);
    }

private:
    const Catalog& catalog_;
    sql_parser::Arena& arena_;

    static bool has_unsupported_query_feature(const sql_parser::AstNode* node, bool root = true,
                                               bool dml_values = false) {
        using sql_parser::NodeType;
        switch (node->type) {
            case NodeType::NODE_ALIAS:
                if constexpr (D == sql_parser::Dialect::MySQL) {
                    if (node->first_child) return true; // Derived column renaming needs engine support.
                }
                break;
            case NodeType::NODE_MYSQL_LOCK_TARGETS:
            case NodeType::NODE_MYSQL_PARTITION_SELECTION:
            case NodeType::NODE_MYSQL_INDEX_HINT:
                return true;
            case NodeType::NODE_QUALIFIED_NAME:
                // The local resolver combines only table.column; it would
                // otherwise silently drop the final part of db.table.column.
                if constexpr (D == sql_parser::Dialect::MySQL) {
                    if (node->first_child && node->first_child->next_sibling &&
                        node->first_child->next_sibling->next_sibling) return true;
                }
                break;
            // PG_CONT_EXPRESSION_GUARD
            case NodeType::NODE_LITERAL_STRING:
                if constexpr (D == sql_parser::Dialect::PostgreSQL) {
                    // AST strings retain lexical escapes. Until evaluation
                    // decodes E literals, their raw contents are not SQL values.
                    const auto source = node->source();
                    if (source.len >= 2 && (source.ptr[0] == 'E' || source.ptr[0] == 'e') &&
                        source.ptr[1] == '\'') return true;
                }
                break;
            case NodeType::NODE_LITERAL_BIT:
            case NodeType::NODE_LITERAL_HEX:
                if constexpr (D == sql_parser::Dialect::PostgreSQL) return true;
                break;
            case NodeType::NODE_LITERAL_UNICODE_STRING: // body not decoded
                return true;
            case NodeType::NODE_LITERAL_INT:
            case NodeType::NODE_LITERAL_FLOAT:
                // Evaluation reads decimal digits only; PostgreSQL's 0x/0o/0b
                // and `_`-separated spellings are not decoded.
                if constexpr (D == sql_parser::Dialect::PostgreSQL) {
                    const auto value = node->value();
                    if (value.equals_ci("TRUE", 4) || value.equals_ci("FALSE", 5)) break;
                    for (uint32_t i = 0; i < value.len; ++i) {
                        const char c = value.ptr[i];
                        if (!((c >= '0' && c <= '9') || c == '.' || c == 'e' || c == 'E' ||
                              c == '+' || c == '-')) return true;
                    }
                }
                break;
            case NodeType::NODE_PG_VARIADIC_ARGUMENT:
            case NodeType::NODE_PG_ARRAY_SLICE:
            case NodeType::NODE_PG_PATTERN_PREDICATE:
            case NodeType::NODE_PG_POSITION:
            case NodeType::NODE_PG_OVERLAY:
            case NodeType::NODE_PG_JSON_PREDICATE:
            case NodeType::NODE_PG_NULL_TREATMENT:
            case NodeType::NODE_PG_BETWEEN:
            case NodeType::NODE_PG_IS_PREDICATE:
                return true;
            // PG_CONT_QUERY_GUARD
            case NodeType::NODE_PG_EXPLAIN_OPTION:
            case NodeType::NODE_PG_JOIN_TREE:
            case NodeType::NODE_PG_TABLE_GROUP:
            case NodeType::NODE_PG_JOIN_USING:
            case NodeType::NODE_PG_TABLESAMPLE:
            case NodeType::NODE_PG_ROWS_FROM:
            case NodeType::NODE_PG_SORT_USING:
            case NodeType::NODE_PG_SELECT_INTO:
            case NodeType::NODE_PG_ROW_LOCK:
                return true;
            // PG_GAPS_EXPRESSION_GUARD
            case NodeType::NODE_PG_EXTRACT:
            case NodeType::NODE_PG_SUBSTRING:
            case NodeType::NODE_PG_TIME_ZONE:
            case NodeType::NODE_PG_INTERVAL:
            case NodeType::NODE_PG_TRIM:
            case NodeType::NODE_PG_ARRAY_QUERY:
            case NodeType::NODE_PG_QUANTIFIED_OPERAND:
            case NodeType::NODE_PG_NORMALIZE:
                return true;
            // PG_GAPS_DML_GUARD
            case NodeType::NODE_MERGE_STMT:
            case NodeType::NODE_CTE_SEARCH:
            case NodeType::NODE_CTE_CYCLE:
            case NodeType::NODE_PG_DML_CLAUSE:
            case NodeType::NODE_PG_RETURNING_OPTIONS:
                return true;
            case NodeType::NODE_INSERT_STMT:
            case NodeType::NODE_UPDATE_STMT:
            case NodeType::NODE_DELETE_STMT:
                if (!root) return true; // A modifying CTE must never be materialized as a query.
                break;
            // PG_GAPS_DDL_GUARD
            case NodeType::NODE_PG_COMMAND_STMT:
            case NodeType::NODE_PG_DDL_STMT:
            case NodeType::NODE_PG_DDL_CLAUSE:
            case NodeType::NODE_PG_DDL_LIST:
            case NodeType::NODE_PG_DDL_SYNTAX:
                return true;
            // PG_GAPS_QUERY_GUARD
            case NodeType::NODE_LIMIT_CLAUSE: {
                int64_t value;
                const auto* count = node->first_child;
                if (!read_limit_literal(count, -1, value)) return true;
                const auto* offset = count->next_sibling;
                if (offset && (!read_limit_literal(offset, 0, value) || offset->next_sibling)) return true;
                break;
            }
            case NodeType::NODE_TABLE_REF:
                if (node->flags & (sql_parser::FLAG_TABLE_ONLY | sql_parser::FLAG_TABLE_INHERIT)) return true;
                break;
            case NodeType::NODE_GROUPING_SET:
            case NodeType::NODE_OFFSET_CLAUSE:
            case NodeType::NODE_FETCH_CLAUSE:
            case NodeType::NODE_ORDINALITY:
            case NodeType::NODE_FUNCTION_COLUMN:
                return true;
            case NodeType::NODE_GROUP_BY_CLAUSE:
                if (!node->value().empty()) return true;
                break;
            // PG_GAPS_JSON_XML_GUARD
            case NodeType::NODE_PG_JSON_XML:
            case NodeType::NODE_PG_JSON_XML_SYNTAX:
                return true;
            case NodeType::NODE_CTE:
                // Nested WITH requires its own materialization scope, which
                // neither build_cte nor the subquery executor implements.
                if (!root || (node->flags & sql_parser::FLAG_CTE_RECURSIVE)) return true;
                break;
            case NodeType::NODE_CTE_DEFINITION:
                if (node->flags & (sql_parser::FLAG_CTE_MATERIALIZED |
                    sql_parser::FLAG_CTE_NOT_MATERIALIZED)) return true;
                break;
            case NodeType::NODE_CTE_COLUMNS:
            case NodeType::NODE_TABLE_QUERY:
                return true;
            case NodeType::NODE_VALUES_ROW:
                if (node->flags & sql_parser::FLAG_VALUES_EXPLICIT_ROW) return true;
                break;
            case NodeType::NODE_LOCKING_CLAUSE:
                if (!node->value().empty()) return true;
                break;
            case NodeType::NODE_VALUES_CLAUSE:
                if (!dml_values) return true;
                break;
            case NodeType::NODE_BINARY_OP:
            case NodeType::NODE_UNARY_OP:
                if (node->flags & sql_parser::FLAG_PG_OPERATOR) return true;
                break;
            case NodeType::NODE_NAMED_ARGUMENT:
            case NodeType::NODE_TYPE_CAST:
            case NodeType::NODE_MYSQL_CHARSET_LITERAL:
            case NodeType::NODE_MYSQL_COLLATE:
            case NodeType::NODE_MYSQL_LIKE_ESCAPE:
            case NodeType::NODE_MYSQL_CONVERT:
            case NodeType::NODE_MYSQL_INSERT_ALIAS:
            case NodeType::NODE_MYSQL_JSON_AGGREGATE:
            case NodeType::NODE_MYSQL_JSON_AGG_ARGUMENT:
            case NodeType::NODE_MYSQL_CREATE_LIKE:
            case NodeType::NODE_MYSQL_CREATE_QUERY:
            case NodeType::NODE_MYSQL_PARTITION_CLAUSE:
            case NodeType::NODE_MYSQL_PARTITION_DEF:
            case NodeType::NODE_MYSQL_PARTITION_ACTION:
            case NodeType::NODE_MYSQL_PARTITION_NAMES:
            case NodeType::NODE_MYSQL_CREATE_TABLE:
            case NodeType::NODE_MYSQL_ALTER_TABLE:
            case NodeType::NODE_MYSQL_COLUMN_DEF:
            case NodeType::NODE_MYSQL_DDL_CLAUSE:
            case NodeType::NODE_MYSQL_DDL_LIST:
            case NodeType::NODE_MYSQL_DDL_SYNTAX:
            case NodeType::NODE_MYSQL_ALTER_ACTIONS:
            case NodeType::NODE_MYSQL_JSON_TABLE:
            case NodeType::NODE_MYSQL_JSON_TABLE_COLUMNS:
            case NodeType::NODE_MYSQL_JSON_TABLE_COLUMN:
            case NodeType::NODE_MYSQL_JSON_TABLE_NESTED:
            case NodeType::NODE_MYSQL_JSON_TABLE_RESPONSE:
            case NodeType::NODE_MYSQL_JSON_TABLE_LITERAL:
            case NodeType::NODE_MYSQL_CREATE_PROCEDURE:
            case NodeType::NODE_MYSQL_PROCEDURE_PARAMS:
            case NodeType::NODE_MYSQL_PROCEDURE_PARAM:
            case NodeType::NODE_MYSQL_PROCEDURE_CHARACTERISTIC:
            case NodeType::NODE_MYSQL_PROCEDURE_BLOCK:
            case NodeType::NODE_MYSQL_OPTIMIZER_HINT:
            case NodeType::NODE_MYSQL_EXPLAIN_INTO:
            case NodeType::NODE_MYSQL_TABLE_GROUP:
            case NodeType::NODE_MYSQL_TEMPORAL_LITERAL:
            case NodeType::NODE_MYSQL_BINARY_CAST:
            case NodeType::NODE_MYSQL_JSON_VALUE:
            case NodeType::NODE_PG_COLLATION_FOR:
            case NodeType::NODE_MYSQL_INTERVAL:
            case NodeType::NODE_MYSQL_TRIM:
            case NodeType::NODE_MYSQL_POSITION:
            case NodeType::NODE_MYSQL_CHAR_USING:
            case NodeType::NODE_MYSQL_EXTRACT:
            case NodeType::NODE_MYSQL_SUBSTRING:
            case NodeType::NODE_MYSQL_MATCH:
            case NodeType::NODE_MYSQL_JSON_EXTRACT:
            case NodeType::NODE_MYSQL_GROUP_CONCAT:
            case NodeType::NODE_MYSQL_SEPARATOR:
            case NodeType::NODE_DISTINCT_ON:
            case NodeType::NODE_AGGREGATE_ORDER_BY:
            case NodeType::NODE_AGGREGATE_FILTER:
            case NodeType::NODE_LATERAL:
            case NodeType::NODE_WINDOW_CLAUSE:
            case NodeType::NODE_WINDOW_REFERENCE:
            case NodeType::NODE_WINDOW_FRAME:
                return true;
            case NodeType::NODE_FUNCTION_CALL:
                if (node->flags & (sql_parser::FLAG_FUNCTION_TABLE | sql_parser::FLAG_FUNCTION_DISTINCT |
                    sql_parser::FLAG_FUNCTION_ALL | sql_parser::FLAG_FUNCTION_QUALIFIED |
                    sql_parser::FLAG_FUNCTION_WITHIN_GROUP | sql_parser::FLAG_FUNCTION_MYSQL_SPACE)) return true;
                break;
            case NodeType::NODE_ORDER_BY_ITEM:
                if (node->flags & sql_parser::FLAG_ORDER_NULLS) return true;
                break;
            default: break;
        }
        for (const auto* child = node->first_child; child; child = child->next_sibling)
            if (has_unsupported_query_feature(child, false, dml_values)) return true;
        return false;
    }

    // Helper: find first child of given type
    static const sql_parser::AstNode* find_child(const sql_parser::AstNode* node,
                                                   sql_parser::NodeType type) {
        for (const sql_parser::AstNode* c = node->first_child; c; c = c->next_sibling) {
            if (c->type == type) return c;
        }
        return nullptr;
    }

    // Helper: count children of a node
    static uint16_t count_children(const sql_parser::AstNode* node) {
        uint16_t n = 0;
        for (const sql_parser::AstNode* c = node->first_child; c; c = c->next_sibling) ++n;
        return n;
    }

    // Helper: check if SELECT has DISTINCT option (MySQL also spells it DISTINCTROW)
    static bool has_distinct(const sql_parser::AstNode* select_ast) {
        const sql_parser::AstNode* opts = find_child(select_ast, sql_parser::NodeType::NODE_SELECT_OPTIONS);
        if (!opts) return false;
        for (const sql_parser::AstNode* c = opts->first_child; c; c = c->next_sibling) {
            if (c->type == sql_parser::NodeType::NODE_IDENTIFIER) {
                sql_parser::StringRef val = c->value();
                if (val.equals_ci("DISTINCT", 8) || val.equals_ci("DISTINCTROW", 11)) return true;
            }
        }
        return false;
    }

    // Determine join type from the NODE_JOIN_CLAUSE value text
    static uint8_t parse_join_type(const sql_parser::AstNode* join_clause) {
        sql_parser::StringRef val = join_clause->value();
        if (val.len == 0) return JOIN_INNER;

        // Check for keywords in the join type text
        // The value spans from the first modifier to JOIN, e.g. "LEFT JOIN", "CROSS JOIN"
        if (contains_ci(val, "CROSS", 5)) return JOIN_CROSS;
        if (contains_ci(val, "LEFT", 4))  return JOIN_LEFT;
        if (contains_ci(val, "RIGHT", 5)) return JOIN_RIGHT;
        if (contains_ci(val, "FULL", 4))  return JOIN_FULL;
        // INNER JOIN or just JOIN
        return JOIN_INNER;
    }

    // Check if an expression is a window function (NODE_WINDOW_FUNCTION)
    static bool is_window_function(const sql_parser::AstNode* expr) {
        if (!expr) return false;
        return expr->type == sql_parser::NodeType::NODE_WINDOW_FUNCTION;
    }

    // Check if SELECT list contains any window functions
    static bool has_window_functions(const sql_parser::AstNode* select_ast) {
        const sql_parser::AstNode* items = find_child(select_ast, sql_parser::NodeType::NODE_SELECT_ITEM_LIST);
        if (!items) return false;
        for (const sql_parser::AstNode* item = items->first_child; item; item = item->next_sibling) {
            if (item->first_child && is_window_function(item->first_child)) return true;
        }
        return false;
    }

    // Check if an expression (or any descendant) contains an aggregate function call.
    // Does NOT recurse into subqueries -- aggregates inside subqueries belong
    // to the subquery's own aggregation, not the outer query.
    // Does NOT recurse into window functions -- aggregates inside OVER() are
    // handled by the window operator, not the aggregate operator.
    static bool has_aggregate(const sql_parser::AstNode* expr) {
        if (!expr) return false;
        // Do not recurse into subqueries
        if (expr->type == sql_parser::NodeType::NODE_SUBQUERY) return false;
        // Do not recurse into window functions - aggregates inside OVER()
        // belong to the window operator
        if (expr->type == sql_parser::NodeType::NODE_WINDOW_FUNCTION) return false;
        if (expr->type == sql_parser::NodeType::NODE_FUNCTION_CALL) {
            sql_parser::StringRef name = expr->value();
            if (name.equals_ci("COUNT", 5) || name.equals_ci("SUM", 3) ||
                name.equals_ci("AVG", 3) || name.equals_ci("MIN", 3) ||
                name.equals_ci("MAX", 3)) {
                return true;
            }
        }
        for (const sql_parser::AstNode* c = expr->first_child; c; c = c->next_sibling) {
            if (has_aggregate(c)) return true;
        }
        return false;
    }

    static bool contains_ci(sql_parser::StringRef haystack, const char* needle, uint32_t nlen) {
        if (haystack.len < nlen) return false;
        for (uint32_t i = 0; i <= haystack.len - nlen; ++i) {
            bool match = true;
            for (uint32_t j = 0; j < nlen; ++j) {
                char a = haystack.ptr[i + j];
                char b = needle[j];
                if (a >= 'a' && a <= 'z') a -= 32;
                if (b >= 'a' && b <= 'z') b -= 32;
                if (a != b) { match = false; break; }
            }
            if (match) return true;
        }
        return false;
    }

    // Build plan for a SELECT statement
    PlanNode* build_select(const sql_parser::AstNode* select_ast) {
        PlanNode* current = nullptr;

        // 1. FROM clause -> Scan / Join nodes
        const sql_parser::AstNode* from = find_child(select_ast, sql_parser::NodeType::NODE_FROM_CLAUSE);
        if (from) {
            current = build_from(from);
        }

        // 2. WHERE -> Filter
        const sql_parser::AstNode* where = find_child(select_ast, sql_parser::NodeType::NODE_WHERE_CLAUSE);
        if (where && where->first_child) {
            PlanNode* filter = make_plan_node(arena_, PlanNodeType::FILTER);
            if (!filter) return nullptr;
            filter->filter.expr = where->first_child;
            filter->left = current;
            current = filter;
        }

        // 3. GROUP BY -> Aggregate
        // Also create an implicit AGGREGATE when SELECT has aggregate functions
        // but no GROUP BY (e.g., SELECT MAX(age) FROM users).
        const sql_parser::AstNode* group_by = find_child(select_ast, sql_parser::NodeType::NODE_GROUP_BY_CLAUSE);
        bool needs_implicit_agg = false;
        if (!group_by) {
            // Check if SELECT list contains aggregate functions
            const sql_parser::AstNode* items = find_child(select_ast, sql_parser::NodeType::NODE_SELECT_ITEM_LIST);
            if (items) {
                for (const sql_parser::AstNode* item = items->first_child; item; item = item->next_sibling) {
                    if (item->first_child && has_aggregate(item->first_child)) {
                        needs_implicit_agg = true;
                        break;
                    }
                }
            }
        }
        if (group_by || needs_implicit_agg) {
            PlanNode* agg = make_plan_node(arena_, PlanNodeType::AGGREGATE);
            uint16_t gc = 0;
            agg->aggregate.group_by = nullptr;
            if (group_by) {
                gc = count_children(group_by);
                agg->aggregate.group_count = gc;
                if (gc > 0) {
                    auto** gb_arr = static_cast<const sql_parser::AstNode**>(
                        arena_.allocate(sizeof(sql_parser::AstNode*) * gc));
                    uint16_t idx = 0;
                    for (const sql_parser::AstNode* c = group_by->first_child; c; c = c->next_sibling) {
                        gb_arr[idx++] = c;
                    }
                    agg->aggregate.group_by = gb_arr;
                }
            } else {
                agg->aggregate.group_count = 0;
            }
            // Aggregate expressions are extracted from the SELECT list during execution/optimization.
            // For now, store them as null/0.
            agg->aggregate.agg_exprs = nullptr;
            agg->aggregate.agg_count = 0;
            agg->left = current;
            current = agg;
        }

        // 4. HAVING -> Filter (above Aggregate)
        const sql_parser::AstNode* having = find_child(select_ast, sql_parser::NodeType::NODE_HAVING_CLAUSE);
        if (having && having->first_child) {
            PlanNode* filter = make_plan_node(arena_, PlanNodeType::FILTER);
            filter->filter.expr = having->first_child;
            filter->left = current;
            current = filter;
        }

        // 4b. WINDOW -> Window node (if SELECT list has window functions)
        if (has_window_functions(select_ast)) {
            const sql_parser::AstNode* wnd_items = find_child(select_ast, sql_parser::NodeType::NODE_SELECT_ITEM_LIST);
            if (wnd_items) {
                // Collect window function expressions and full select list
                std::vector<const sql_parser::AstNode*> win_exprs;
                uint16_t total_count = count_children(wnd_items);

                auto** sel_exprs = static_cast<const sql_parser::AstNode**>(
                    arena_.allocate(sizeof(sql_parser::AstNode*) * total_count));
                auto** sel_aliases = static_cast<const sql_parser::AstNode**>(
                    arena_.allocate(sizeof(sql_parser::AstNode*) * total_count));
                uint16_t idx = 0;
                for (const sql_parser::AstNode* item = wnd_items->first_child; item; item = item->next_sibling) {
                    sel_exprs[idx] = item->first_child;
                    sel_aliases[idx] = find_child(item, sql_parser::NodeType::NODE_ALIAS);
                    if (item->first_child && is_window_function(item->first_child)) {
                        win_exprs.push_back(item->first_child);
                    }
                    ++idx;
                }

                PlanNode* wnd = make_plan_node(arena_, PlanNodeType::WINDOW);
                uint16_t wc = static_cast<uint16_t>(win_exprs.size());
                auto** warr = static_cast<const sql_parser::AstNode**>(
                    arena_.allocate(sizeof(sql_parser::AstNode*) * wc));
                for (uint16_t i = 0; i < wc; ++i) warr[i] = win_exprs[i];
                wnd->window.window_exprs = warr;
                wnd->window.window_count = wc;
                wnd->window.select_exprs = sel_exprs;
                wnd->window.select_aliases = sel_aliases;
                wnd->window.select_count = total_count;
                wnd->left = current;
                current = wnd;
            }
        }

        // 5. ORDER BY -> Sort (before Project so sort keys resolve against full row)
        const sql_parser::AstNode* order_by = find_child(select_ast, sql_parser::NodeType::NODE_ORDER_BY_CLAUSE);
        if (order_by) {
            PlanNode* sort = make_plan_node(arena_, PlanNodeType::SORT);
            uint16_t cnt = count_children(order_by);
            sort->sort.count = cnt;

            auto** keys = static_cast<const sql_parser::AstNode**>(
                arena_.allocate(sizeof(sql_parser::AstNode*) * cnt));
            auto* dirs = static_cast<uint8_t*>(arena_.allocate(cnt));

            uint16_t idx = 0;
            for (const sql_parser::AstNode* item = order_by->first_child; item; item = item->next_sibling) {
                // First child is the key expression
                keys[idx] = item->first_child;
                // Check for DESC direction (second child with "DESC" value)
                dirs[idx] = 0; // ASC by default
                const sql_parser::AstNode* dir_node = find_child(item, sql_parser::NodeType::NODE_IDENTIFIER);
                if (dir_node) {
                    sql_parser::StringRef dir_val = dir_node->value();
                    if (dir_val.equals_ci("DESC", 4)) dirs[idx] = 1;
                }
                ++idx;
            }
            sort->sort.keys = keys;
            sort->sort.directions = dirs;
            sort->left = current;
            current = sort;
        }

        // 6. SELECT list -> Project (skip if WINDOW node handles it)
        bool has_window = has_window_functions(select_ast);
        const sql_parser::AstNode* item_list = find_child(select_ast, sql_parser::NodeType::NODE_SELECT_ITEM_LIST);
        if (item_list && !has_window) {
            // Check if this is "SELECT *" with a single asterisk and no aliases -- skip Project for bare scan
            bool is_star_only = false;
            const sql_parser::AstNode* first_item = item_list->first_child;
            if (first_item && !first_item->next_sibling) {
                // Single item
                const sql_parser::AstNode* expr = first_item->first_child;
                if (expr && expr->type == sql_parser::NodeType::NODE_ASTERISK &&
                    !find_child(first_item, sql_parser::NodeType::NODE_ALIAS)) {
                    is_star_only = true;
                }
            }

            if (!is_star_only) {
                PlanNode* proj = make_plan_node(arena_, PlanNodeType::PROJECT);
                uint16_t cnt = count_children(item_list);
                proj->project.count = cnt;

                auto** exprs = static_cast<const sql_parser::AstNode**>(
                    arena_.allocate(sizeof(sql_parser::AstNode*) * cnt));
                auto** aliases = static_cast<const sql_parser::AstNode**>(
                    arena_.allocate(sizeof(sql_parser::AstNode*) * cnt));

                uint16_t idx = 0;
                for (const sql_parser::AstNode* item = item_list->first_child; item; item = item->next_sibling) {
                    // First child of SELECT_ITEM is the expression
                    exprs[idx] = item->first_child;
                    // Second child (if present) is the alias
                    aliases[idx] = find_child(item, sql_parser::NodeType::NODE_ALIAS);
                    ++idx;
                }
                proj->project.exprs = exprs;
                proj->project.aliases = aliases;
                proj->left = current;
                current = proj;
            }
        }

        // 7. DISTINCT -> Distinct
        if (has_distinct(select_ast)) {
            PlanNode* dist = make_plan_node(arena_, PlanNodeType::DISTINCT);
            dist->left = current;
            current = dist;
        }

        // 8. LIMIT -> Limit
        const sql_parser::AstNode* limit_clause = find_child(select_ast, sql_parser::NodeType::NODE_LIMIT_CLAUSE);
        if (limit_clause) {
            current = build_limit_node(limit_clause, current);
        }

        return current;
    }

    // Local LIMIT execution supports integer constants and PostgreSQL NULL
    // (including normalized ALL). Other expressions need runtime evaluation.
    static bool read_limit_literal(const sql_parser::AstNode* node,
                                   int64_t null_value, int64_t& value) {
        if (!node) return false;
        if constexpr (D == sql_parser::Dialect::PostgreSQL) {
            if (node->type == sql_parser::NodeType::NODE_LITERAL_NULL) {
                value = null_value;
                return true;
            }
        }
        if (node->type != sql_parser::NodeType::NODE_LITERAL_INT) return false;
        const auto text = node->value();
        if (text.empty()) return false;
        value = 0;
        for (uint32_t i = 0; i < text.len; ++i) {
            const char c = text.ptr[i];
            if (c < '0' || c > '9') return false;
            const int digit = c - '0';
            if (value > (std::numeric_limits<int64_t>::max() - digit) / 10) return false;
            value = value * 10 + digit;
        }
        return true;
    }

    // Build a Limit plan node without converting unsupported expressions to zero.
    PlanNode* build_limit_node(const sql_parser::AstNode* limit_clause, PlanNode* child) {
        int64_t count, offset = 0;
        const auto* first = limit_clause->first_child;
        if (!read_limit_literal(first, -1, count)) return nullptr;
        const auto* second = first->next_sibling;
        if (second && (!read_limit_literal(second, 0, offset) || second->next_sibling)) return nullptr;
        PlanNode* limit = make_plan_node(arena_, PlanNodeType::LIMIT);
        if (!limit) return nullptr;
        limit->limit.count = count;
        limit->limit.offset = offset;
        limit->left = child;
        return limit;
    }

    // Build plan for CTE (WITH clause)
    // The CTE node has CTE_DEFINITION children, with the last child being the main SELECT.
    // We build the plan for the main SELECT, and store CTE definitions separately
    // for the executor to materialize.
    PlanNode* build_cte(const sql_parser::AstNode* cte_ast) {
        // The last child is the main query (SELECT_STMT or COMPOUND_QUERY)
        const sql_parser::AstNode* main_query = nullptr;
        for (const sql_parser::AstNode* c = cte_ast->first_child; c; c = c->next_sibling) {
            if (c->type == sql_parser::NodeType::NODE_SELECT_STMT ||
                c->type == sql_parser::NodeType::NODE_COMPOUND_QUERY) {
                main_query = c;
            }
        }
        if (!main_query) return nullptr;
        return build(main_query);
    }

    // Build plan from FROM clause
    PlanNode* build_from(const sql_parser::AstNode* from_clause) {
        PlanNode* current = nullptr;

        for (const sql_parser::AstNode* child = from_clause->first_child; child; child = child->next_sibling) {
            if (child->type == sql_parser::NodeType::NODE_TABLE_REF) {
                PlanNode* scan = build_scan(child);
                if (!current) {
                    current = scan;
                } else {
                    // Comma join -> CROSS JOIN
                    PlanNode* join = make_plan_node(arena_, PlanNodeType::JOIN);
                    join->join.join_type = JOIN_CROSS;
                    join->join.condition = nullptr;
                    join->left = current;
                    join->right = scan;
                    current = join;
                }
            } else if (child->type == sql_parser::NodeType::NODE_JOIN_CLAUSE) {
                current = build_join(child, current);
            }
        }

        return current;
    }

    // Build a Scan node from TABLE_REF
    PlanNode* build_scan(const sql_parser::AstNode* table_ref) {
        const sql_parser::AstNode* name_node = table_ref->first_child;
        if (name_node) {
            // Check for subquery (derived table)
            if (name_node->type == sql_parser::NodeType::NODE_SUBQUERY) {
                return build_derived_scan(table_ref);
            }
            PlanNode* scan = make_plan_node(arena_, PlanNodeType::SCAN);
            if (!scan) return nullptr;
            scan->scan.table = nullptr;
            if (name_node->type == sql_parser::NodeType::NODE_IDENTIFIER) {
                scan->scan.table = catalog_.get_table(name_node->value());
            } else if (name_node->type == sql_parser::NodeType::NODE_QUALIFIED_NAME) {
                const sql_parser::AstNode* schema = name_node->first_child;
                const sql_parser::AstNode* table = schema ? schema->next_sibling : nullptr;
                if (schema && table) {
                    scan->scan.table = catalog_.get_table(schema->value(), table->value());
                }
            }

            // Extract table alias (e.g., FROM users u -> alias "u")
            if (scan->scan.table) {
                for (const sql_parser::AstNode* c = table_ref->first_child; c; c = c->next_sibling) {
                    if (c->type == sql_parser::NodeType::NODE_ALIAS) {
                        // Store alias on the TableInfo (mutable cast -- safe since we own it
                        // via the catalog which allocated it in its arena)
                        const_cast<TableInfo*>(scan->scan.table)->alias = c->value();
                        break;
                    }
                }
            }

            return scan;
        }

        PlanNode* scan = make_plan_node(arena_, PlanNodeType::SCAN);
        scan->scan.table = nullptr;
        return scan;
    }

    // Build a DERIVED_SCAN node from a subquery table reference
    PlanNode* build_derived_scan(const sql_parser::AstNode* table_ref) {
        const sql_parser::AstNode* subquery_node = table_ref->first_child;
        if (!subquery_node || subquery_node->type != sql_parser::NodeType::NODE_SUBQUERY)
            return nullptr;

        // The subquery's parsed SELECT AST is the first child of NODE_SUBQUERY
        const sql_parser::AstNode* inner_ast = subquery_node->first_child;
        if (!inner_ast) return nullptr;

        // Build the inner plan recursively
        PlanNode* inner_plan = build_select(inner_ast);
        if (!inner_plan) return nullptr;

        PlanNode* node = make_plan_node(arena_, PlanNodeType::DERIVED_SCAN);
        node->derived_scan.inner_plan = inner_plan;
        node->derived_scan.alias = nullptr;
        node->derived_scan.alias_len = 0;
        node->derived_scan.column_count = 0;
        node->derived_scan.synth_table = nullptr;

        // Check for alias
        sql_parser::StringRef alias_ref{};
        for (const sql_parser::AstNode* c = table_ref->first_child; c; c = c->next_sibling) {
            if (c->type == sql_parser::NodeType::NODE_ALIAS) {
                alias_ref = c->value();
                node->derived_scan.alias = alias_ref.ptr;
                node->derived_scan.alias_len = static_cast<uint16_t>(alias_ref.len);
                break;
            }
        }

        // Build synthetic TableInfo from the inner SELECT's column names
        node->derived_scan.synth_table = build_synth_table(inner_ast, alias_ref);

        return node;
    }

    // Create a synthetic TableInfo from a SELECT statement's output columns
    const TableInfo* build_synth_table(const sql_parser::AstNode* select_ast,
                                        sql_parser::StringRef alias) {
        const sql_parser::AstNode* item_list = find_child(select_ast,
            sql_parser::NodeType::NODE_SELECT_ITEM_LIST);
        if (!item_list) return nullptr;

        uint16_t col_count = count_children(item_list);
        if (col_count == 0) return nullptr;

        // Allocate column info array in arena
        auto* cols = static_cast<ColumnInfo*>(
            arena_.allocate(sizeof(ColumnInfo) * col_count));
        if (!cols) return nullptr;

        uint16_t idx = 0;
        for (const sql_parser::AstNode* item = item_list->first_child; item;
             item = item->next_sibling, ++idx) {
            cols[idx].ordinal = idx;
            cols[idx].nullable = true;
            cols[idx].type = SqlType::make_varchar(255); // generic type

            // Try to get column name from alias or expression
            const sql_parser::AstNode* alias_node = nullptr;
            const sql_parser::AstNode* expr_node = item->first_child;
            for (const sql_parser::AstNode* c = item->first_child; c; c = c->next_sibling) {
                if (c->type == sql_parser::NodeType::NODE_ALIAS) {
                    alias_node = c;
                }
            }

            if (alias_node) {
                cols[idx].name = alias_node->value();
            } else if (expr_node) {
                // Use expression value (column name) as column name
                if (expr_node->type == sql_parser::NodeType::NODE_COLUMN_REF ||
                    expr_node->type == sql_parser::NodeType::NODE_IDENTIFIER) {
                    cols[idx].name = expr_node->value();
                } else if (expr_node->type == sql_parser::NodeType::NODE_FUNCTION_CALL) {
                    cols[idx].name = expr_node->value(); // function name
                } else if (expr_node->type == sql_parser::NodeType::NODE_ASTERISK) {
                    cols[idx].name = sql_parser::StringRef{"*", 1};
                } else {
                    cols[idx].name = sql_parser::StringRef{"?column?", 8};
                }
            } else {
                cols[idx].name = sql_parser::StringRef{"?column?", 8};
            }
        }

        // Allocate TableInfo in arena
        auto* table = static_cast<TableInfo*>(arena_.allocate(sizeof(TableInfo)));
        if (!table) return nullptr;
        table->schema_name = {};
        table->table_name = alias;
        table->columns = cols;
        table->column_count = col_count;
        return table;
    }

    // Build a Join node from JOIN_CLAUSE
    PlanNode* build_join(const sql_parser::AstNode* join_clause, PlanNode* left) {
        PlanNode* join = make_plan_node(arena_, PlanNodeType::JOIN);
        join->join.join_type = parse_join_type(join_clause);
        join->join.condition = nullptr;
        join->left = left;

        // First child of JOIN_CLAUSE is the right table ref
        const sql_parser::AstNode* right_ref = join_clause->first_child;
        if (right_ref && right_ref->type == sql_parser::NodeType::NODE_TABLE_REF) {
            join->right = build_scan(right_ref);
        }

        // Second child is ON condition (expression) or USING list
        if (right_ref) {
            const sql_parser::AstNode* cond = right_ref->next_sibling;
            if (cond && cond->type != sql_parser::NodeType::NODE_TABLE_REF) {
                join->join.condition = cond;
            }
        }

        return join;
    }

    // Build plan for compound query (UNION/INTERSECT/EXCEPT)
    PlanNode* build_compound(const sql_parser::AstNode* compound_ast) {
        PlanNode* current = nullptr;

        // First child is NODE_SET_OPERATION
        const sql_parser::AstNode* set_op_node = find_child(compound_ast, sql_parser::NodeType::NODE_SET_OPERATION);
        if (set_op_node) {
            current = build_set_op(set_op_node);
        } else if (compound_ast->first_child) {
            // Parenthesized operands preserve their own ORDER BY/LIMIT scope.
            current = build(compound_ast->first_child);
        }
        if (!current) return nullptr;

        // Trailing ORDER BY
        const sql_parser::AstNode* order_by = find_child(compound_ast, sql_parser::NodeType::NODE_ORDER_BY_CLAUSE);
        if (order_by) {
            PlanNode* sort = make_plan_node(arena_, PlanNodeType::SORT);
            uint16_t cnt = count_children(order_by);
            sort->sort.count = cnt;

            auto** keys = static_cast<const sql_parser::AstNode**>(
                arena_.allocate(sizeof(sql_parser::AstNode*) * cnt));
            auto* dirs = static_cast<uint8_t*>(arena_.allocate(cnt));

            uint16_t idx = 0;
            for (const sql_parser::AstNode* item = order_by->first_child; item; item = item->next_sibling) {
                keys[idx] = item->first_child;
                dirs[idx] = 0;
                const sql_parser::AstNode* dir_node = find_child(item, sql_parser::NodeType::NODE_IDENTIFIER);
                if (dir_node) {
                    sql_parser::StringRef dir_val = dir_node->value();
                    if (dir_val.equals_ci("DESC", 4)) dirs[idx] = 1;
                }
                ++idx;
            }
            sort->sort.keys = keys;
            sort->sort.directions = dirs;
            sort->left = current;
            current = sort;
        }

        // Trailing LIMIT
        const sql_parser::AstNode* limit_clause = find_child(compound_ast, sql_parser::NodeType::NODE_LIMIT_CLAUSE);
        if (limit_clause) {
            current = build_limit_node(limit_clause, current);
        }

        return current;
    }

    // Build SetOp nodes from NODE_SET_OPERATION: a left-deep chain of them is
    // followed in a loop, and a node over more than two operands (a long
    // EXCEPT chain, see flatten_run) folds them left to right, as written.
    PlanNode* build_set_op(const sql_parser::AstNode* set_op_ast) {
        std::vector<const sql_parser::AstNode*> spine;  // top first
        const sql_parser::AstNode* node = set_op_ast;
        for (; node->type == sql_parser::NodeType::NODE_SET_OPERATION; node = node->first_child) {
            if (!node->first_child || !node->first_child->next_sibling) return nullptr;
            spine.push_back(node);
        }
        PlanNode* plan = build(node);
        if (!plan) return nullptr;
        for (size_t i = spine.size(); i-- > 0;) {
            const sql_parser::AstNode* op = spine[i];
            for (const sql_parser::AstNode* operand = op->first_child->next_sibling; operand;
                 operand = operand->next_sibling) {
                PlanNode* right = operand->type == sql_parser::NodeType::NODE_SET_OPERATION
                    ? build_set_op(operand) : build(operand);
                if (!right) return nullptr;
                PlanNode* set = make_plan_node(arena_, PlanNodeType::SET_OP);
                sql_parser::StringRef val = op->value();
                if (val.equals_ci("INTERSECT", 9)) set->set_op.op = SET_OP_INTERSECT;
                else if (val.equals_ci("EXCEPT", 6)) set->set_op.op = SET_OP_EXCEPT;
                else set->set_op.op = SET_OP_UNION;
                set->set_op.all = (op->flags & sql_parser::FLAG_SET_OP_ALL) != 0;
                set->left = plan;
                set->right = right;
                plan = set;
            }
        }
        return plan;
    }
};

} // namespace sql_engine

#endif // SQL_ENGINE_PLAN_BUILDER_H
