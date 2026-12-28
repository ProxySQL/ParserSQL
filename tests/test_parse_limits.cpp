// Parse limits: recursion, tree depth and work stay bounded for any input.
//
// Every recursive production, and every chain a loop builds, is driven far
// beyond the limits (100,000 levels or elements). The parse and every consumer
// that walks the tree run on a thread with a 512 KiB stack and must refuse
// cleanly, never crash; the same at the deepest nesting each form accepts.
// Long chains and lists must be parsed or refused in time linear in the input.
#include "sql_parser/parser.h"
#include "sql_parser/emitter.h"
#include "sql_parser/digest.h"
#include "sql_parser/parameterize.h"
#include "sql_engine/expression_eval.h"
#include "sql_engine/function_registry.h"
#include <gtest/gtest.h>

#include <pthread.h>

#include <algorithm>
#include <chrono>
#include <ctime>
#include <functional>
#include <string>
#include <vector>

using namespace sql_parser;

namespace {

std::string rep(const std::string& s, size_t n) {
    std::string out;
    out.reserve(s.size() * n);
    for (size_t i = 0; i < n; ++i) out += s;
    return out;
}
std::string nest(const std::string& open, const std::string& core, const std::string& close, size_t n) {
    return rep(open, n) + core + rep(close, n);
}

struct Case { const char* name; std::string sql; };

// Recursive productions, nested n levels.
std::vector<Case> pg_nested(size_t n) {
    return {
        {"join_chain", "SELECT 1 FROM a" + rep(" JOIN a ON true", n)},
        {"cross_join_chain", "SELECT 1 FROM a" + rep(" CROSS JOIN a", n)},
        {"natural_join_chain", "SELECT 1 FROM a" + rep(" NATURAL JOIN a", n)},
        {"left_join_using_chain", "SELECT 1 FROM a" + rep(" LEFT JOIN a USING (x)", n)},
        {"comma_from_list", "SELECT 1 FROM a" + rep(", a", n)},
        {"lateral_nest", "SELECT 1 FROM " + nest("LATERAL (SELECT 1 FROM ", "a", ") s", n)},
        {"from_parens", "SELECT 1 FROM " + nest("(", "a", ")", n)},
        {"from_join_parens", "SELECT 1 FROM " + nest("(a JOIN ", "a", " ON true)", n)},
        {"from_subquery_nest", "SELECT 1 FROM " + nest("(SELECT 1 FROM ", "a", ") s", n)},
        {"rows_from_nest", "SELECT 1 FROM " + nest("ROWS FROM (f(", "1", "))", n)},
        {"scalar_subquery_nest", "SELECT " + nest("(SELECT ", "1", ")", n)},
        {"expr_parens", "SELECT " + nest("(", "1", ")", n)},
        {"unary_minus", "SELECT " + rep("- ", n) + "1"},
        {"not_chain", "SELECT " + rep("NOT ", n) + "true"},
        {"plus_chain", "SELECT 1" + rep(" + 1", n)},
        {"concat_chain", "SELECT 'a'" + rep(" || 'a'", n)},
        {"or_chain", "SELECT 1 FROM a WHERE x = 1" + rep(" OR x = 1", n)},
        {"and_chain", "SELECT 1 FROM a WHERE x = 1" + rep(" AND x = 1", n)},
        {"user_operator_chain", "SELECT 1" + rep(" ## 1", n)},
        {"case_nest", "SELECT " + nest("CASE WHEN true THEN ", "1", " END", n)},
        {"function_nest", "SELECT " + nest("f(", "1", ")", n)},
        {"coalesce_nest", "SELECT " + nest("coalesce(", "1", ")", n)},
        {"array_nest", "SELECT " + nest("ARRAY[", "1", "]", n)},
        {"row_nest", "SELECT " + nest("ROW(", "1", ")", n)},
        {"tuple_nest", "SELECT " + nest("(1, ", "1", ")", n)},
        {"subscript_chain", "SELECT x" + rep("[1]", n) + " FROM a"},
        {"cast_chain", "SELECT 1" + rep("::int", n)},
        {"field_chain", "SELECT (x)" + rep(".y", n) + " FROM a"},
        {"collate_chain", "SELECT 'a'" + rep(" COLLATE \"C\"", n)},
        {"time_zone_chain", "SELECT now()" + rep(" AT TIME ZONE 'UTC'", n)},
        {"is_null_chain", "SELECT 1" + rep(" IS NULL", n)},
        {"in_nest", "SELECT " + nest("1 IN (", "1", ")", n)},
        {"in_subquery_nest", "SELECT 1 FROM a WHERE " + nest("x IN (SELECT x FROM a WHERE ", "true", ")", n)},
        {"exists_nest", "SELECT " + nest("EXISTS (SELECT ", "1", ")", n)},
        {"window_nest", "SELECT " + nest("sum(1) OVER (ORDER BY ", "1", ")", n)},
        {"filter_nest", "SELECT " + nest("count(*) FILTER (WHERE ", "true", ")", n)},
        {"union_chain", "SELECT 1" + rep(" UNION SELECT 1", n)},
        {"union_all_chain", "SELECT 1" + rep(" UNION ALL SELECT 1", n)},
        {"intersect_chain", "SELECT 1" + rep(" INTERSECT SELECT 1", n)},
        {"query_parens", nest("(", "SELECT 1", ")", n)},
        {"union_right_nest", nest("SELECT 1 UNION (", "SELECT 1", ")", n)},
        {"values_nest", "SELECT * FROM " + nest("(VALUES ((SELECT 1 FROM ", "a", "))) v", n)},
        {"cte_nest", nest("WITH c AS (", "SELECT 1", ") SELECT 1 FROM c", n)},
        {"cte_list", "WITH c0 AS (SELECT 1)" + rep(", c AS (SELECT 1)", n) + " SELECT 1"},
        {"grouping_sets_nest", "SELECT 1 FROM a GROUP BY " + nest("GROUPING SETS ((", "x", "))", n)},
        {"type_modifier_nest", "SELECT 1::numeric(" + nest("(", "1", ")", n) + ")"},
        {"typed_literal_nest", "SELECT " + nest("numeric(", "1", ") '1'", n)},
        {"qualified_call_nest", "SELECT " + nest("s.f(", "1", ")", n)},
        {"json_object_nest", "SELECT " + nest("JSON_OBJECT('k' : ", "1", ")", n)},
        {"json_array_nest", "SELECT " + nest("JSON_ARRAY(", "1", ")", n)},
        {"xmlelement_nest", "SELECT " + nest("XMLELEMENT(NAME e, ", "1", ")", n)},
        {"json_table_nested", "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (" +
            nest("NESTED PATH '$' COLUMNS (", "x int", ")", n) + "))"},
        {"explain_chain", rep("EXPLAIN ", n) + "SELECT 1"},
        {"copy_query_nest", "COPY (" + nest("SELECT (SELECT ", "1", ")", n) + ") TO STDOUT"},
        {"insert_select_nest", "INSERT INTO a SELECT " + nest("(SELECT ", "1", ")", n)},
        {"insert_values_nest", "INSERT INTO a (x) VALUES (" + nest("(", "1", ")", n) + ")"},
        {"update_nest", "UPDATE a SET x = " + nest("(", "1", ")", n) + " WHERE x = 1"},
        {"update_plus_chain", "UPDATE a SET x = 1" + rep(" + 1", n) + " WHERE x = 1"},
        {"delete_nest", "DELETE FROM a WHERE " + nest("(", "x = 1", ")", n)},
        {"delete_or_chain", "DELETE FROM a WHERE x = 1" + rep(" OR x = 1", n)},
        {"merge_nest", "MERGE INTO a USING b ON " + nest("(", "true", ")", n) + " WHEN MATCHED THEN DELETE"},
        {"create_table_default", "CREATE TABLE t (x int DEFAULT " + nest("(", "1", ")", n) + ")"},
        {"create_view_nest", "CREATE VIEW v AS " + nest("SELECT (SELECT ", "1", ")", n)},
        {"set_value_nest", "SET x = " + nest("(", "1", ")", n)},
        {"do_like_nest", "SELECT 1 LIKE " + nest("(", "'a'", ")", n)},
        {"between_nest", "SELECT 1 BETWEEN " + nest("(1 BETWEEN ", "1", " AND 1)", n) + " AND 1"},
        {"between_symmetric_nest", "SELECT 1 BETWEEN SYMMETRIC " + nest("(1 BETWEEN SYMMETRIC ", "1", " AND 1)", n) + " AND 1"},
        {"is_unknown_nest", "SELECT " + nest("(", "true", " IS UNKNOWN)", n)},
        {"is_normalized_nest", "SELECT " + nest("(", "'a'", " IS NFC NORMALIZED)::text", n)},
        {"null_treatment_nest", "SELECT " + nest("lag(", "1", ") IGNORE NULLS OVER ()", n)},
        {"between_subscript_nest", "SELECT 1 FROM a WHERE x BETWEEN " + nest("y[", "z IS NULL", "]", n) + " AND 1"},
        {"on_conflict_select_nest", "INSERT INTO a VALUES (1) ON CONFLICT (x) DO SELECT FOR UPDATE WHERE " +
            nest("(", "true", ")", n) + " RETURNING *"},
        {"publication_filter_nest", "CREATE PUBLICATION p FOR TABLE a WHERE (" + nest("(", "true", ")", n) + ")"},
        {"quantified_nest", "SELECT 1 = ANY (" + nest("ARRAY[(SELECT 1 = ANY (", "ARRAY[1]", "))]", n) + ")"},
        {"order_by_nest", "SELECT 1 FROM a ORDER BY " + nest("(", "x", ")", n)},
        {"limit_nest", "SELECT 1 LIMIT " + nest("(", "1", ")", n)},
        {"prepare_nest", "PREPARE p AS " + nest("SELECT (SELECT ", "1", ")", n)},
        {"create_rule_nest", "CREATE RULE r AS ON INSERT TO a DO INSTEAD " + nest("SELECT (SELECT ", "1", ")", n)},
        {"sql_function_body", "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql"},
        {"policy_nest", "CREATE POLICY p ON a USING " + nest("(", "true", ")", n)},
        {"long_select_list", "SELECT 1" + rep(", 1", n)},
        {"long_in_list", "SELECT 1 IN (1" + rep(", 1", n) + ")"},
    };
}

std::vector<Case> my_nested(size_t n) {
    return {
        {"join_chain", "SELECT 1 FROM a" + rep(" JOIN a ON 1", n)},
        {"straight_join_chain", "SELECT 1 FROM a" + rep(" STRAIGHT_JOIN a ON 1", n)},
        {"left_join_chain", "SELECT 1 FROM a" + rep(" LEFT JOIN a ON 1", n)},
        {"comma_from_list", "SELECT 1 FROM a" + rep(", a", n)},
        {"from_parens", "SELECT 1 FROM " + nest("(", "a", ")", n)},
        {"from_join_parens", "SELECT 1 FROM " + nest("(a JOIN ", "a", " ON 1)", n)},
        {"from_subquery_nest", "SELECT 1 FROM " + nest("(SELECT 1 FROM ", "a", ") s", n)},
        {"lateral_nest", "SELECT 1 FROM " + nest("LATERAL (SELECT 1 FROM ", "a", ") s", n)},
        {"scalar_subquery_nest", "SELECT " + nest("(SELECT ", "1", ")", n)},
        {"expr_parens", "SELECT " + nest("(", "1", ")", n)},
        {"unary_minus", "SELECT " + rep("- ", n) + "1"},
        {"not_chain", "SELECT " + rep("NOT ", n) + "1"},
        {"bang_chain", "SELECT " + rep("!", n) + "1"},
        {"tilde_chain", "SELECT " + rep("~", n) + "1"},
        {"plus_chain", "SELECT 1" + rep(" + 1", n)},
        {"or_chain", "SELECT 1 FROM a WHERE x = 1" + rep(" OR x = 1", n)},
        {"and_chain", "SELECT 1 FROM a WHERE x = 1" + rep(" AND x = 1", n)},
        {"case_nest", "SELECT " + nest("CASE WHEN 1 THEN ", "1", " END", n)},
        {"function_nest", "SELECT " + nest("f(", "1", ")", n)},
        {"if_nest", "SELECT " + nest("IF(1, ", "1", ", 1)", n)},
        {"cast_nest", "SELECT " + nest("CAST(", "1", " AS SIGNED)", n)},
        {"convert_nest", "SELECT " + nest("CONVERT(", "1", ", CHAR)", n)},
        {"tuple_nest", "SELECT " + nest("(1, ", "1", ")", n)},
        {"row_nest", "SELECT " + nest("ROW(1, ", "1", ")", n)},
        {"json_arrow_chain", "SELECT x" + rep("->'$.a'", n) + " FROM a"},
        {"collate_chain", "SELECT 'a'" + rep(" COLLATE utf8mb4_bin", n)},
        {"in_nest", "SELECT " + nest("1 IN (", "1", ")", n)},
        {"exists_nest", "SELECT " + nest("EXISTS (SELECT ", "1", ")", n)},
        {"interval_chain", "SELECT d" + rep(" + INTERVAL 1 DAY", n) + " FROM a"},
        {"union_chain", "SELECT 1" + rep(" UNION SELECT 1", n)},
        {"query_parens", nest("(", "SELECT 1", ")", n)},
        {"cte_nest", nest("WITH c AS (", "SELECT 1", ") SELECT 1 FROM c", n)},
        {"json_table_nested", "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (" +
            nest("NESTED PATH '$' COLUMNS (", "x INT PATH '$'", ")", n) + ")) j"},
        {"procedure_blocks", "CREATE PROCEDURE p() " + nest("BEGIN ", "SELECT 1;", " END;", n)},
        {"procedure_if", "CREATE PROCEDURE p() BEGIN " + nest("IF 1 THEN ", "SELECT 1;", " END IF;", n) + " END"},
        {"partition_expr", "CREATE TABLE t (x int) PARTITION BY RANGE (" + nest("(", "x", ")", n) +
            ") (PARTITION p0 VALUES LESS THAN (1))"},
        {"group_concat_nest", "SELECT " + nest("GROUP_CONCAT(", "1", ")", n)},
        {"window_nest", "SELECT " + nest("SUM(1) OVER (ORDER BY ", "1", ")", n)},
        {"insert_values_nest", "INSERT INTO a (x) VALUES (" + nest("(", "1", ")", n) + ")"},
        {"insert_select_nest", "INSERT INTO a SELECT " + nest("(SELECT ", "1", ")", n)},
        {"update_nest", "UPDATE a SET x = " + nest("(", "1", ")", n) + " WHERE k = 1"},
        {"update_plus_chain", "UPDATE a SET x = 1" + rep(" + 1", n) + " WHERE k = 1"},
        {"delete_nest", "DELETE FROM a WHERE " + nest("(", "k = 1", ")", n)},
        {"delete_or_chain", "DELETE FROM a WHERE k = 1" + rep(" OR k = 1", n)},
        {"replace_nest", "REPLACE INTO a (x) VALUES (" + nest("(", "1", ")", n) + ")"},
        {"set_nest", "SET @x = " + nest("(", "1", ")", n)},
        {"do_nest", "DO " + nest("(", "1", ")", n)},
        {"explain_nest", "EXPLAIN " + nest("SELECT (SELECT ", "1", ")", n)},
        {"long_select_list", "SELECT 1" + rep(", 1", n)},
        {"long_in_list", "SELECT 1 IN (1" + rep(", 1", n) + ")"},
    };
}

// Chains and lists, n elements long.
std::vector<Case> pg_chains(size_t n) {
    return {
        {"join_on", "SELECT 1 FROM t AS a" + rep(" JOIN t AS b ON true", n)},
        {"join_bare", "SELECT 1 FROM t AS a" + rep(" CROSS JOIN t AS b", n)},
        {"comma_from", "SELECT 1 FROM t" + rep(", t", n)},
        {"in_list", "SELECT 1 FROM t WHERE x IN (1" + rep(", 1", n) + ")"},
        {"case_when", "SELECT CASE" + rep(" WHEN x = 1 THEN 1", n) + " END FROM t"},
        {"union", "SELECT 1" + rep(" UNION SELECT 1", n)},
        {"and", "SELECT 1 FROM t WHERE x = 1" + rep(" AND x = 1", n)},
        {"or", "SELECT 1 FROM t WHERE x = 1" + rep(" OR x = 1", n)},
        {"plus", "SELECT 1" + rep(" + 1", n)},
        {"select_list", "SELECT 1" + rep(", 1", n)},
        {"insert_columns", "INSERT INTO t (c" + rep(", c", n) + ") VALUES (1)"},
        {"values_rows", "INSERT INTO t VALUES (1)" + rep(", (1)", n)},
        {"function_args", "SELECT f(1" + rep(", 1", n) + ")"},
        {"group_by", "SELECT 1 FROM t GROUP BY x" + rep(", x", n)},
        {"order_by", "SELECT 1 FROM t ORDER BY x" + rep(", x", n)},
        {"update_set", "UPDATE t SET a = 1" + rep(", a = 1", n)},
        {"cte_list", "WITH c AS (SELECT 1)" + rep(", c AS (SELECT 1)", n) + " SELECT 1"},
        {"array", "SELECT ARRAY[1" + rep(", 1", n) + "]"},
        {"distinct_on", "SELECT DISTINCT ON (a" + rep(", a", n) + ") a FROM t"},
        {"tuple_in_list", "SELECT 1 FROM t WHERE (a, b) IN ((1, 2)" + rep(", (1, 2)", n) + ")"},
        {"on_conflict_set", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 1" + rep(", a = 1", n)},
        {"returning", "INSERT INTO t VALUES (1) RETURNING a" + rep(", a", n)},
        {"values_table", "SELECT * FROM (VALUES (1)" + rep(", (1)", n) + ") v"},
        {"lock_of", "SELECT 1 FROM t FOR UPDATE OF t" + rep(", t", n)},
        {"copy_columns", "COPY t (a" + rep(", a", n) + ") FROM STDIN"},
        {"copy_options", "COPY t FROM STDIN (FORMAT csv" + rep(", HEADER true", n) + ")"},
        {"xmlelement_args", "SELECT XMLELEMENT(NAME e, 1" + rep(", 1", n) + ")"},
        {"explain_options", "EXPLAIN (ANALYZE" + rep(", ANALYZE", n) + ") SELECT 1"},
        {"merge_when", "MERGE INTO a USING b ON true" + rep(" WHEN MATCHED THEN DELETE", n)},
        {"dotted_name", "SELECT a" + rep(".a", n) + " FROM t"},
        {"create_table_columns", "CREATE TABLE t (a int" + rep(", a int", n) + ")"},
        {"drop_table_list", "DROP TABLE t" + rep(", t", n)},
        {"grouping_sets_list", "SELECT 1 FROM t GROUP BY GROUPING SETS ((a)" + rep(", (a)", n) + ")"},
        {"prepare_types", "PREPARE p (int" + rep(", int", n) + ") AS SELECT 1"},
        {"repack_options", "REPACK (VERBOSE" + rep(", VERBOSE", n) + ") t"},
        {"repack_columns", "REPACK t (a" + rep(", a", n) + ")"},
        {"checkpoint_options", "CHECKPOINT (MODE FAST" + rep(", MODE FAST", n) + ")"},
        {"wait_options", "WAIT FOR LSN '0/0' WITH (TIMEOUT 1" + rep(", TIMEOUT 1", n) + ")"},
        {"publication_tables", "CREATE PUBLICATION p FOR TABLE t" + rep(", t", n)},
        {"publication_table_columns", "CREATE PUBLICATION p FOR TABLE t (a" + rep(", a", n) + ")"},
        {"publication_schemas", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s" + rep(", s", n)},
        {"publication_except", "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t" + rep(", t", n) + ")"},
        {"publication_options", "CREATE PUBLICATION p WITH (a = b" + rep(", a = b", n) + ")"},
        {"subscription_publications", "CREATE SUBSCRIPTION s SERVER v PUBLICATION p" + rep(", p", n)},
        {"alter_system_values", "ALTER SYSTEM SET x = a" + rep(", a", n)},
        {"is_unknown_and_chain", "SELECT 1 FROM t WHERE a IS UNKNOWN" + rep(" AND a IS UNKNOWN", n)},
        {"between_symmetric_or_chain", "SELECT 1 FROM t WHERE a BETWEEN SYMMETRIC 1 AND 2" +
            rep(" OR a BETWEEN SYMMETRIC 1 AND 2", n)},
        {"null_treatment_list", "SELECT lag(a) IGNORE NULLS OVER ()" + rep(", lag(a) IGNORE NULLS OVER ()", n) + " FROM t"},
        {"ignore_operator_class_list", "CREATE INDEX i ON t (f(a) ignore NULLS FIRST" + rep(", f(a) ignore NULLS FIRST", n) + ")"},
        {"null_treatment_order_list", "SELECT 1 FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST" +
            rep(", f(a) IGNORE NULLS NULLS FIRST", n)},
    };
}

std::vector<Case> my_chains(size_t n) {
    return {
        {"join_on", "SELECT 1 FROM t AS a" + rep(" JOIN t AS b ON 1", n)},
        {"join_bare", "SELECT 1 FROM t AS a" + rep(" JOIN t AS b", n)},
        {"straight_join", "SELECT 1 FROM t AS a" + rep(" STRAIGHT_JOIN t AS b ON 1", n)},
        {"comma_from", "SELECT 1 FROM t" + rep(", t", n)},
        {"in_list", "SELECT 1 FROM t WHERE x IN (1" + rep(", 1", n) + ")"},
        {"case_when", "SELECT CASE" + rep(" WHEN x = 1 THEN 1", n) + " END FROM t"},
        {"union", "SELECT 1" + rep(" UNION SELECT 1", n)},
        {"and", "SELECT 1 FROM t WHERE x = 1" + rep(" AND x = 1", n)},
        {"or", "SELECT 1 FROM t WHERE x = 1" + rep(" OR x = 1", n)},
        {"plus", "SELECT 1" + rep(" + 1", n)},
        {"select_list", "SELECT 1" + rep(", 1", n)},
        {"insert_columns", "INSERT INTO t (c" + rep(", c", n) + ") VALUES (1)"},
        {"values_rows", "INSERT INTO t VALUES (1)" + rep(", (1)", n)},
        {"function_args", "SELECT f(1" + rep(", 1", n) + ")"},
        {"group_by", "SELECT 1 FROM t GROUP BY x" + rep(", x", n)},
        {"order_by", "SELECT 1 FROM t ORDER BY x" + rep(", x", n)},
        {"update_set", "UPDATE t SET a = 1" + rep(", a = 1", n)},
        {"set_list", "SET @a = 1" + rep(", @a = 1", n)},
        {"delete_options", "DELETE" + rep(" QUICK", n) + " FROM t"},
        {"select_options", "SELECT" + rep(" SQL_NO_CACHE", n) + " 1"},
        {"star_except", "SELECT * EXCEPT (a" + rep(", a", n) + ") FROM t"},
        {"star_replace", "SELECT * REPLACE (1 AS a" + rep(", 1 AS a", n) + ") FROM t"},
        {"load_data_columns", "LOAD DATA INFILE 'x' INTO TABLE t (a" + rep(", a", n) + ")"},
        {"transaction_options", "START TRANSACTION READ ONLY" + rep(", READ ONLY", n)},
        {"odku_list", "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1" + rep(", a = 1", n)},
        {"insert_set", "INSERT INTO t SET a = 1" + rep(", a = 1", n)},
        {"tuple_in_list", "SELECT 1 FROM t WHERE (a, b) IN ((1, 2)" + rep(", (1, 2)", n) + ")"},
        {"simple_case_arms", "SELECT CASE x" + rep(" WHEN 1 THEN 1", n) + " END FROM t"},
        {"index_hint_list", "SELECT 1 FROM t USE INDEX (a" + rep(", a", n) + ")"},
        {"multi_delete_targets", "DELETE t" + rep(", t", n) + " FROM t"},
        {"call_args", "CALL p(1" + rep(", 1", n) + ")"},
        {"do_list", "DO 1" + rep(", 1", n)},
        {"json_table_columns", "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (a INT PATH '$'" +
            rep(", a INT PATH '$'", n) + ")) j"},
        {"create_table_columns", "CREATE TABLE t (a int" + rep(", a int", n) + ")"},
    };
}

// Every library consumer that takes the statement text or its parse tree.
template <sql_parser::Dialect D>
void consume(const std::string& sql) {
    using namespace sql_parser;
    Parser<D> parser;
    ParseResult r = parser.parse(sql.data(), sql.size());
    if (r.ast) {
        Emitter<D> e(parser.arena());
        e.emit(r.ast);
        Emitter<D> d(parser.arena(), EmitMode::DIGEST);
        d.emit(r.ast);
        Arena arena;
        (void)parameterize_ast<D>(r.ast, arena);
    }
    {
        Arena arena(65536, 64 << 20);
        Digest<D> digest(arena);
        DigestTrace trace;
        (void)digest.compute(sql.data(), sql.size(), trace);
    }
    (void)parser.parse_all(sql.data(), sql.size());
}


#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
constexpr bool kSanitized = true;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
constexpr bool kSanitized = true;
#else
constexpr bool kSanitized = false;
#endif
#else
constexpr bool kSanitized = false;
#endif
constexpr bool kTimed = !kSanitized;

// Runs `fn` on a thread with a 512 KiB stack, as a constrained worker would.
// Sanitizers enlarge every frame several times over; there the stack is 4 MiB.
void on_small_stack(const std::function<void()>& fn) {
    struct Job { const std::function<void()>* fn; };
    Job job{&fn};
    pthread_attr_t attr;
    ASSERT_EQ(pthread_attr_init(&attr), 0);
    ASSERT_EQ(pthread_attr_setstacksize(&attr, (kSanitized ? 8 : 1) * 512 * 1024), 0);
    pthread_t thread;
    ASSERT_EQ(pthread_create(&thread, &attr, [](void* p) -> void* {
        (*static_cast<Job*>(p)->fn)();
        return nullptr;
    }, &job), 0);
    pthread_attr_destroy(&attr);
    ASSERT_EQ(pthread_join(thread, nullptr), 0);
}

template <Dialect D>
bool accepted(const std::string& sql) {
    Parser<D> parser;
    auto result = parser.parse(sql.data(), sql.size());
    return result.status == ParseResult::OK && result.ast;
}

bool limit_message(const ParseResult& result) {
    std::string message(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len);
    return message == "SQL parse depth limit exceeded" || message == "SQL parse memory limit exceeded" ||
           message == "SQL parse work limit exceeded";
}

// Forms that stop before any limit at 100,000: the statement does not grow
// (sql_function_body), the grammar refuses or leaves the rest unparsed at a
// shallow level, or (MySQL procedures) a production's own nesting cap.
bool stops_before_a_limit(const char* name) {
    static const std::vector<std::string> names = {"sql_function_body", "rows_from_nest",
        "grouping_sets_nest", "explain_chain", "copy_query_nest", "create_view_nest", "prepare_nest",
        "create_rule_nest", "set_value_nest", "typed_literal_nest", "straight_join_chain", "straight_join", "bang_chain",
        "tilde_chain", "json_arrow_chain", "procedure_blocks", "procedure_if", "explain_nest"};
    return std::find(names.begin(), names.end(), name) != names.end();
}

template <Dialect D>
void beyond_the_limits(const std::vector<Case>& cases) {
    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        on_small_stack([&] { consume<D>(c.sql); });
        Parser<D> parser;
        ParseResult result;
        on_small_stack([&] { result = parser.parse(c.sql.data(), c.sql.size()); });
        if (std::string(c.name) == "sql_function_body") continue;
        EXPECT_FALSE(result.status == ParseResult::OK && result.full_input);
        if (!stops_before_a_limit(c.name)) {
            EXPECT_EQ(result.status, ParseResult::ERROR);
            EXPECT_TRUE(limit_message(result))
                << std::string(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len);
        }
    }
}

template <Dialect D>
void at_the_deepest_accepted_level(std::vector<Case> (*cases)(size_t)) {
    const size_t count = cases(1).size();
    for (size_t index = 0; index < count; ++index) {
        size_t deepest = 0;
        for (size_t n = 300; n > 0 && !deepest; --n)
            if (accepted<D>(cases(n)[index].sql)) deepest = n;
        const Case c = cases(deepest ? deepest : 1)[index];
        SCOPED_TRACE(std::string(c.name) + " at " + std::to_string(deepest));
        on_small_stack([&] { consume<D>(c.sql); });
    }
}

// Best of three, in CPU time of this thread: what the parse costs, whatever
// else the host is running.
double thread_cpu_ms() {
    timespec now{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now);
    return now.tv_sec * 1e3 + now.tv_nsec / 1e6;
}

double parse_ms(Dialect dialect, const std::string& sql) {
    double best = 1e9;
    for (int run = 0; run < 3; ++run) {
        const double start = thread_cpu_ms();
        if (dialect == Dialect::MySQL) { Parser<Dialect::MySQL> p; (void)p.parse(sql.data(), sql.size()); }
        else { Parser<Dialect::PostgreSQL> p; (void)p.parse(sql.data(), sql.size()); }
        best = std::min(best, thread_cpu_ms() - start);
    }
    return best;
}


} // namespace

TEST(ParseLimits, PostgreSQLNestingBeyondTheLimitsOnASmallStack) {
    beyond_the_limits<Dialect::PostgreSQL>(pg_nested(100000));
}

TEST(ParseLimits, MySQLNestingBeyondTheLimitsOnASmallStack) {
    beyond_the_limits<Dialect::MySQL>(my_nested(100000));
}

TEST(ParseLimits, PostgreSQLChainsBeyondTheLimitsOnASmallStack) {
    beyond_the_limits<Dialect::PostgreSQL>(pg_chains(100000));
}

TEST(ParseLimits, MySQLChainsBeyondTheLimitsOnASmallStack) {
    beyond_the_limits<Dialect::MySQL>(my_chains(100000));
}

TEST(ParseLimits, DeepestAcceptedNestingOnASmallStack) {
    at_the_deepest_accepted_level<Dialect::PostgreSQL>(&pg_nested);
    at_the_deepest_accepted_level<Dialect::MySQL>(&my_nested);
    at_the_deepest_accepted_level<Dialect::PostgreSQL>(&pg_chains);
    at_the_deepest_accepted_level<Dialect::MySQL>(&my_chains);
}

// A parse tree is never deeper than kMaxAstDepth, whatever mix of recursion
// and chains built it.
TEST(ParseLimits, ChainsInsideNestingStayWithinTheTreeDepth) {
    for (size_t levels : {10, 60, 120}) {
        std::string sql = "SELECT " + nest("(1" + rep(" + 1", 200) + " + ", "1", ")", levels);
        Parser<Dialect::PostgreSQL> pg;
        auto result = pg.parse(sql.data(), sql.size());
        if (result.ast) EXPECT_FALSE(ast_deeper_than(result.ast, kMaxAstDepth));
        Parser<Dialect::MySQL> my;
        auto mysql = my.parse(sql.data(), sql.size());
        if (mysql.ast) EXPECT_FALSE(ast_deeper_than(mysql.ast, kMaxAstDepth));
    }
}

TEST(ParseLimits, LongFormsParseInLinearTime) {
    if (!kTimed) GTEST_SKIP() << "timing is not meaningful under sanitizers";
    for (size_t n : {10000, 100000}) {
        for (const auto& c : pg_chains(n)) EXPECT_LT(parse_ms(Dialect::PostgreSQL, c.sql), 100.0) << "PG " << c.name << " " << n;
        for (const auto& c : my_chains(n)) EXPECT_LT(parse_ms(Dialect::MySQL, c.sql), 100.0) << "MySQL " << c.name << " " << n;
        for (const auto& c : pg_nested(n)) EXPECT_LT(parse_ms(Dialect::PostgreSQL, c.sql), 100.0) << "PG " << c.name << " " << n;
        for (const auto& c : my_nested(n)) EXPECT_LT(parse_ms(Dialect::MySQL, c.sql), 100.0) << "MySQL " << c.name << " " << n;
    }
}

namespace {

// Parse CPU time with an arena that holds the whole statement, so that no list
// is cut short by the memory bound and the time is that of the full list.
double unbounded_parse_ms(Dialect dialect, const std::string& sql) {
    ParserConfig config;
    config.arena_max_size = size_t(1) << 30;
    config.stmt_cache_capacity = 0;
    double best = 1e9;
    for (int run = 0; run < 3; ++run) {
        const double start = thread_cpu_ms();
        if (dialect == Dialect::MySQL) { Parser<Dialect::MySQL> p(config); (void)p.parse(sql.data(), sql.size()); }
        else { Parser<Dialect::PostgreSQL> p(config); (void)p.parse(sql.data(), sql.size()); }
        best = std::min(best, thread_cpu_ms() - start);
    }
    return best;
}

}  // namespace

// Every list whose length the input decides appends in constant time: ten
// times the elements take about ten times the time (a list that walks its
// siblings per append takes a hundred times).
TEST(ParseLimits, ListsGrowLinearly) {
    if (!kTimed) GTEST_SKIP() << "timing is not meaningful under sanitizers";
    const size_t n = 10000;
    auto check = [&](Dialect dialect, const char* label, const std::vector<Case>& small,
                     const std::vector<Case>& large) {
        for (size_t i = 0; i < small.size(); ++i) {
            const double a = unbounded_parse_ms(dialect, small[i].sql);
            const double b = unbounded_parse_ms(dialect, large[i].sql);
            EXPECT_LT(b, 30.0 * std::max(a, 0.2)) << label << " " << small[i].name << ": " << a << " ms at "
                << n << ", " << b << " ms at " << 10 * n;
        }
    };
    check(Dialect::PostgreSQL, "PG", pg_chains(n), pg_chains(10 * n));
    check(Dialect::MySQL, "MySQL", my_chains(n), my_chains(10 * n));
}

namespace {

std::string separated(const std::string& separator, const std::string& item, size_t n) {
    std::string out = item;
    out.reserve((item.size() + separator.size()) * n);
    for (size_t i = 1; i < n; ++i) { out += separator; out += item; }
    return out;
}

// Flat chains as applications write them: an ORM's OR of thousands of
// terms, long AND chains, UNION ALL of many branches, JOIN chains.
std::vector<Case> flat_chains(Dialect dialect, size_t n) {
    const std::string on = dialect == Dialect::MySQL ? " ON 1" : " ON true";
    std::vector<Case> cases = {
        {"or", "SELECT 1 FROM t WHERE " + separated(" OR ", "a = 1", n)},
        {"and", "SELECT 1 FROM t WHERE " + separated(" AND ", "a = 1", n)},
        {"union_all", separated(" UNION ALL ", "SELECT a FROM t", n)},
        {"union", separated(" UNION ", "SELECT a FROM t", n)},
        {"intersect", separated(" INTERSECT ", "SELECT a FROM t", n)},
        {"except", separated(" EXCEPT ", "SELECT a FROM t", n)},
        {"join", "SELECT 1 FROM t AS t0" + separated("", " JOIN t AS u" + on, n)},
        {"or_in_parentheses", "SELECT 1 FROM t WHERE (" + separated(" OR ", "a = 1", n) + ") AND b = 'x'"},
        // Nine nodes a term: half as many fit the default 4 MiB arena.
        {"or_of_ands", "SELECT 1 FROM t WHERE " + separated(" OR ", "(a = 1 AND b = 'x')", n / 2)},
    };
    // MySQL's || is OR (or CONCAT under PIPES_AS_CONCAT): associative.
    if (dialect == Dialect::MySQL) cases.push_back({"pipes", "SELECT " + separated(" || ", "a", n) + " FROM t"});
    return cases;
}

template <Dialect D>
void flat_chains_parse(size_t n) {
    for (const auto& c : flat_chains(D, n)) {
        SCOPED_TRACE(std::string(c.name) + " x" + std::to_string(n));
        Parser<D> parser;
        ParseResult result;
        on_small_stack([&] { result = parser.parse(c.sql.data(), c.sql.size()); });
        ASSERT_EQ(result.status, ParseResult::OK)
            << std::string(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len);
        EXPECT_TRUE(result.full_input);
        // Regrouped (balanced) or one node over all operands: shallow.
        EXPECT_FALSE(ast_deeper_than(result.ast, 48));
        // The emitted statement is the statement.
        Arena output(65536, 64u << 20);
        Emitter<D> emitter(output);
        emitter.emit(result.ast);
        const StringRef emitted = emitter.result();
        ASSERT_NE(emitted.ptr, nullptr);
        EXPECT_EQ(std::string(emitted.ptr, emitted.len), c.sql);
        on_small_stack([&] { consume<D>(c.sql); });
        if (kTimed) EXPECT_LT(parse_ms(D, c.sql), 100.0);
    }
}

template <Dialect D>
void digest_is(const std::string& sql, uint64_t expected) {
    Parser<D> parser;
    auto result = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(result.ok());
    Arena arena(65536, 64u << 20);
    Digest<D> digest(arena);
    EXPECT_EQ(digest.compute(result.ast).hash, expected);
    EXPECT_EQ(digest.compute(sql.data(), sql.size()).hash, expected);
}

} // namespace

TEST(ParseLimits, PostgreSQLFlatChainsOfTenThousandTerms) {
    flat_chains_parse<Dialect::PostgreSQL>(1000);
    flat_chains_parse<Dialect::PostgreSQL>(10000);
}

TEST(ParseLimits, MySQLFlatChainsOfTenThousandTerms) {
    flat_chains_parse<Dialect::MySQL>(1000);
    flat_chains_parse<Dialect::MySQL>(10000);
}

// Runs of up to kMaxLeftDeepRun links keep the left-deep shape they always
// had; a longer run is regrouped without changing its operands' order.
TEST(ParseLimits, ShortRunsStayLeftDeepLongRunsBalance) {
    for (size_t terms : {kMaxLeftDeepRun + 1, kMaxLeftDeepRun + 2, size_t{1000}}) {
        const std::string sql = "SELECT 1 FROM t WHERE " + separated(" OR ", "a = 1", terms);
        Parser<Dialect::PostgreSQL> parser;
        auto result = parser.parse(sql.data(), sql.size());
        ASSERT_TRUE(result.ok());
        const AstNode* where = result.ast->first_child;
        while (where && where->type != NodeType::NODE_WHERE_CLAUSE) where = where->next_sibling;
        ASSERT_NE(where, nullptr);
        size_t spine = 0;
        for (const AstNode* node = where->first_child; node && node->type == NodeType::NODE_BINARY_OP &&
             node->value().equals_ci("OR", 2); node = node->first_child) ++spine;
        if (terms - 1 <= kMaxLeftDeepRun) EXPECT_EQ(spine, terms - 1);
        else EXPECT_LE(spine, size_t{11});
        size_t comparisons = 0;  // in order, all present
        std::vector<const AstNode*> stack{where->first_child};
        while (!stack.empty()) {
            const AstNode* node = stack.back(); stack.pop_back();
            if (node->type == NodeType::NODE_BINARY_OP && node->value().equals_ci("OR", 2)) {
                EXPECT_EQ(node->first_child->next_sibling->next_sibling, nullptr);
                stack.push_back(node->first_child->next_sibling);
                stack.push_back(node->first_child);
            } else {
                EXPECT_TRUE(node->value().equals_ci("=", 1));
                ++comparisons;
            }
        }
        EXPECT_EQ(comparisons, terms);
    }
}

// A budget spent to its last byte is exhausted: lookahead copies already see
// the input ended, so the result must be refused, not returned.
TEST(ParseLimits, ABudgetSpentExactlyIsExhausted) {
    ParseBudget budget;
    budget.start(100);
    budget.charge(ParseBudget::bytes_for(100) - 1);
    EXPECT_FALSE(budget.spent());
    EXPECT_FALSE(budget.exhausted);
    budget.charge(1);
    EXPECT_TRUE(budget.spent());
    EXPECT_TRUE(budget.exhausted);
}

// Callers match statements by digest: regrouping a chain must not change
// one. The hashes are those of the parser before chains were regrouped.
TEST(ParseLimits, LongChainDigestsAreUnchanged) {
    const std::string or_chain = "SELECT 1 FROM t WHERE " + separated(" OR ", "a = 1", 10000);
    const std::string and_chain = "SELECT 1 FROM t WHERE " + separated(" AND ", "a = 'x'", 10000);
    digest_is<Dialect::PostgreSQL>(or_chain, 0xd3515169a8d9bd9eULL);
    digest_is<Dialect::MySQL>(or_chain, 0xd3515169a8d9bd9eULL);
    digest_is<Dialect::PostgreSQL>(and_chain, 0x8a24666ed6befd4aULL);
    digest_is<Dialect::MySQL>(and_chain, 0x8a24666ed6befd4aULL);
}

namespace {

// Chains of operators that do not associate: + - * overflow or round at each
// step, and PostgreSQL resolves || operand types pairwise.
std::vector<Case> arithmetic_chains(Dialect dialect, size_t n) {
    std::vector<Case> cases = {
        {"plus", "SELECT " + separated(" + ", "a", n) + " FROM t"},
        {"minus", "SELECT 1 FROM t WHERE x = " + separated(" - ", "a", n)},
        {"times", "SELECT " + separated(" * ", "a", n) + " FROM t"},
        {"update_plus", "UPDATE t SET x = " + separated(" + ", "x", n) + " WHERE k = 1"},
    };
    if (dialect == Dialect::PostgreSQL) cases.push_back({"concat", "SELECT " + separated(" || ", "b", n) + " FROM t"});
    return cases;
}

// Length of the left spine of binary nodes under `node`.
size_t left_spine(const AstNode* node) {
    size_t links = 0;
    for (; node && node->type == NodeType::NODE_BINARY_OP; node = node->first_child) ++links;
    return links;
}

const AstNode* first_of_type(const AstNode* root, NodeType type) {
    std::vector<const AstNode*> stack{root};
    while (!stack.empty()) {
        const AstNode* node = stack.back(); stack.pop_back();
        if (node->type == type) return node;
        for (const AstNode* c = node->first_child; c; c = c->next_sibling) stack.push_back(c);
    }
    return nullptr;
}

template <Dialect D>
void arithmetic_chains_parse() {
    for (const auto& c : arithmetic_chains(D, 2000)) {
        SCOPED_TRACE(std::string(c.name) + " x2000");
        Parser<D> parser;
        ParseResult result;
        on_small_stack([&] { result = parser.parse(c.sql.data(), c.sql.size()); });
        ASSERT_EQ(result.status, ParseResult::OK)
            << std::string(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len);
        EXPECT_TRUE(result.full_input);
        // As written: one level a link.
        size_t spine = 0;
        std::vector<const AstNode*> stack{result.ast};
        while (!stack.empty()) {
            const AstNode* node = stack.back(); stack.pop_back();
            // A spine is measured from its top only.
            if (node->type == NodeType::NODE_BINARY_OP) {
                spine = std::max(spine, left_spine(node));
                for (const AstNode* n = node; n && n->type == NodeType::NODE_BINARY_OP; n = n->first_child)
                    if (n->first_child->next_sibling) stack.push_back(n->first_child->next_sibling);
                continue;
            }
            for (const AstNode* ch = node->first_child; ch; ch = ch->next_sibling) stack.push_back(ch);
        }
        EXPECT_EQ(spine, size_t{1999});
        Arena output(65536, 64u << 20);
        Emitter<D> emitter(output);
        emitter.emit(result.ast);
        ASSERT_NE(emitter.result().ptr, nullptr);
        EXPECT_EQ(std::string(emitter.result().ptr, emitter.result().len), c.sql);
        on_small_stack([&] { consume<D>(c.sql); });
        if (kTimed) EXPECT_LT(parse_ms(D, c.sql), 100.0);
    }
    for (const auto& c : arithmetic_chains(D, 10000)) {
        SCOPED_TRACE(std::string(c.name) + " x10000");
        Parser<D> parser;
        ParseResult result;
        on_small_stack([&] { result = parser.parse(c.sql.data(), c.sql.size()); });
        EXPECT_EQ(result.status, ParseResult::ERROR);
        EXPECT_EQ(std::string(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len),
                  "SQL parse depth limit exceeded");
        on_small_stack([&] { consume<D>(c.sql); });
    }
    // The longest chain at the deepest nesting, where parse-time checks walk
    // it from inside the parser's deepest recursion (PostgreSQL restricts
    // JSON_OBJECT and DEFAULT operands; MySQL checks VALUES and partition
    // expressions).
    const std::string chain = separated(" + ", "a", 1900);
    const std::vector<std::string> deep = {
        "SELECT " + nest("JSON_OBJECT('k' : ", chain, ")", 120),
        "SELECT " + nest("coalesce(", chain, ")", 120),
        "SELECT " + nest("(", chain, ")", 120),
        "INSERT INTO a (x) VALUES (" + nest("(", chain, ")", 120) + ")",
        "CREATE TABLE t (x int DEFAULT " + nest("(", chain, ")", 120) + ")",
        "CREATE TABLE t (x int) PARTITION BY RANGE (" + nest("(", chain, ")", 120) + ") (PARTITION p0 VALUES LESS THAN (1))",
    };
    for (const auto& sql : deep) {
        SCOPED_TRACE(sql.substr(0, 40));
        on_small_stack([&] { consume<D>(sql); });
    }
}

// The library's evaluator on the first select item of `sql`, on a small stack.
template <Dialect D>
sql_engine::Value evaluate(const std::string& sql) {
    Parser<D> parser;
    auto result = parser.parse(sql.data(), sql.size());
    EXPECT_TRUE(result.ok()) << sql.substr(0, 80);
    sql_engine::Value value = sql_engine::value_null();
    if (!result.ast) return value;
    const AstNode* item = first_of_type(result.ast, NodeType::NODE_SELECT_ITEM);
    EXPECT_NE(item, nullptr);
    if (!item) return value;
    sql_engine::FunctionRegistry<D> functions;
    functions.register_builtins();
    std::function<sql_engine::Value(StringRef)> resolve = [](StringRef) { return sql_engine::value_null(); };
    std::string error;
    on_small_stack([&] {
        try { value = sql_engine::evaluate_expression<D>(item->first_child, resolve, functions, parser.arena()); }
        catch (const std::runtime_error& e) { error = e.what(); }
    });
    if (!error.empty()) throw std::runtime_error(error);
    return value;
}

template <Dialect D>
std::string evaluation_error(const std::string& sql) {
    try { (void)evaluate<D>(sql); } catch (const std::runtime_error& e) { return e.what(); }
    return "";
}

} // namespace

TEST(ParseLimits, PostgreSQLArithmeticChainsKeepTheirShapeUpToTheCap) {
    arithmetic_chains_parse<Dialect::PostgreSQL>();
}

TEST(ParseLimits, MySQLArithmeticChainsKeepTheirShapeUpToTheCap) {
    arithmetic_chains_parse<Dialect::MySQL>();
}

// (9223372036854775807 + 1) + (-1) is out of range at the first step in
// PostgreSQL and MySQL; 9223372036854775807 + (1 + -1) is not. The library's
// evaluator raises each server's error. The chain is longer than
// kMaxLeftDeepRun, so a regrouping would have shown.
TEST(ParseLimits, AdditionOverflowsWhereTheServerDoes) {
    const std::string overflow = "SELECT 9223372036854775807 + 1 + -1" + separated("", " + 0", 30);
    const std::string grouped = "SELECT 9223372036854775807 + (1 + -1)" + separated("", " + 0", 30);
    EXPECT_EQ(evaluation_error<Dialect::PostgreSQL>(overflow), "bigint out of range");
    EXPECT_EQ(evaluation_error<Dialect::MySQL>(overflow), "BIGINT value is out of range");
    for (auto value : {evaluate<Dialect::PostgreSQL>(grouped), evaluate<Dialect::MySQL>(grouped)}) {
        ASSERT_EQ(value.tag, sql_engine::Value::TAG_INT64);
        EXPECT_EQ(value.int_val, INT64_MAX);
    }
    EXPECT_EQ(evaluation_error<Dialect::PostgreSQL>("SELECT -9223372036854775807 - 1 - 1"), "bigint out of range");
    EXPECT_EQ(evaluation_error<Dialect::PostgreSQL>("SELECT 4611686018427387904 * 2"), "bigint out of range");
}

// 1e16 + 1 rounds back to 1e16: summed left to right, 999 ones vanish; any
// regrouping would keep some of them.
TEST(ParseLimits, FloatSumsEvaluateLeftToRight) {
    const std::string sql = "SELECT 1e16" + separated("", " + 1.0", 999);
    double expected = 1e16;
    for (int i = 0; i < 999; ++i) expected += 1.0;
    for (auto value : {evaluate<Dialect::PostgreSQL>(sql), evaluate<Dialect::MySQL>(sql)}) {
        ASSERT_EQ(value.tag, sql_engine::Value::TAG_DOUBLE);
        EXPECT_EQ(value.double_val, expected);
    }
}
