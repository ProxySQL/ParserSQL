#include "sql_parser/function_analysis.h"
#include "sql_parser/parser.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <string_view>

using namespace sql_parser;

namespace {
template <Dialect D>
FunctionAnalysis analyze(std::string_view query, AstWalkLimits limits = {}) {
    ParserConfig config;
    config.allow_mysql_expanded_distinct = true;
    Parser<D> parser(config);
    return analyze_functions(D, parser.parse_all(query.data(), query.size()), limits);
}
}

TEST(FunctionAnalysis, MySQLNestedAndQualifiedCalls) {
    const auto result = analyze<Dialect::MySQL>(
        "SELECT outer_fn(ABS(1), db.custom_fn(2)), abs(3), COUNT(*) FROM t");
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.names, (std::vector<std::string>{"OUTER_FN", "ABS", "db.custom_fn", "COUNT"}));
}

TEST(FunctionAnalysis, PostgreSQLQualifiedAndTableCalls) {
    const auto result = analyze<Dialect::PostgreSQL>(
        "SELECT custom(ABS(i)), pg_catalog.lower('x'), public.\"Mixed\"(1) FROM generate_series(1, 3) AS s(i)");
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.names, (std::vector<std::string>{"custom", "abs", "pg_catalog.lower", "public.\"Mixed\"", "generate_series"}));
}

TEST(FunctionAnalysis, MultipleStatementsAndSpecialForms) {
    const auto mysql = analyze<Dialect::MySQL>("SELECT GROUP_CONCAT(f(x)), EXTRACT(YEAR FROM ts) FROM t; SELECT f(1)");
    EXPECT_TRUE(mysql.complete);
    EXPECT_EQ(mysql.names, (std::vector<std::string>{"GROUP_CONCAT", "F", "EXTRACT"}));
    const auto pg = analyze<Dialect::PostgreSQL>("SELECT EXTRACT(YEAR FROM f()), TRIM(g()); SELECT f()");
    EXPECT_TRUE(pg.complete);
    EXPECT_EQ(pg.names, (std::vector<std::string>{"extract", "f", "trim", "g"}));
}

TEST(FunctionAnalysis, NoCallsAndIncompleteInput) {
    const auto mysql = analyze<Dialect::MySQL>("SELECT 'f(1)', x FROM t WHERE x IN (1, 2)");
    EXPECT_TRUE(mysql.complete);
    EXPECT_TRUE(mysql.names.empty());
    const auto pg = analyze<Dialect::PostgreSQL>("SELECT 1 /* ignored(x) */");
    EXPECT_TRUE(pg.complete);
    EXPECT_TRUE(pg.names.empty());
    EXPECT_FALSE(analyze<Dialect::PostgreSQL>("SELECT f(").complete);
    EXPECT_FALSE(analyze<Dialect::PostgreSQL>("DO $$ BEGIN PERFORM f(); END $$").complete);
    EXPECT_FALSE(analyze<Dialect::MySQL>("SELECT f(1)", {1, 1}).complete);
}

TEST(FunctionAnalysis, BareValueFunctions) {
    const auto mysql = analyze<Dialect::MySQL>("SELECT CURRENT_TIMESTAMP, `CURRENT_TIMESTAMP`, CURRENT_USER()");
    EXPECT_TRUE(mysql.complete);
    EXPECT_EQ(mysql.names, (std::vector<std::string>{"CURRENT_TIMESTAMP", "CURRENT_USER"}));
    const auto pg = analyze<Dialect::PostgreSQL>("SELECT CURRENT_TIMESTAMP, CURRENT_USER, \"CURRENT_USER\"");
    EXPECT_TRUE(pg.complete);
    EXPECT_EQ(pg.names, (std::vector<std::string>{"current_timestamp", "current_user"}));
}

TEST(FunctionAnalysis, ExplainExecuteIsIncomplete) {
    const auto no_args = analyze<Dialect::PostgreSQL>("EXPLAIN ANALYZE EXECUTE p");
    EXPECT_FALSE(no_args.complete);
    const auto args = analyze<Dialect::PostgreSQL>("EXPLAIN ANALYZE EXECUTE p(f(1))");
    EXPECT_FALSE(args.complete);
    EXPECT_EQ(args.names, (std::vector<std::string>{"f"}));
}

TEST(FunctionAnalysis, CommonBuiltinCatalogs) {
    const auto& mysql = common_builtin_function_names(Dialect::MySQL);
    const auto& pgsql = common_builtin_function_names(Dialect::PostgreSQL);
    for (const auto* names : {&mysql, &pgsql}) {
        EXPECT_GE(names->size(), 100u);
        EXPECT_TRUE(std::is_sorted(names->begin(), names->end()));
        EXPECT_EQ(std::adjacent_find(names->begin(), names->end()), names->end());
    }
    for (std::string_view name : {"ABS", "COUNT", "GET_LOCK", "JSON_EXTRACT", "ROW_NUMBER"}) {
        EXPECT_TRUE(std::binary_search(mysql.begin(), mysql.end(), name)) << name;
    }
    for (std::string_view name : {"abs", "count", "generate_series", "jsonb_agg", "set_config", "unnest"}) {
        EXPECT_TRUE(std::binary_search(pgsql.begin(), pgsql.end(), name)) << name;
    }
    EXPECT_FALSE(std::binary_search(mysql.begin(), mysql.end(), "GENERATE_SERIES"));
    EXPECT_FALSE(std::binary_search(pgsql.begin(), pgsql.end(), "get_lock"));
    EXPECT_FALSE(std::binary_search(pgsql.begin(), pgsql.end(), "ifnull"));
}
