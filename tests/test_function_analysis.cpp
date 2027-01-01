#include "sql_parser/function_analysis.h"
#include "sql_parser/parser.h"
#include <gtest/gtest.h>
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
    const auto utc = analyze<Dialect::MySQL>("SELECT UTC_DATE, UTC_TIME, UTC_TIMESTAMP, UTC_DATE(), UTC_TIME(), UTC_TIMESTAMP()");
    EXPECT_TRUE(utc.complete);
    EXPECT_EQ(utc.names, (std::vector<std::string>{"UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP"}));
    const auto quoted_utc = analyze<Dialect::MySQL>("SELECT `UTC_DATE`, `UTC_TIME`, `UTC_TIMESTAMP`");
    EXPECT_TRUE(quoted_utc.complete);
    EXPECT_TRUE(quoted_utc.names.empty());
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

TEST(FunctionAnalysis, MySQLSpecialArgumentSyntax) {
    const auto result = analyze<Dialect::MySQL>(
        "SELECT TRIM(BOTH f() FROM g()), POSITION(h() IN i()), "
        "DATE_SUB(d, INTERVAL j() DAY), CHAR(k() USING utf8mb4)");
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.names, (std::vector<std::string>{"TRIM", "F", "G", "POSITION", "H", "I", "DATE_SUB", "J", "CHAR", "K"}));
    EXPECT_FALSE(analyze<Dialect::MySQL>("SELECT DATE_ADD(d, INTERVAL f() garbage)").complete);
}

TEST(FunctionAnalysis, OrdinaryFunctionNamesAreUnrestricted) {
    const auto mysql = analyze<Dialect::MySQL>("SELECT ACOS(0), GET_LOCK('x', 1), my_custom_fn(1)");
    EXPECT_TRUE(mysql.complete);
    EXPECT_EQ(mysql.names, (std::vector<std::string>{"ACOS", "GET_LOCK", "MY_CUSTOM_FN"}));
    const auto pg = analyze<Dialect::PostgreSQL>("SELECT ARRAY_LENGTH(ARRAY[1,2], 1), JSONB_BUILD_OBJECT('x',1), my_custom_fn(1)");
    EXPECT_TRUE(pg.complete);
    EXPECT_EQ(pg.names, (std::vector<std::string>{"array_length", "jsonb_build_object", "my_custom_fn"}));
}

TEST(FunctionAnalysis, ReservedNamesAndJsonValueSyntax) {
    auto mysql = analyze<Dialect::MySQL>("SELECT INSERT(F(), 2, 1, G()), LEFT(H(), 1), RIGHT(I(), 2), "
        "JSON_VALUE(J(), '$.x' RETURNING DECIMAL(8,2) DEFAULT 0 ON EMPTY ERROR ON ERROR)");
    EXPECT_TRUE(mysql.complete);
    EXPECT_EQ(mysql.names, (std::vector<std::string>{"INSERT", "F", "G", "LEFT", "H", "RIGHT", "I", "JSON_VALUE", "J"}));
    auto pg = analyze<Dialect::PostgreSQL>("SELECT COLLATION FOR (f())");
    EXPECT_TRUE(pg.complete);
    EXPECT_EQ(pg.names, (std::vector<std::string>{"pg_collation_for", "f"}));
}

TEST(FunctionAnalysis, BareNamesInStatementContext) {
    EXPECT_TRUE(analyze<Dialect::MySQL>("LOAD DATA INFILE 'x' INTO TABLE t (`CURRENT_TIMESTAMP`)").names.empty());
    EXPECT_TRUE(analyze<Dialect::PostgreSQL>("SET application_name TO current_schema").names.empty());
    const auto ddl = analyze<Dialect::MySQL>("CREATE TABLE t (ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE LOCALTIME)");
    EXPECT_TRUE(ddl.complete);
    EXPECT_EQ(ddl.names, (std::vector<std::string>{"CURRENT_TIMESTAMP", "LOCALTIME"}));
    const auto ordering = analyze<Dialect::PostgreSQL>("SELECT f() OFFSET i() LIMIT h()");
    EXPECT_TRUE(ordering.complete);
    EXPECT_EQ(ordering.names, (std::vector<std::string>{"f", "h", "i"}));
}

TEST(FunctionAnalysis, MySQLSpecialFunctionOperands) {
    EXPECT_TRUE(analyze<Dialect::MySQL>("SELECT POSITION('a' IN s COLLATE utf8mb4_bin)").complete);
    EXPECT_TRUE(analyze<Dialect::MySQL>("SELECT POSITION(1 | 2 IN '3')").complete);
    EXPECT_FALSE(analyze<Dialect::MySQL>("SELECT POSITION(DEFAULT | 1 IN 'x')").complete);
    EXPECT_FALSE(analyze<Dialect::MySQL>("SELECT POSITION(t.* | 1 IN 'x')").complete);
    EXPECT_TRUE(analyze<Dialect::MySQL>("SELECT CHAR(65 USING 'utf8mb4')").complete);
    EXPECT_FALSE(analyze<Dialect::MySQL>("SELECT TRIM(FROM s)").complete);
    EXPECT_TRUE(analyze<Dialect::MySQL>("SELECT TRIM(BOTH FROM s), TRIM('x' FROM s)").complete);
}

TEST(FunctionAnalysis, ExplicitCasts) {
    const auto mysql = analyze<Dialect::MySQL>("SELECT CONVERT(a, CHAR), CAST(f() AS JSON)");
    EXPECT_TRUE(mysql.complete);
    EXPECT_EQ(mysql.names, (std::vector<std::string>{"CONVERT", "CAST", "F"}));
    const auto pg = analyze<Dialect::PostgreSQL>("SELECT CAST(f() AS integer), g()::text, DATE '2020-01-01'");
    EXPECT_TRUE(pg.complete);
    EXPECT_EQ(pg.names, (std::vector<std::string>{"cast", "f", "g"}));
    EXPECT_TRUE(analyze<Dialect::PostgreSQL>("SELECT 1::integer, DATE '2020-01-01'").names.empty());
}

TEST(FunctionAnalysis, MySQLSubqueriesInDoAndCall) {
    const auto result = analyze<Dialect::MySQL>("DO CHAR((SELECT f())), POSITION((SELECT g()) IN 'x')");
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.names, (std::vector<std::string>{"CHAR", "F", "POSITION", "G"}));
    const auto call = analyze<Dialect::MySQL>("CALL p(CHAR((SELECT f())), POSITION((SELECT g()) IN 'x'))");
    EXPECT_FALSE(call.complete); // The procedure body is unavailable.
    EXPECT_EQ(call.names, (std::vector<std::string>{"CHAR", "F", "POSITION", "G"}));
    Parser<Dialect::MySQL> parser;
    for (const char* sql : {"DO CHAR((SELECT 65))", "DO POSITION((SELECT 1) IN 'x')",
                          "CALL p(CHAR((SELECT 65)))", "CALL p(POSITION((SELECT 1) IN 'x'))"}) {
        const auto parsed = parser.parse(sql, std::strlen(sql));
        EXPECT_TRUE(parsed.ok()) << sql;
        EXPECT_TRUE(parsed.full_input) << sql;
    }
}
