#include <gtest/gtest.h>
#include "sql_parser/sql_tools.h"
#include "sql_parser/parser.h"
#include <random>
#include <string>

using namespace sql_parser;

namespace {
std::string text(StringRef ref) { return std::string(ref.ptr, ref.len); }

void check_lossless(const std::string& sql, const SqlLexOptions& options) {
    size_t offset = 0;
    for (const auto& token : tokenize_sql(sql, options)) {
        ASSERT_GT(token.source.len, 0u);
        ASSERT_EQ(token.offset, offset);
        ASSERT_EQ(token.source.ptr, sql.data() + offset);
        offset += token.source.len;
        ASSERT_LE(offset, sql.size());
    }
    EXPECT_EQ(offset, sql.size());
    SqlFormatOptions format;
    format.lexer = options;
    EXPECT_EQ(format_sql(sql, format), sql);
}
}

TEST(SqlTools, LosslessSourceAndTrivia) {
    SqlLexOptions mysql{SqlDialect::MySQL};
    const std::string sql = " \tSELECT /*+ BKA(t) */ `a`, 'b;''c' # hi\n FROM t; /*!80000 SET x=1 */\n";
    check_lossless(sql, mysql);
    const auto tokens = tokenize_sql(sql, mysql);
    EXPECT_EQ(tokens[0].type, TokenType::TK_WHITESPACE);
    EXPECT_EQ(tokens[1].type, TokenType::TK_SELECT);
    EXPECT_EQ(tokens[3].type, TokenType::TK_MYSQL_OPTIMIZER_HINT);
    bool comment = false;
    for (const auto& token : tokens) if (token.type == TokenType::TK_COMMENT) comment = true;
    EXPECT_TRUE(comment);
    check_lossless("SELECT /* nested /* ; */ x */ U&'a!0062' UESCAPE '!', $tag$a;b$tag$; -- end\n",
                   {SqlDialect::PostgreSQL});
}

TEST(SqlTools, IncompleteAndArbitraryBytes) {
    for (auto dialect : {SqlDialect::MySQL, SqlDialect::PostgreSQL, SqlDialect::Generic}) {
        SqlLexOptions options{dialect};
        for (const std::string sql : {"SELECT 'unclosed", "SELECT `unclosed", "SELECT \"unclosed",
                                      "/* unclosed", "SELECT 1e+", "SELECT (1", ""})
            check_lossless(sql, options);
        std::mt19937 rng(31);
        for (unsigned i = 0; i < 500; ++i) {
            std::string sql(i % 64, '\0');
            for (char& ch : sql) ch = static_cast<char>(rng() & 255);
            check_lossless(sql, options);
        }
    }
}

TEST(SqlTools, GenericQuotedNamesAndTemplates) {
    const std::string sql = "SELECT [x;y]],z], `a;b`, q'[c';d]', {{ call('}};') }}, {% if x %}1{% endif %}; SELECT 2;";
    check_lossless(sql, {});
    const auto statements = split_sql(sql);
    ASSERT_EQ(statements.size(), 2u);
    EXPECT_EQ(text(statements.back().source), "SELECT 2;");
    EXPECT_TRUE(statements[0].terminated);
    EXPECT_FALSE(statements[0].lexical_error);
    for (const std::string source : {"{# don't split; #} SELECT 1; SELECT 2;", "SELECT {{ {'a': 1}}}; SELECT 2;"}) {
        check_lossless(source, {});
        const auto batch = split_sql(source);
        ASSERT_EQ(batch.size(), 2u);
        EXPECT_FALSE(batch[0].lexical_error);
    }
}

TEST(SqlTools, SplitNativeStringsAndProcedures) {
    SqlSplitOptions options;
    options.lexer.dialect = SqlDialect::PostgreSQL;
    const auto pg = split_sql(" -- note\n SELECT $$a;b$$; SELECT 'x;y'; SELECT 3", options);
    ASSERT_EQ(pg.size(), 3u);
    EXPECT_EQ(text(pg[0].source), "-- note\n SELECT $$a;b$$;");
    EXPECT_FALSE(pg[2].terminated);
    options.lexer.dialect = SqlDialect::MySQL;
    const auto mysql = split_sql("CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END; SELECT 3;", options);
    ASSERT_EQ(mysql.size(), 2u);
    EXPECT_EQ(text(mysql[0].source), "CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END;");
    options.keep_semicolon = false;
    const auto trimmed = split_sql(" ; SELECT ';'; SELECT 2;", options);
    ASSERT_EQ(trimmed.size(), 2u);
    EXPECT_EQ(text(trimmed[0].source), "SELECT ';'");
    EXPECT_EQ(text(trimmed[1].source), "SELECT 2");
    const auto malformed = split_sql("SELECT 1; SELECT 'open", options);
    ASSERT_EQ(malformed.size(), 2u);
    EXPECT_TRUE(malformed[1].lexical_error);
}

TEST(SqlTools, SplitCompoundAndTransactionDistinction) {
    const auto generic = split_sql("BEGIN SELECT CASE WHEN 1 THEN 2 END; IF 1 THEN SELECT 3; END IF; END; SELECT 4;");
    ASSERT_EQ(generic.size(), 2u);
    EXPECT_EQ(text(generic[1].source), "SELECT 4;");
    const auto transaction = split_sql("BEGIN TRANSACTION; SELECT 1; COMMIT;");
    EXPECT_EQ(transaction.size(), 3u);
    EXPECT_EQ(split_sql("BEGIN DEFERRABLE; SELECT 1; COMMIT;").size(), 3u);
    EXPECT_EQ(split_sql("BEGIN NOT DEFERRABLE; SELECT 1; COMMIT;").size(), 3u);
    for (const std::string start : {"BEGIN TRAN", "BEGIN DEFERRED", "BEGIN IMMEDIATE",
                                   "BEGIN EXCLUSIVE TRANSACTION", "BEGIN DISTRIBUTED TRAN"}) {
        const std::string source = start + "; SELECT 1; COMMIT; SELECT 2;";
        const auto batch = split_sql(source);
        ASSERT_EQ(batch.size(), 4u) << start;
        EXPECT_EQ(text(batch[0].source), start + ";");
        EXPECT_FALSE(batch[0].lexical_error);
    }
    EXPECT_EQ(split_sql("BEGIN NOT /* comment */ DEFERRABLE; SELECT 1; COMMIT;").size(), 3u);
    const auto not_atomic = split_sql("BEGIN NOT ATOMIC SELECT 1; SELECT 2; END; SELECT 3;");
    ASSERT_EQ(not_atomic.size(), 2u);
    EXPECT_FALSE(not_atomic[0].lexical_error);
    for (const std::string suffix : {"UPDATE", "SHARE", "NO KEY UPDATE", "KEY SHARE", "XML", "JSON"}) {
        const std::string source = "CREATE PROCEDURE p() BEGIN SELECT CASE a WHEN 1 THEN 2 END FOR " +
                                   suffix + "; END; SELECT 3;";
        const auto batch = split_sql(source);
        ASSERT_EQ(batch.size(), 2u) << suffix;
        EXPECT_FALSE(batch[0].lexical_error);
        EXPECT_EQ(text(batch[1].source), "SELECT 3;");
    }
    SqlSplitOptions pg;
    pg.lexer.dialect = SqlDialect::PostgreSQL;
    for (const std::string routine : {"CREATE FUNCTION f() RETURNS int LANGUAGE SQL",
                                      "CREATE OR REPLACE PROCEDURE p() LANGUAGE SQL"}) {
        const std::string source = routine + " BEGIN ATOMIC SELECT 1; SELECT 2; END; SELECT 3;";
        const auto batch = split_sql(source, pg);
        ASSERT_EQ(batch.size(), 2u);
        EXPECT_FALSE(batch[0].lexical_error);
        EXPECT_EQ(text(batch[1].source), "SELECT 3;");
    }
    EXPECT_EQ(split_sql("BEGIN; SELECT 1; COMMIT;", pg).size(), 3u);
    EXPECT_EQ(split_sql("CREATE TABLE t (begin int, atomic int); SELECT 1;", pg).size(), 2u);
    for (const std::string source : {
        "CREATE FUNCTION f(begin atomic) RETURNS int LANGUAGE SQL RETURN 1; SELECT 2;",
        "CREATE FUNCTION f() RETURNS int LANGUAGE SQL RETURN begin atomic; SELECT 2;",
        "CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 FROM begin atomic; END; SELECT 2;",
        "CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END if; END; SELECT 2;",
        "CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT t.end FROM t; END; SELECT 2;",
        "CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC BEGIN ATOMIC SELECT 1; END; SELECT 2; END; SELECT 2;"}) {
        const auto batch = split_sql(source, pg);
        ASSERT_EQ(batch.size(), 2u) << source;
        EXPECT_FALSE(batch[0].lexical_error);
        EXPECT_EQ(text(batch[1].source), "SELECT 2;");
    }
    SqlSplitOptions mysql;
    mysql.lexer.dialect = SqlDialect::MySQL;
    const auto routine = split_sql("CREATE PROCEDURE p() BEGIN DECLARE a INT; SET a=1; END; SELECT 2;", mysql);
    ASSERT_EQ(routine.size(), 2u);
    EXPECT_EQ(text(routine[1].source), "SELECT 2;");
    const auto nested = split_sql("/*+ note */ CREATE PROCEDURE p() BEGIN CASE WHEN 1 THEN BEGIN SELECT 1; END; END CASE; END; SELECT 3;", mysql);
    ASSERT_EQ(nested.size(), 2u);
    EXPECT_FALSE(nested[0].lexical_error);
    EXPECT_EQ(text(nested[1].source), "SELECT 3;");
    EXPECT_EQ(split_sql("BEGIN; SELECT 1; COMMIT;", mysql).size(), 3u);
    const auto incomplete = split_sql("BEGIN SELECT 1; SELECT 2;");
    ASSERT_EQ(incomplete.size(), 1u);
    EXPECT_TRUE(incomplete[0].lexical_error);
    const auto batches = split_sql("USE foo;\nGO\nSELECT 1;\nGO 2 -- repeat\n");
    ASSERT_EQ(batches.size(), 4u);
    EXPECT_TRUE(batches[1].client_command);
    EXPECT_EQ(text(batches[3].source), "GO 2 -- repeat");
    EXPECT_TRUE(batches[3].client_command);
    EXPECT_EQ(split_sql("SELECT go FROM t; SELECT 'GO';").size(), 2u);
    std::string columns = "SELECT ";
    for (int i = 0; i < 40000; ++i) columns += "go,";
    columns += "go FROM t;";
    EXPECT_EQ(split_sql(columns).size(), 1u);
}

TEST(SqlTools, FormatCaseCommentsAndLayout) {
    SqlFormatOptions options;
    options.lexer.dialect = SqlDialect::MySQL;
    options.keyword_case = SqlCase::Upper;
    options.reindent = true;
    EXPECT_EQ(format_sql("select a, b from t where x = 'select'", options),
              "SELECT a,\n    b\nFROM t\nWHERE x = 'select'");
    EXPECT_EQ(format_sql("select 'a;b', `from` from t; select 2;", options),
              "SELECT 'a;b',\n    `from`\nFROM t;\nSELECT 2;");
    options.reindent = false;
    options.strip_comments = true;
    EXPECT_EQ(format_sql("select a/*x*/b, '/*keep*/' /*gone*/from t /*+ keep */", options),
              "SELECT a b, '/*keep*/' FROM t /*+ keep */");
    EXPECT_EQ(format_sql("select /*!80000 1 */ /*gone*/2", options), "SELECT /*!80000 1 */ 2");
    EXPECT_EQ(format_sql("select go from t", options), "SELECT go FROM t");
    EXPECT_EQ(format_sql("select * from data join user on 1", options), "SELECT * FROM data JOIN user ON 1");
    EXPECT_EQ(format_sql("select * from names", options), "SELECT * FROM names");
    EXPECT_EQ(format_sql("select x from t.select", options), "SELECT x FROM t.select");
    EXPECT_EQ(format_sql("select x from t./* comment */select", options), "SELECT x FROM t. select");
    EXPECT_EQ(format_sql("select delimiter from t", options), "SELECT delimiter FROM t");
    for (bool strip : {false, true}) {
        options.strip_whitespace = strip;
        EXPECT_EQ(format_sql("select 2--/*c*/1", options), "SELECT 2- - 1");
        EXPECT_EQ(format_sql("select 2---/*c*/1", options), "SELECT 2- - - 1");
    }
    options.strip_comments = false;
    options.strip_whitespace = true;
    EXPECT_EQ(format_sql("SELECT 1--\n", options), "SELECT 1--\n");
    EXPECT_EQ(format_sql("SELECT 1-- x\n", options), "SELECT 1-- x");
    options.lexer.dialect = SqlDialect::Generic;
    EXPECT_EQ(format_sql("select go from t", options), "SELECT go FROM t");
    EXPECT_EQ(format_sql("select 1;\nGO 2\nselect 3;", options), "select 1;\nGO 2\nselect 3;");
    options.lexer.dialect = SqlDialect::PostgreSQL;
    options.strip_comments = false;
    options.strip_whitespace = true;
    EXPECT_EQ(format_sql("  select   'a'\n 'b'  -- comment\n  from t  ", options),
              "SELECT 'a'\n 'b' -- comment\nFROM t");
    EXPECT_EQ(format_sql("select 'unclosed", options), "select 'unclosed");
}
