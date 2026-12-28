#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/digest.h"

using namespace sql_parser;

// Helper struct to hold digest results as stable std::string + hash
struct StableDigest {
    std::string normalized;
    uint64_t hash;
};

class MySQLDigestTest : public ::testing::Test {
protected:
    Parser<Dialect::MySQL> parser;

    // AST-based digest (parses SQL, invalidates previous arena allocations)
    StableDigest digest_ast(const char* sql) {
        auto r = parser.parse(sql, strlen(sql));
        Digest<Dialect::MySQL> digest(parser.arena());
        DigestResult dr;
        if (r.ast) {
            dr = digest.compute(r.ast);
        } else {
            dr = digest.compute(sql, strlen(sql));
        }
        return StableDigest{std::string(dr.normalized.ptr, dr.normalized.len), dr.hash};
    }

    // Token-level digest (uses arena but does NOT call parse, so arena is stable
    // within a single call but may be invalidated by subsequent parse calls)
    StableDigest digest_token(const char* sql) {
        parser.reset();
        Digest<Dialect::MySQL> digest(parser.arena());
        auto dr = digest.compute(sql, strlen(sql));
        return StableDigest{std::string(dr.normalized.ptr, dr.normalized.len), dr.hash};
    }

    std::string normalized(const char* sql) {
        return digest_ast(sql).normalized;
    }

    std::string normalized_token(const char* sql) {
        return digest_token(sql).normalized;
    }
};

// ========== Literal normalization ==========

TEST_F(MySQLDigestTest, IntegerLiteralNormalized) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE id = 42"),
              "SELECT * FROM t WHERE id = ?");
}

TEST_F(MySQLDigestTest, FloatLiteralNormalized) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE price > 3.14"),
              "SELECT * FROM t WHERE price > ?");
}

TEST_F(MySQLDigestTest, StringLiteralNormalized) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE name = 'Alice'"),
              "SELECT * FROM t WHERE name = ?");
}

TEST_F(MySQLDigestTest, MultipleLiteralsNormalized) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE a = 1 AND b = 'x' AND c = 3.14"),
              "SELECT * FROM t WHERE a = ? AND b = ? AND c = ?");
}

// ========== Same query, different literals => same hash ==========

TEST_F(MySQLDigestTest, SameQueryDifferentInts) {
    auto d1 = digest_ast("SELECT * FROM t WHERE id = 1");
    auto d2 = digest_ast("SELECT * FROM t WHERE id = 999");
    EXPECT_EQ(d1.hash, d2.hash);
}

TEST_F(MySQLDigestTest, SameQueryDifferentStrings) {
    auto d1 = digest_ast("SELECT * FROM t WHERE name = 'Alice'");
    auto d2 = digest_ast("SELECT * FROM t WHERE name = 'Bob'");
    EXPECT_EQ(d1.hash, d2.hash);
}

TEST_F(MySQLDigestTest, DifferentQueriesDifferentHash) {
    auto d1 = digest_ast("SELECT * FROM t WHERE id = 1");
    auto d2 = digest_ast("SELECT * FROM t WHERE name = 1");
    EXPECT_NE(d1.hash, d2.hash);
}

TEST_F(MySQLDigestTest, DifferentTablesDifferentHash) {
    auto d1 = digest_ast("SELECT * FROM users WHERE id = 1");
    auto d2 = digest_ast("SELECT * FROM orders WHERE id = 1");
    EXPECT_NE(d1.hash, d2.hash);
}

// ========== IN list collapsing ==========

TEST_F(MySQLDigestTest, InListCollapsed) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE id IN (1, 2, 3)"),
              "SELECT * FROM t WHERE id IN (?)");
}

TEST_F(MySQLDigestTest, InListDifferentSizesSameHash) {
    auto d1 = digest_ast("SELECT * FROM t WHERE id IN (1, 2, 3)");
    auto d2 = digest_ast("SELECT * FROM t WHERE id IN (1, 2, 3, 4, 5)");
    EXPECT_EQ(d1.hash, d2.hash);
}

TEST_F(MySQLDigestTest, InListSingleValueSameHash) {
    auto d1 = digest_ast("SELECT * FROM t WHERE id IN (1)");
    auto d2 = digest_ast("SELECT * FROM t WHERE id IN (1, 2, 3)");
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== Keyword uppercasing ==========

TEST_F(MySQLDigestTest, KeywordsUppercased) {
    EXPECT_EQ(normalized_token("select * from t where id = 1"),
              "SELECT * FROM t WHERE id = ?");
}

TEST_F(MySQLDigestTest, KeywordsUppercasedFromAst) {
    EXPECT_EQ(normalized("select a from t where a = 1 and b = 2"),
              "SELECT a FROM t WHERE a = ? AND b = ?");
    EXPECT_EQ(normalized("select 1 union select 2"), "SELECT ? UNION SELECT ?");
    EXPECT_EQ(normalized("select a from t order by a desc"),
              "SELECT a FROM t ORDER BY a DESC");
}

// ========== Token-level fallback for Tier 2 ==========

TEST_F(MySQLDigestTest, TokenLevelInsert) {
    EXPECT_EQ(normalized_token("INSERT INTO users (name) VALUES ('Alice')"),
              "INSERT INTO users (name) VALUES (?)");
}

TEST_F(MySQLDigestTest, TokenLevelUpdate) {
    EXPECT_EQ(normalized_token("UPDATE users SET name = 'Bob' WHERE id = 42"),
              "UPDATE users SET name = ? WHERE id = ?");
}

TEST_F(MySQLDigestTest, TokenLevelDelete) {
    EXPECT_EQ(normalized_token("DELETE FROM users WHERE id = 1"),
              "DELETE FROM users WHERE id = ?");
}

TEST_F(MySQLDigestTest, TokenLevelCreateTable) {
    EXPECT_EQ(normalized_token("CREATE TABLE t (id INT DEFAULT 0)"),
              "CREATE TABLE t (id INT DEFAULT ?)");
}

TEST_F(MySQLDigestTest, TokenLevelInCollapsing) {
    EXPECT_EQ(normalized_token("SELECT * FROM t WHERE id IN (1, 2, 3, 4, 5)"),
              "SELECT * FROM t WHERE id IN (?)");
}

// ========== SET statement digest ==========

TEST_F(MySQLDigestTest, SetVariableDigest) {
    auto d1 = digest_ast("SET autocommit = 1");
    auto d2 = digest_ast("SET autocommit = 0");
    EXPECT_EQ(d1.hash, d2.hash);
}

TEST_F(MySQLDigestTest, QuotedUserVariablesNormalizeSafelyAndConsistently) {
    const char* plain_sql = "SELECT @plain";
    EXPECT_EQ(normalized(plain_sql), "SELECT @plain");
    EXPECT_EQ(normalized_token(plain_sql), "SELECT @plain");

    const char* select_sql = "SELECT @'a-b'";
    EXPECT_EQ(normalized(select_sql), "SELECT @?");
    EXPECT_EQ(normalized_token(select_sql), "SELECT @?");

    const char* set_sql = "SET @`a``b` = 1";
    EXPECT_EQ(normalized(set_sql), "SET @? = ?");
    EXPECT_EQ(normalized_token(set_sql), "SET @? = ?");
}

// ========== NULL and boolean literals ==========

TEST_F(MySQLDigestTest, NullPreserved) {
    EXPECT_EQ(normalized("SELECT * FROM t WHERE a IS NULL"),
              "SELECT * FROM t WHERE a IS NULL");
}

TEST_F(MySQLDigestTest, LimitDigest) {
    auto d1 = digest_ast("SELECT * FROM t LIMIT 10");
    auto d2 = digest_ast("SELECT * FROM t LIMIT 20");
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== Placeholder passthrough ==========

TEST_F(MySQLDigestTest, PlaceholderPassthrough) {
    EXPECT_EQ(normalized_token("SELECT * FROM t WHERE id = ?"),
              "SELECT * FROM t WHERE id = ?");
}

// ========== Hash stability ==========

TEST_F(MySQLDigestTest, HashStability) {
    auto d1 = digest_ast("SELECT * FROM users WHERE id = 1");
    EXPECT_NE(d1.hash, 0ULL);
    auto d2 = digest_ast("SELECT * FROM users WHERE id = 42");
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== Consistency: AST-based and token-level produce same hash ==========

TEST_F(MySQLDigestTest, AstAndTokenLevelConsistentForSimpleSelect) {
    auto d_ast = digest_ast("SELECT * FROM users WHERE id = 42");
    auto d_tok = digest_token("SELECT * FROM users WHERE id = 42");
    EXPECT_EQ(d_ast.normalized, d_tok.normalized);
    EXPECT_EQ(d_ast.hash, d_tok.hash);
}

// ========== Aliases ==========

TEST_F(MySQLDigestTest, AliasesKept) {
    EXPECT_EQ(normalized("SELECT @@autocommit AS a1"), "SELECT @@autocommit AS a1");
    EXPECT_EQ(normalized("SELECT x.c AS c1 FROM t AS x WHERE x.id = 1"),
              "SELECT x.c AS c1 FROM t AS x WHERE x.id = ?");
    EXPECT_EQ(normalized("SELECT x.a FROM t1 x JOIN t2 y ON x.id = y.id"),
              "SELECT x.a FROM t1 AS x JOIN t2 AS y ON x.id = y.id");
    EXPECT_EQ(normalized("UPDATE t AS x SET x.a = 1 WHERE x.id = 2"),
              "UPDATE t AS x SET x.a = ? WHERE x.id = ?");
}

TEST_F(MySQLDigestTest, StringLiteralAliasesNormalized) {
    EXPECT_EQ(normalized("SELECT 1 AS 'x'"), "SELECT ? AS ?");
    EXPECT_EQ(normalized("SELECT 1 AS \"x\""), "SELECT ? AS ?");
    EXPECT_EQ(normalized("SELECT a 'it''s' FROM t"), "SELECT a AS ? FROM t");
    EXPECT_EQ(normalized("SELECT 1 AS `x`"), "SELECT ? AS `x`");
    EXPECT_EQ(digest_ast("SELECT 1 AS 'x'").hash, digest_ast("SELECT 1 AS 'y'").hash);
    EXPECT_EQ(normalized("SELECT 1 AS 'x'"), normalized_token("SELECT 1 AS 'x'"));
}

TEST_F(MySQLDigestTest, AstAndTokenLevelConsistentForAliases) {
    auto d_ast = digest_ast("SELECT x.c AS c1 FROM t AS x WHERE x.id = 42");
    auto d_tok = digest_token("SELECT x.c AS c1 FROM t AS x WHERE x.id = 42");
    EXPECT_EQ(d_ast.normalized, d_tok.normalized);
    EXPECT_EQ(d_ast.hash, d_tok.hash);
}

TEST(PgSQLDigest, AliasesKept) {
    Parser<Dialect::PostgreSQL> parser;
    const char* sql = "SELECT a AS x FROM t AS y WHERE y.id = 1";
    auto r = parser.parse(sql, strlen(sql));
    ASSERT_NE(r.ast, nullptr);
    Digest<Dialect::PostgreSQL> digest(parser.arena());
    auto dr = digest.compute(r.ast);
    EXPECT_EQ(std::string(dr.normalized.ptr, dr.normalized.len), "SELECT a AS x FROM t AS y WHERE y.id = ?");
    // "x" is an identifier in PostgreSQL.
    const char* quoted = "SELECT a AS \"X y\" FROM t";
    r = parser.parse(quoted, strlen(quoted));
    ASSERT_NE(r.ast, nullptr);
    dr = digest.compute(r.ast);
    EXPECT_EQ(std::string(dr.normalized.ptr, dr.normalized.len), "SELECT a AS \"X y\" FROM t");
}

// ========== Bulk digest tests ==========

struct DigestTestCase {
    const char* sql1;
    const char* sql2;
    bool same_hash;
    const char* description;
};

static const DigestTestCase digest_bulk_cases[] = {
    {"SELECT * FROM t WHERE id = 1", "SELECT * FROM t WHERE id = 2", true, "different int literals"},
    {"SELECT * FROM t WHERE s = 'a'", "SELECT * FROM t WHERE s = 'b'", true, "different string literals"},
    {"SELECT * FROM t WHERE x = 1.5", "SELECT * FROM t WHERE x = 2.7", true, "different float literals"},
    {"SELECT * FROM t WHERE id IN (1,2)", "SELECT * FROM t WHERE id IN (1,2,3,4)", true, "in list sizes"},
    {"SELECT * FROM t LIMIT 10", "SELECT * FROM t LIMIT 100", true, "different limits"},
    {"SELECT * FROM t1 WHERE id = 1", "SELECT * FROM t2 WHERE id = 1", false, "different tables"},
    {"SELECT a FROM t WHERE id = 1", "SELECT b FROM t WHERE id = 1", false, "different columns"},
    {"SELECT * FROM t WHERE a = 1", "SELECT * FROM t WHERE b = 1", false, "different where cols"},
    {"SELECT * FROM t ORDER BY a", "SELECT * FROM t ORDER BY b", false, "different order"},
    {"SELECT a AS x FROM t", "SELECT a AS y FROM t", false, "different column aliases"},
    {"SELECT x.a FROM t1 AS x, t2 AS y WHERE x.id = y.id", "SELECT x.a FROM t1 AS y, t2 AS x WHERE x.id = y.id",
     false, "aliases bound to other tables"},
    // Keyword casing must not change the digest ...
    {"SELECT 1 UNION SELECT 2", "SELECT 1 union SELECT 2", true, "union keyword casing"},
    {"SELECT a FROM t WHERE a = 1 AND b = 2", "SELECT a FROM t WHERE a = 1 and b = 2", true, "AND keyword casing"},
    {"SELECT a FROM t ORDER BY a DESC", "SELECT a FROM t ORDER BY a desc", true, "DESC keyword casing"},
    {"SELECT DISTINCT a FROM t", "SELECT distinct a FROM t", true, "DISTINCT keyword casing"},
    {"SELECT a FROM t1 INNER JOIN t2 ON t1.a = t2.b", "SELECT a FROM t1 inner join t2 ON t1.a = t2.b", true, "join type casing"},
    {"SELECT COUNT(*) FROM t", "SELECT count(*) FROM t", true, "function name casing"},
    // ... but identifier casing must.
    {"SELECT a FROM MyTable", "SELECT a FROM mytable", false, "table name case is significant"},
    {"SELECT MyCol FROM t", "SELECT mycol FROM t", false, "column name case is significant"},
};

TEST(MySQLDigestBulk, HashConsistency) {
    Parser<Dialect::MySQL> parser;
    for (const auto& tc : digest_bulk_cases) {
        // Parse and digest first query, copy results
        auto r1 = parser.parse(tc.sql1, strlen(tc.sql1));
        Digest<Dialect::MySQL> d1(parser.arena());
        auto dr1 = r1.ast ? d1.compute(r1.ast) : d1.compute(tc.sql1, strlen(tc.sql1));
        std::string norm1(dr1.normalized.ptr, dr1.normalized.len);
        uint64_t hash1 = dr1.hash;

        // Parse and digest second query
        auto r2 = parser.parse(tc.sql2, strlen(tc.sql2));
        Digest<Dialect::MySQL> d2(parser.arena());
        auto dr2 = r2.ast ? d2.compute(r2.ast) : d2.compute(tc.sql2, strlen(tc.sql2));
        std::string norm2(dr2.normalized.ptr, dr2.normalized.len);
        uint64_t hash2 = dr2.hash;

        if (tc.same_hash) {
            EXPECT_EQ(hash1, hash2)
                << "Expected same hash: " << tc.description
                << "\n  SQL1: " << tc.sql1 << "\n  SQL2: " << tc.sql2
                << "\n  Norm1: " << norm1
                << "\n  Norm2: " << norm2;
        } else {
            EXPECT_NE(hash1, hash2)
                << "Expected different hash: " << tc.description
                << "\n  SQL1: " << tc.sql1 << "\n  SQL2: " << tc.sql2;
        }
    }
}

// ========== INSERT digest (AST-based) ==========

TEST_F(MySQLDigestTest, InsertDigestNormalized) {
    EXPECT_EQ(normalized("INSERT INTO t (a, b) VALUES (1, 'hello')"),
              "INSERT INTO t (a, b) VALUES (?, ?)");
}

TEST_F(MySQLDigestTest, InsertMultiRowCollapsed) {
    auto d1 = digest_ast("INSERT INTO t (a) VALUES (1)");
    auto d2 = digest_ast("INSERT INTO t (a) VALUES (1), (2), (3)");
    EXPECT_EQ(d1.normalized, d2.normalized);
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== PostgreSQL digest ==========

class PgSQLDigestTest : public ::testing::Test {
protected:
    Parser<Dialect::PostgreSQL> parser;

    // AST-based digest (parses SQL, invalidates previous arena allocations)
    StableDigest digest_ast(const char* sql) {
        auto r = parser.parse(sql, strlen(sql));
        Digest<Dialect::PostgreSQL> digest(parser.arena());
        DigestResult dr;
        if (r.ast) {
            dr = digest.compute(r.ast);
        } else {
            dr = digest.compute(sql, strlen(sql));
        }
        return StableDigest{std::string(dr.normalized.ptr, dr.normalized.len), dr.hash};
    }

    // Token-level digest (uses arena but does NOT call parse, so arena is stable
    // within a single call but may be invalidated by subsequent parse calls)
    StableDigest digest_token(const char* sql) {
        parser.reset();
        Digest<Dialect::PostgreSQL> digest(parser.arena());
        auto dr = digest.compute(sql, strlen(sql));
        return StableDigest{std::string(dr.normalized.ptr, dr.normalized.len), dr.hash};
    }

    std::string normalized(const char* sql) {
        return digest_ast(sql).normalized;
    }

    std::string normalized_token(const char* sql) {
        return digest_token(sql).normalized;
    }
};

// ========== Function name canonicalization ==========

TEST_F(PgSQLDigestTest, UndelimitedFunctionNamesFold) {
    auto lower = digest_ast("SELECT myfunc(a) FROM t");
    auto upper = digest_ast("SELECT MYFUNC(a) FROM t");
    EXPECT_EQ(lower.normalized, "SELECT myfunc(a) FROM t");
    EXPECT_EQ(upper.normalized, "SELECT myfunc(a) FROM t");
    EXPECT_EQ(lower.hash, upper.hash);
}

TEST_F(PgSQLDigestTest, DelimitedFunctionNameKeepsItsOwnSpelling) {
    // PostgreSQL folds undelimited names down, so "MYFUNC" is a different function.
    auto undelimited = digest_ast("SELECT myfunc(a) FROM t");
    auto delimited = digest_ast("SELECT \"MYFUNC\"(a) FROM t");
    EXPECT_EQ(delimited.normalized, "SELECT \"MYFUNC\"(a) FROM t");
    EXPECT_NE(undelimited.hash, delimited.hash);
}

TEST_F(PgSQLDigestTest, BasicDigest) {
    EXPECT_EQ(normalized_token("SELECT * FROM users WHERE id = 42"),
              "SELECT * FROM users WHERE id = ?");
}

TEST_F(PgSQLDigestTest, DollarPlaceholderPreserved) {
    EXPECT_EQ(normalized_token("SELECT * FROM users WHERE id = $1"),
              "SELECT * FROM users WHERE id = $1");
}

TEST_F(PgSQLDigestTest, InListCollapsed) {
    EXPECT_EQ(normalized_token("SELECT * FROM t WHERE id IN (1, 2, 3)"),
              "SELECT * FROM t WHERE id IN (?)");
}

TEST_F(PgSQLDigestTest, ReturningDigest) {
    EXPECT_EQ(normalized_token("INSERT INTO t (a) VALUES (1) RETURNING *"),
              "INSERT INTO t (a) VALUES (?) RETURNING *");
}

// ========== Transaction modes ==========

TEST_F(PgSQLDigestTest, TransactionCharacteristicsUppercased) {
    EXPECT_EQ(normalized("begin read only"), "BEGIN READ ONLY");
    EXPECT_EQ(normalized("begin isolation level serializable"),
              "BEGIN ISOLATION LEVEL SERIALIZABLE");
}

TEST_F(PgSQLDigestTest, TransactionCasingDoesNotChangeHash) {
    auto d1 = digest_ast("BEGIN READ ONLY");
    auto d2 = digest_ast("begin read only");
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== Token-level digest for various Tier 2 statements ==========

TEST_F(MySQLDigestTest, TokenLevelGrant) {
    std::string out = normalized_token("GRANT SELECT ON db.* TO 'user'@'host'");
    EXPECT_EQ(out, "GRANT SELECT ON db.* TO ?@?");
}

TEST_F(MySQLDigestTest, TokenLevelDropTable) {
    EXPECT_EQ(normalized_token("DROP TABLE IF EXISTS t"),
              "DROP TABLE IF EXISTS t");
}

// ========== Token-level VALUES collapsing ==========

TEST_F(MySQLDigestTest, TokenLevelValuesMultiRowCollapsed) {
    EXPECT_EQ(normalized_token("INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y'), (3, 'z')"),
              "INSERT INTO t (a, b) VALUES (?, ?)");
}

TEST_F(MySQLDigestTest, TokenLevelValuesMultiRowSameHash) {
    auto d1 = digest_token("INSERT INTO t (a) VALUES (1)");
    auto d2 = digest_token("INSERT INTO t (a) VALUES (1), (2), (3)");
    EXPECT_EQ(d1.hash, d2.hash);
}

// ========== Token-level digest trace ==========

namespace {

struct TracedDigest {
    std::string normalized;
    uint64_t hash;
    DigestTrace trace;
};

template <Dialect D>
TracedDigest traced(const std::string& sql) {
    Arena arena;
    Digest<D> digest(arena);
    TracedDigest out;
    const DigestResult dr = digest.compute(sql.data(), sql.size(), out.trace);
    out.normalized.assign(dr.normalized.ptr, dr.normalized.len);
    out.hash = dr.hash;
    return out;
}

std::string literal_source(const std::string& sql, const DigestTrace& trace, uint32_t n) {
    return sql.substr(trace.literals[n].offset, trace.literals[n].length);
}

}  // namespace

TEST(DigestTraceTest, ReportsLiteralsInSourceOrder) {
    const std::string sql = "UPDATE t SET a = a - 1, b = 'x' WHERE id = 4711;";
    const auto d = traced<Dialect::PostgreSQL>(sql);
    EXPECT_EQ(d.normalized, "UPDATE t SET a = a - ?, b = ? WHERE id = ?");
    ASSERT_EQ(d.trace.literal_count, 3u);
    EXPECT_EQ(d.trace.literals[0].type, TokenType::TK_INTEGER);
    EXPECT_EQ(literal_source(sql, d.trace, 0), "1");
    EXPECT_EQ(d.trace.literals[1].type, TokenType::TK_STRING);
    EXPECT_EQ(literal_source(sql, d.trace, 1), "'x'");  // source spelling, quotes included
    EXPECT_EQ(d.trace.literals[2].type, TokenType::TK_INTEGER);
    EXPECT_EQ(literal_source(sql, d.trace, 2), "4711");
    EXPECT_FALSE(d.trace.collapsed);
    EXPECT_FALSE(d.trace.delimited_identifier);
    EXPECT_FALSE(d.trace.comments);
    EXPECT_FALSE(d.trace.errors);
}

TEST(DigestTraceTest, SameTextAndHashAsUntracedDigest) {
    for (const std::string sql : {"SELECT a, b FROM t WHERE id = 5 AND name = 'bob'",
                                  "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y')",
                                  "SELECT * FROM t WHERE id IN (1, 2, 3)", "BEGIN"}) {
        Arena arena;
        Digest<Dialect::MySQL> digest(arena);
        const DigestResult plain = digest.compute(sql.data(), sql.size());
        const std::string plain_text(plain.normalized.ptr, plain.normalized.len);
        const auto d = traced<Dialect::MySQL>(sql);
        EXPECT_EQ(d.normalized, plain_text) << sql;
        EXPECT_EQ(d.hash, plain.hash) << sql;
    }
}

TEST(DigestTraceTest, ConsumedCoversTheFirstStatementOnly) {
    const std::string two = "SELECT 1; SELECT 2";
    const auto d = traced<Dialect::PostgreSQL>(two);
    EXPECT_EQ(d.normalized, "SELECT ?");
    EXPECT_EQ(d.trace.consumed, 9u);  // up to and including the ';'
    EXPECT_EQ(d.trace.literal_count, 1u);

    const std::string open = "SELECT 1";
    EXPECT_EQ(traced<Dialect::PostgreSQL>(open).trace.consumed, open.size());
}

TEST(DigestTraceTest, InListIsReportedAsCollapsed) {
    const auto d = traced<Dialect::PostgreSQL>("SELECT * FROM t WHERE id IN (1, 2, 3)");
    EXPECT_EQ(d.normalized, "SELECT * FROM t WHERE id IN (?)");
    EXPECT_TRUE(d.trace.collapsed);
}

TEST(DigestTraceTest, SingleRowOfPlainLiteralsIsExact) {
    const std::string sql = "INSERT INTO t (a, b) VALUES (5, 'x')";
    const auto d = traced<Dialect::PostgreSQL>(sql);
    EXPECT_EQ(d.normalized, "INSERT INTO t (a, b) VALUES (?, ?)");
    EXPECT_FALSE(d.trace.collapsed);
    ASSERT_EQ(d.trace.literal_count, 2u);
    EXPECT_EQ(literal_source(sql, d.trace, 0), "5");
    EXPECT_EQ(literal_source(sql, d.trace, 1), "'x'");
}

TEST(DigestTraceTest, ValuesRowsThatLoseTokensAreCollapsed) {
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("INSERT INTO t (a) VALUES (1), (2)").trace.collapsed);
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("INSERT INTO t (a, b) VALUES (1, now())").trace.collapsed);
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("INSERT INTO t (a) VALUES (-1)").trace.collapsed);
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("INSERT INTO t (a) VALUES (1 + 2)").trace.collapsed);
}

TEST(DigestTraceTest, DelimitedIdentifierIsReported) {
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("SELECT a FROM \"T\" WHERE id = 1").trace.delimited_identifier);
    EXPECT_TRUE(traced<Dialect::MySQL>("SELECT a FROM `T` WHERE id = 1").trace.delimited_identifier);
    EXPECT_FALSE(traced<Dialect::PostgreSQL>("SELECT a FROM T WHERE id = 1").trace.delimited_identifier);
}

// Two statements that differ in a quoted user-variable name have the same
// normalized text, and the name is not a literal: the trace says so.
TEST(DigestTraceTest, QuotedUserVariableIsReported) {
    const auto a = traced<Dialect::MySQL>("SELECT @'a'");
    const auto b = traced<Dialect::MySQL>("SELECT @'b'");
    EXPECT_EQ(a.normalized, "SELECT @?");
    EXPECT_EQ(b.normalized, a.normalized);
    EXPECT_EQ(a.trace.literal_count, 0u);
    EXPECT_TRUE(a.trace.quoted_user_variable);
    EXPECT_TRUE(traced<Dialect::MySQL>("SELECT @`a`").trace.quoted_user_variable);
    EXPECT_TRUE(traced<Dialect::MySQL>("SELECT @\"a\"").trace.quoted_user_variable);
    const auto plain = traced<Dialect::MySQL>("SELECT @a");
    EXPECT_EQ(plain.normalized, "SELECT @a");
    EXPECT_FALSE(plain.trace.quoted_user_variable);
}

// The literals of a collapsed list are not counted; the flag covers them.
TEST(DigestTraceTest, CollapsedLiteralsAreFlaggedNotCounted) {
    const auto in = traced<Dialect::MySQL>("SELECT * FROM t WHERE a IN (1, 2, 3)");
    EXPECT_EQ(in.normalized, "SELECT * FROM t WHERE a IN (?)");
    EXPECT_EQ(in.trace.literal_count, 0u);
    EXPECT_TRUE(in.trace.collapsed);
    const auto rows = traced<Dialect::MySQL>("INSERT INTO t VALUES (1), (2)");
    EXPECT_EQ(rows.trace.literal_count, 1u);
    EXPECT_TRUE(rows.trace.collapsed);
}

TEST(DigestTraceTest, CommentsAndErrorsAreReported) {
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("SELECT /* c */ a FROM t").trace.comments);
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("SELECT a FROM t -- c").trace.comments);
    EXPECT_TRUE(traced<Dialect::MySQL>("SELECT a FROM t # c").trace.comments);
    EXPECT_FALSE(traced<Dialect::PostgreSQL>("SELECT a - 1 FROM t").trace.comments);
    EXPECT_TRUE(traced<Dialect::PostgreSQL>("SELECT 'unterminated").trace.errors);
    EXPECT_FALSE(traced<Dialect::PostgreSQL>("SELECT 'terminated'").trace.errors);
}

TEST(DigestTraceTest, CountsLiteralsBeyondTheRecordedOnes) {
    std::string sql = "SELECT 0";
    for (int i = 1; i < 20; ++i) sql += " + " + std::to_string(i);
    const auto d = traced<Dialect::PostgreSQL>(sql);
    EXPECT_EQ(d.trace.literal_count, 20u);
    EXPECT_EQ(literal_source(sql, d.trace, DigestTrace::max_literals - 1),
              std::to_string(DigestTrace::max_literals - 1));
}

// The token-level digest reads strings in the configured escape mode. Under
// NO_BACKSLASH_ESCAPES 'a\' is a complete string, so the statement has the
// same digest as the one with an ordinary literal in its place.
TEST(MySQLDigestEscapeMode, TokenDigestFollowsTheEscapeMode) {
    Parser<Dialect::MySQL> parser;
    const auto token_digest = [&](const std::string& sql, bool escapes) {
        parser.reset();
        Digest<Dialect::MySQL> digest(parser.arena());
        EXPECT_TRUE(digest.mysql_backslash_escapes());
        digest.set_mysql_backslash_escapes(escapes);
        const auto dr = digest.compute(sql.data(), sql.size());
        return std::make_pair(std::string(dr.normalized.ptr, dr.normalized.len), dr.hash);
    };
    const std::string plain = "SELECT 'x', 'b' FROM t";
    const std::string escaped = R"(SELECT 'a\', 'b' FROM t)";
    EXPECT_EQ(token_digest(escaped, false), token_digest(plain, true));
    EXPECT_NE(token_digest(escaped, true), token_digest(plain, true));
    // A backslash that escapes a quote in default mode is part of the literal.
    EXPECT_EQ(token_digest(R"(SELECT 'a\'b', 'b' FROM t)", true), token_digest(plain, true));
}
