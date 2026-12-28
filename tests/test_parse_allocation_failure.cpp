// A refused arena allocation fails the parse with an error. It never leaves a
// node out of an accepted tree, and never dereferences the null it returned.
//
// Each statement is parsed with every arena bound from 8 bytes up, in steps of
// 8 bytes (the arena's alignment) and with 8-byte blocks, so that every
// allocation the parse makes is, at some bound, the one that is refused. At
// every bound the parse either fails with "SQL parse memory limit exceeded" or
// succeeds with exactly the tree of an unbounded parse.

#include "sql_parser/parser.h"
#include "sql_parser/emitter.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

using namespace sql_parser;

namespace {

template <Dialect D>
std::string emitted(const ParseResult& result) {
    if (!result.ast) return {};
    Arena out(65536, 64 << 20);
    Emitter<D> emitter(out);
    emitter.emit(result.ast);
    const StringRef text = emitter.result();
    return text.ptr ? std::string(text.ptr, text.len) : std::string("<emitter refused>");
}

std::string message(const ParseResult& result) {
    return std::string(result.error.message.ptr ? result.error.message.ptr : "", result.error.message.len);
}

template <Dialect D>
void every_allocation_can_fail(const std::string& sql) {
    SCOPED_TRACE(sql);
    ParserConfig unbounded;
    unbounded.stmt_cache_capacity = 0;
    Parser<D> reference(unbounded);
    const ParseResult expected = reference.parse(sql.data(), sql.size());
    ASSERT_TRUE(expected.ok()) << message(expected);
    const std::string tree = emitted<D>(expected);
    for (size_t bound = 8;; bound += 8) {
        ParserConfig config;
        config.stmt_cache_capacity = 0;
        config.arena_block_size = 8;
        config.arena_max_size = bound;
        Parser<D> parser(config);
        const ParseResult result = parser.parse(sql.data(), sql.size());
        if (result.ok()) {
            EXPECT_EQ(result.stmt_type, expected.stmt_type) << "bound " << bound;
            EXPECT_EQ(emitted<D>(result), tree) << "bound " << bound;
            EXPECT_FALSE(parser.arena().exhausted()) << "bound " << bound;
            // parse_all() takes the same path statement by statement.
            const auto batch = parser.parse_all(sql.data(), sql.size());
            ASSERT_EQ(batch.statements.size(), 1u);
            EXPECT_TRUE(batch.statements[0].result.ok()) << "bound " << bound;
            return;
        }
        ASSERT_TRUE(parser.arena().exhausted()) << "bound " << bound << ": " << message(result);
        EXPECT_EQ(message(result), "SQL parse memory limit exceeded") << "bound " << bound;
        EXPECT_EQ(result.ast, nullptr);
        const auto batch = parser.parse_all(sql.data(), sql.size());
        for (const auto& statement : batch.statements)
            EXPECT_FALSE(statement.result.ok() && statement.result.ast &&
                         emitted<D>(statement.result) != tree) << "bound " << bound;
        ASSERT_LT(bound, size_t(1) << 20) << "never accepted";
    }
}

const std::vector<std::string> kMySQL = {
    "SELECT -1", "SELECT +1", "SELECT NOT 1",
    "SELECT 1 IS NULL", "SELECT 1 IS NOT NULL", "SELECT 1 IS TRUE", "SELECT 1 IS NOT FALSE",
    "SELECT a[1] FROM t", "SELECT * EXCEPT (a, b) FROM t", "SELECT * REPLACE (1 AS a, 2 AS b) FROM t",
    "DELETE LOW_PRIORITY QUICK IGNORE FROM t WHERE a = 1 ORDER BY a DESC LIMIT 1",
    "UPDATE LOW_PRIORITY IGNORE t SET a = 1 ORDER BY a ASC LIMIT 2",
    "SELECT DISTINCT SQL_NO_CACHE HIGH_PRIORITY SQL_CALC_FOUND_ROWS a FROM t ORDER BY a DESC",
    "SELECT 1 NOT IN (1, 2)", "SELECT 1 NOT BETWEEN 1 AND 2", "SELECT 'a' NOT LIKE 'b'", "SELECT 'a' NOT REGEXP 'b'",
    "SELECT 'a' SOUNDS LIKE 'b'", "SELECT 1 MEMBER OF ('[1]')", "SELECT EXISTS (SELECT 1)",
    "SELECT 1 BETWEEN 0 AND 2", "SELECT a COLLATE utf8mb4_bin FROM t",
    "LOAD DATA LOW_PRIORITY LOCAL INFILE 'x' REPLACE INTO TABLE d.t CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' "
        "ENCLOSED BY '\"' ESCAPED BY '\\\\' LINES STARTING BY 'a' TERMINATED BY 'b' IGNORE 1 LINES (a, b, c)",
    "START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT", "BEGIN WORK",
    "INSERT INTO t (a, b) VALUES (1, 2), (3, 4) ON DUPLICATE KEY UPDATE a = VALUES(a)",
    "INSERT LOW_PRIORITY IGNORE INTO t SET a = 1, b = 'x'", "REPLACE INTO t VALUES (1)",
    "SELECT a, b FROM t1 JOIN t2 ON t1.x = t2.y LEFT JOIN t3 USING (z) WHERE a IN (1, 2, 3) "
        "GROUP BY a HAVING count(*) > 1 ORDER BY b LIMIT 10 OFFSET 2",
    "SELECT CASE WHEN a = 1 THEN 'x' WHEN a = 2 THEN 'y' ELSE 'z' END, CASE a WHEN 1 THEN 2 END FROM t",
    "SET @a = 1, @b := 2, SESSION sql_mode = 'ANSI'", "SET NAMES utf8mb4",
    "SELECT 1 UNION SELECT 2 UNION ALL SELECT 3", "WITH c AS (SELECT 1) SELECT * FROM c",
    "SELECT CAST(a AS SIGNED), CONVERT(a, CHAR), IF(a, 1, 2), COALESCE(a, 1), GROUP_CONCAT(a SEPARATOR ',') FROM t",
    "SELECT sum(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
    "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (a INT PATH '$' DEFAULT '1' ON EMPTY, NESTED PATH '$' COLUMNS (b INT PATH '$'))) j",
    "SELECT a->'$.x', a->>'$.y', d + INTERVAL 1 DAY FROM t",
    "SELECT MATCH (a, t.b) AGAINST ('x' IN BOOLEAN MODE) FROM t", "SELECT 1 FROM t FOR UPDATE OF t, d.u NOWAIT",
    "DESCRIBE d.t c", "CALL d.p(1, 'x')", "CALL p", "DO 1, 2",
    "DELETE t1, t2 FROM t1 JOIN t2 ON t1.a = t2.a WHERE t1.b = 1",
    "UPDATE t1 JOIN t2 ON t1.a = t2.a SET t1.b = t2.b WHERE t1.c = 1",
    "CREATE TABLE d.t (a INT NOT NULL DEFAULT 1, b VARCHAR(10), PRIMARY KEY (a)) PARTITION BY HASH (a) PARTITIONS 4",
    "DROP TABLE IF EXISTS t1, d.t2",
};

const std::vector<std::string> kPostgreSQL = {
    "SELECT -1", "SELECT 1 IS NULL", "SELECT 1 IS TRUE", "SELECT a[1] FROM t", "SELECT a[1:2] FROM t",
    "SELECT 'a' COLLATE \"C\"", "SELECT 1 NOT IN (1, 2)", "SELECT 1 NOT BETWEEN 1 AND 2", "SELECT 'a' NOT LIKE 'b'",
    "SELECT 1 IS DISTINCT FROM 2", "SELECT DISTINCT ON (a, b) a FROM t", "SELECT a FROM t FOR UPDATE OF t, s.u",
    "SELECT * FROM t FETCH FIRST 3 ROWS ONLY", "SELECT x::int, (y).z, CAST(w AS text) FROM t",
    "UPDATE ONLY t SET a = 1", "DELETE FROM ONLY t WHERE a = 1",
    "MERGE INTO a USING b ON a.x = b.x WHEN MATCHED AND a.y > 1 THEN UPDATE SET y = 1 "
        "WHEN NOT MATCHED THEN INSERT VALUES (1)",
    "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c) SEARCH DEPTH FIRST BY n SET o "
        "CYCLE n SET m TO 1 DEFAULT 0 USING p SELECT * FROM c",
    "INSERT INTO t (a, b) VALUES (1, 2), (3, 4) ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a",
    "COPY t (a, b) FROM STDIN WITH (FORMAT csv, HEADER true)", "SELECT * FROM f() AS x(a int, b text)",
    "SELECT sum(a) OVER w FROM t WINDOW w AS (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
    "UPDATE t SET a = 1 FROM u WHERE t.x = u.x RETURNING *", "DELETE FROM t USING u WHERE t.x = u.x",
    "SELECT a FROM t WHERE x = ANY (ARRAY[1, 2]) AND y IN (SELECT 1) AND EXISTS (SELECT 1 FROM u)",
    "SELECT CASE WHEN a THEN 1 ELSE 2 END, coalesce(a, 1), ROW(1, 2), '1'::numeric(10, 2) FROM t",
    "SELECT 1 FROM t GROUP BY GROUPING SETS ((a), (b, c)) HAVING count(*) > 0",
    "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT 1) s ON true CROSS JOIN t2",
    "EXPLAIN (ANALYZE, BUFFERS) SELECT 1", "SET search_path = a, b", "BEGIN ISOLATION LEVEL SERIALIZABLE",
    "VALUES (1, 2), (3, 4)", "SELECT 1 UNION SELECT 2 EXCEPT SELECT 3",
    "SELECT now() AT TIME ZONE 'UTC', 'a' || 'b', x ## y FROM t",
    "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (a int PATH '$', NESTED PATH '$' COLUMNS (b int PATH '$'))) j",
    "SELECT XMLELEMENT(NAME e, XMLATTRIBUTES(1 AS a), 2, 3), JSON_ARRAY(1, 2), JSON_OBJECT('k' : 1)",
    "CREATE TABLE s.t (a int NOT NULL DEFAULT 1, b text CHECK (b <> ''), PRIMARY KEY (a))",
    "COPY t (a, b) FROM STDIN (FORMAT csv, HEADER true, DELIMITER ',')",
    "PREPARE p (int, text) AS SELECT $1, $2", "EXECUTE p (1, 'x')", "DROP TABLE IF EXISTS t1, s.t2 CASCADE",
};

}  // namespace

TEST(ParseAllocationFailure, MySQLEveryAllocationCanFail) {
    for (const auto& sql : kMySQL) every_allocation_can_fail<Dialect::MySQL>(sql);
}

TEST(ParseAllocationFailure, PostgreSQLEveryAllocationCanFail) {
    for (const auto& sql : kPostgreSQL) every_allocation_can_fail<Dialect::PostgreSQL>(sql);
}
