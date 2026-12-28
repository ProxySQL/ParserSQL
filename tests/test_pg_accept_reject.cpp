// Statement acceptance compared with the servers. PostgreSQL cases were each
// checked on PostgreSQL 17.6 with the extended-protocol Parse message: a case
// is "rejected" when the server's raw parser (scan.l, gram.y, parser.c)
// reports the error, and "accepted" otherwise. MySQL cases follow the MySQL
// 8.4 reference manual (identifiers may begin with a digit, 11.2).
#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/emitter.h"

#include <string>
#include <vector>

using namespace sql_parser;

namespace {

template <Dialect D>
bool accepts(const std::string& sql, const ParserConfig& config = {}) {
    Parser<D> parser(config);
    const ParseResult r = parser.parse(sql.data(), sql.size());
    return r.ok() && r.full_input && !r.has_remaining() && r.stmt_type != StmtType::UNKNOWN;
}

bool pg(const std::string& sql) { return accepts<Dialect::PostgreSQL>(sql); }
bool pg_escaped(const std::string& sql) {
    ParserConfig config;
    config.pg_standard_conforming_strings = false;
    return accepts<Dialect::PostgreSQL>(sql, config);
}
bool my(const std::string& sql) { return accepts<Dialect::MySQL>(sql); }

std::string pg_emit(const std::string& sql) {
    Parser<Dialect::PostgreSQL> parser;
    const ParseResult r = parser.parse(sql.data(), sql.size());
    if (!r.ast) return "<no ast>";
    Emitter<Dialect::PostgreSQL> emitter(parser.arena());
    emitter.emit(r.ast);
    const StringRef out = emitter.result();
    return std::string(out.ptr, out.len);
}

} // namespace

TEST(PgAcceptReject, TargetListItemMustBeComplete) {
    for (const char* sql : {"SELECT 1,", "SELECT -", "SELECT a, FROM t", "SELECT - FROM t",
                            "SELECT 1, ORDER BY 1", "SELECT 1, UNION SELECT 2",
                            "SELECT * FROM t WHERE a IN (SELECT 1,)", "SELECT 1 +"})
        EXPECT_FALSE(pg(sql)) << sql;
    for (const char* sql : {"SELECT", "SELECT FROM t", "SELECT ALL FROM t", "SELECT 1, 2",
                            "SELECT -1", "SELECT a FROM t WHERE EXISTS (SELECT FROM u)"})
        EXPECT_TRUE(pg(sql)) << sql;
}

TEST(PgAcceptReject, NumericLiteralsFollowTheServerLexer) {
    // Trailing junk after a numeric literal or parameter, and prefixes or
    // exponents without digits.
    for (const char* sql : {"SELECT 1a", "SELECT 1__0", "SELECT 1_", "SELECT 1.x", "SELECT 1._5",
                            "SELECT .5a", "SELECT 1e5x", "SELECT 1e", "SELECT 1e+", "SELECT 0x",
                            "SELECT 0x_", "SELECT 0b102", "SELECT 0x1g", "SELECT 1\xC3\xA9",
                            "SELECT $1a", "SELECT $1_0", "SELECT 0x1F.5", "SELECT 1..2"})
        EXPECT_FALSE(pg(sql)) << sql;
    for (const char* sql : {"SELECT 1", "SELECT 1 a", "SELECT 0x1F", "SELECT 0X_1f", "SELECT 0o17",
                            "SELECT 0O_17", "SELECT 0b1_0", "SELECT 1_000", "SELECT 1_000.5_5",
                            "SELECT 1.", "SELECT .5", "SELECT 1.e5", "SELECT 1e5_0", "SELECT 1.5E-3",
                            "SELECT 00", "SELECT 0_0", "SELECT $1", "SELECT $1.f"})
        EXPECT_TRUE(pg(sql)) << sql;
    // A prefixed or separated integer is one literal, not a literal and an alias.
    EXPECT_EQ(pg_emit("SELECT 0x1F"), "SELECT 0x1F");
    EXPECT_EQ(pg_emit("SELECT 1_000"), "SELECT 1_000");
}

TEST(PgAcceptReject, DoTakesStringsAndLanguage) {
    for (const char* sql : {"DO", "DO 1", "DO 'x' 1", "DO 'x',", "DO LANGUAGE", "DO LANGUAGE select 'x'",
                            "DO 'a' || 'b'", "DO (SELECT 1)"})
        EXPECT_FALSE(pg(sql)) << sql;
    for (const char* sql : {"DO 'begin end'", "DO $$begin end$$", "DO E'begin end'",
                            "DO LANGUAGE plpgsql 'begin end'", "DO $$begin end$$ LANGUAGE plpgsql",
                            "DO LANGUAGE 'plpgsql' 'x'", "DO LANGUAGE \"plpgsql\" 'x'",
                            "DO U&'begin end'", "DO 'a' 'b'"})
        EXPECT_TRUE(pg(sql)) << sql;
    EXPECT_EQ(pg_emit("DO LANGUAGE plpgsql $$begin end$$"), "DO LANGUAGE plpgsql $$begin end$$");
    EXPECT_EQ(pg_emit("DO 'x' LANGUAGE 'sql'"), "DO 'x' LANGUAGE 'sql'");
}

TEST(PgAcceptReject, UnicodeEscapeStrings) {
    for (const char* sql : {"SELECT U&'d\\0061t\\+000061'", "SELECT u&'abc'", "SELECT U&'\\\\'",
                            "SELECT U&'a''b'", "SELECT U&'\\D800\\DC00'", "SELECT U&'!0041' UESCAPE '!'",
                            "SELECT U&'a' uescape 'g'", "SELECT U&'a' /* c */ UESCAPE /* d */ '!'",
                            "SELECT U&'a' UESCAPE E'!'", "SELECT U&'a' UESCAPE $$!$$",
                            "SELECT U&'x'::text AS x", "SELECT U & 'a'", "SELECT 1 AS uescape"})
        EXPECT_TRUE(pg(sql)) << sql;
    for (const char* sql : {"SELECT U&'\\0000'", "SELECT U&'\\D800'", "SELECT U&'\\DC00'",
                            "SELECT U&'\\D800x'", "SELECT U&'\\+110000'", "SELECT U&'\\004'",
                            "SELECT U&'\\'", "SELECT U&'\\zz'", "SELECT U&'a' UESCAPE",
                            "SELECT U&'a' UESCAPE 'ab'", "SELECT U&'a' UESCAPE 'a'",
                            "SELECT U&'a' UESCAPE '+'", "SELECT U&'a' UESCAPE ' '",
                            "SELECT U&'a' UESCAPE '\"'", "SELECT U&'a' UESCAPE ''''",
                            "SELECT U&'a' UESCAPE U&'!'", "SELECT U&'a' \"UESCAPE\" '!'",
                            "SELECT U&'a' 'b'", "SELECT 'a' UESCAPE '!'", "SELECT U&'unterminated"})
        EXPECT_FALSE(pg(sql)) << sql;
    // One literal, UESCAPE clause included; digests replace all of it.
    EXPECT_EQ(pg_emit("SELECT U&'!0041' UESCAPE '!' AS x"), "SELECT U&'!0041' UESCAPE '!' AS x");
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT U&'!0041' UESCAPE '!'";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok());
    const AstNode* item = r.ast->first_child->first_child;
    ASSERT_NE(item, nullptr);
    ASSERT_NE(item->first_child, nullptr);
    EXPECT_EQ(item->first_child->type, NodeType::NODE_LITERAL_UNICODE_STRING);
    EXPECT_EQ(std::string(item->first_child->value_ptr, item->first_child->value_len), "!0041");
}

TEST(PgAcceptReject, UnicodeEscapeIdentifiers) {
    // U&"..." [UESCAPE '<char>'] wherever an identifier is allowed, with either
    // setting of standard_conforming_strings.
    for (const char* sql : {"SELECT 1 FROM U&\"t\\0061\"", "SELECT U&\"a\" FROM t", "SELECT 1 AS U&\"x\\0041\"",
                            "SELECT * FROM U&\"p!0075blic\" UESCAPE '!'.t", "SELECT u&\"a\"\"b\" FROM t",
                            "SELECT t.U&\"\\+000061\" FROM t", "INSERT INTO U&\"t\" (U&\"a\") VALUES (1)",
                            "UPDATE U&\"t\" SET U&\"a\" = 1", "SELECT 1 FROM \"public\".U&\"m5_ref_reg\\0069ons\""}) {
        EXPECT_TRUE(pg(sql)) << sql;
        EXPECT_TRUE(pg_escaped(sql)) << sql;
    }
    for (const char* sql : {"SELECT U&\"\\zz\" FROM t", "SELECT U&\"\" FROM t", "SELECT U&\"a\" UESCAPE 'a' FROM t",
                            "SELECT U&\"\\D800\" FROM t", "SELECT U&\"a FROM t", "SELECT U&\"a\" UESCAPE FROM t"}) {
        EXPECT_FALSE(pg(sql)) << sql;
        EXPECT_FALSE(pg_escaped(sql)) << sql;
    }
    // The node holds the decoded name in delimited form; emission keeps the spelling.
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT * FROM U&\"p!0075b\"\"lic\" UESCAPE '!'";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok());
    const AstNode* table = nullptr;
    std::vector<const AstNode*> stack{r.ast};
    while (!stack.empty() && !table) {
        const AstNode* n = stack.back(); stack.pop_back();
        if (n->type == NodeType::NODE_IDENTIFIER && n->value_len && n->value_ptr[0] == 'p') table = n;
        for (const AstNode* c = n->first_child; c; c = c->next_sibling) stack.push_back(c);
    }
    ASSERT_NE(table, nullptr);
    EXPECT_EQ(std::string(table->value_ptr, table->value_len), "pub\"\"lic");
    EXPECT_TRUE(table->flags & FLAG_IDENT_DELIMITED);
    EXPECT_EQ(pg_emit(sql), sql);
}

TEST(PgAcceptReject, StandardConformingStringsOff) {
    // The server refuses U&'...' strings, and a backslash escapes the next
    // character in a plain string.
    for (const char* sql : {"SELECT U&'abc'", "SELECT u&'d\\0061t'", "DO U&'x'", "SELECT 'a\\' , 'b'"})
        EXPECT_FALSE(pg_escaped(sql)) << sql;
    for (const char* sql : {"SELECT 'a\\'b'", "SELECT 'a\\\\'", "SELECT E'a\\'b'", "SELECT 'abc'",
                            "SELECT U & 'a'"})
        EXPECT_TRUE(pg_escaped(sql)) << sql;
    // The same statements with the setting on.
    EXPECT_TRUE(pg("SELECT U&'abc'"));
    EXPECT_TRUE(pg("SELECT 'a\\' , 'b'"));
    EXPECT_FALSE(pg("SELECT 'a\\'b'"));
    Parser<Dialect::PostgreSQL> parser;
    EXPECT_TRUE(parser.pg_standard_conforming_strings());
    parser.set_pg_standard_conforming_strings(false);
    const std::string sql = "SELECT 1; SELECT U&'x'";
    const BatchParseResult batch = parser.parse_all(sql.data(), sql.size());
    ASSERT_EQ(batch.statements.size(), 2u);
    EXPECT_TRUE(batch.statements[0].result.ok());
    EXPECT_FALSE(batch.statements[1].result.ok() && batch.statements[1].result.full_input);
}

TEST(PgAcceptReject, WhitespaceAndLineComments) {
    // Form feed and vertical tab separate tokens; a line comment ends at a
    // carriage return.
    EXPECT_TRUE(pg("SELECT 1\fFROM t"));
    EXPECT_TRUE(pg("SELECT 1\vAS x"));
    EXPECT_FALSE(pg("SELECT 1 --c\r FROM"));
    EXPECT_TRUE(pg("SELECT 1 --c\r, 2"));
    EXPECT_EQ(pg_emit("SELECT 1 --c\r, 2"), "SELECT 1, 2");
}

namespace {

void expect_pg(std::initializer_list<const char*> rejected, std::initializer_list<const char*> accepted) {
    for (const char* sql : rejected) EXPECT_FALSE(pg(sql)) << sql;
    for (const char* sql : accepted) EXPECT_TRUE(pg(sql)) << sql;
}

} // namespace

TEST(PgAcceptReject, OperandsMustBeComplete) {
    // A missing operand fails the statement; it is never dropped from the tree.
    expect_pg({"SELECT a FROM t WHERE a BETWEEN 1 AND", "SELECT a FROM t WHERE a BETWEEN AND 2",
               "SELECT a FROM t WHERE a BETWEEN 1 2", "SELECT a FROM t WHERE a IS", "SELECT a IS ALL",
               "SELECT 1 NOT NULL", "SELECT a FROM t WHERE a IN (1,,2)", "SELECT a FROM t WHERE a IN (1,)",
               "SELECT a FROM t WHERE a IN ()", "SELECT a FROM t WHERE a IN", "SELECT (1,)",
               "SELECT a FROM t ORDER BY a NOT DESC", "DELETE FROM t WHERE a IS"},
              {"SELECT a FROM t WHERE a BETWEEN 1 AND 2", "SELECT a FROM t WHERE a NOT BETWEEN 1 AND 2",
               "SELECT a FROM t WHERE a IN (1, 2)", "SELECT a FROM t WHERE a IN (SELECT 1)",
               "SELECT a FROM t WHERE a NOT IN (1)", "SELECT (1, 2)", "SELECT a FROM t WHERE a IS NOT NULL"});
    EXPECT_EQ(pg_emit("SELECT a FROM t WHERE a IN (1, 2) AND a BETWEEN 1 AND 2"),
              "SELECT a FROM t WHERE a IN (1, 2) AND a BETWEEN 1 AND 2");
}

TEST(PgAcceptReject, ColumnReferencesAndLabels) {
    // A column reference starts with an identifier, an unreserved keyword or
    // a column-name keyword; a label without AS cannot be one of the
    // keywords that require AS.
    expect_pg({"SELECT on", "SELECT do", "SELECT cast", "SELECT left", "SELECT a FROM t WHERE on",
               "SELECT 1 + on", "INSERT INTO t (a) VALUES (1) RETURNING RETURNING a",
               "INSERT INTO t (a) SELECT RETURNING a FROM u", "SELECT 'x' array", "SELECT 1 year",
               "SELECT 1 over", "SELECT 'a' || symmetric 'b'", "TABLE any", "TABLE user"},
              {"SELECT current_date", "SELECT user", "SELECT current_schema", "SELECT current_date + 1",
               "SELECT a.on FROM t", "SELECT xmlelement", "SELECT interval", "SELECT data FROM t",
               "SELECT \"on\" FROM t", "SELECT 1 AS on", "SELECT 1 AS year", "SELECT 1 x",
               "SELECT 1 abort", "SELECT left(b, 1) FROM t", "SELECT int4 '1'",
               "SELECT timestamp '2020-01-01'", "SELECT array[1]", "TABLE t", "TABLE public.t"});
}

TEST(PgAcceptReject, StarIsAWholeEntry) {
    // `*` is a whole target-list or RETURNING entry, or the sole argument of
    // an ordinary function call.
    expect_pg({"SELECT * * 2", "SELECT *- a FROM t", "SELECT (*)", "SELECT * IS NULL", "SELECT 1 + *",
               "SELECT CASE WHEN true THEN * END", "SELECT coalesce(*)", "SELECT ARRAY[*]",
               "SELECT * FROM t WHERE *", "SELECT * FROM t ORDER BY *", "SELECT ROW(*)",
               "SELECT count(*) FROM t HAVING (*) > 1", "UPDATE t SET a = a + 1 AND *"},
              {"SELECT *", "SELECT count(*)", "SELECT count(*) + 1", "SELECT t.* FROM t",
               "SELECT (t.*) FROM t", "DELETE FROM t RETURNING *", "SELECT *, a FROM t",
               "SELECT count(*) OVER () FROM t"});
}

TEST(PgAcceptReject, IndirectionNeedsAColumnParameterOrParentheses) {
    expect_pg({"SELECT ARRAY[1,2][1]", "SELECT now()[1]", "SELECT now().x", "SELECT 'x'[1]",
               "SELECT ROW(1).f", "SELECT (1,2).x", "SELECT 1[1]", "SELECT ARRAY[1].x"},
              {"SELECT (ARRAY[1,2])[1]", "SELECT (SELECT ARRAY[1])[1]", "SELECT a[1] FROM t",
               "SELECT t.a[1] FROM t", "SELECT (a)[1] FROM t", "SELECT $1[1]", "SELECT (now()).x",
               "SELECT a.b.c[1].d FROM t"});
}

TEST(PgAcceptReject, SelectQuantifier) {
    // One ALL or DISTINCT; DISTINCT needs a target list.
    expect_pg({"SELECT DISTINCT", "SELECT DISTINCT FROM t", "SELECT ALL ALL",
               "SELECT DISTINCT ALL a FROM t", "SELECT ALL DISTINCT a FROM t"},
              {"SELECT ALL", "SELECT ALL a FROM t", "SELECT DISTINCT a FROM t",
               "SELECT DISTINCT ON (a) a FROM t"});
}

TEST(PgAcceptReject, ComparisonsDoNotAssociate) {
    expect_pg({"SELECT 1 = 1 = true", "SELECT 1 < 2 < 3", "SELECT 1 = 1 <> false", "SELECT 1 < 2 = true",
               "SELECT 1 BETWEEN 0 AND 2 BETWEEN false AND true"},
              {"SELECT (1 = 1) = true", "SELECT 1 = 1 IS TRUE", "SELECT 'a' LIKE 'b' = true",
               "SELECT 1 IN (1) IN (true)", "SELECT 1 = 1 AND 2 = 2", "SELECT 1 + 1 = 2",
               "SELECT 1 IS NULL = false"});
}

TEST(PgAcceptReject, SetNeedsToOrEquals) {
    expect_pg({"SET search_path public", "SET search_path := public", "SET work_mem 100", "SET SEED 0.5"},
              {"SET search_path = public", "SET search_path TO public", "SET LOCAL search_path TO public",
               "SET TIME ZONE 'UTC'", "SET a.b = 1", "SET SEED TO 0.5", "SET enable_seqscan = on",
               "SET x = on, off"});
}

TEST(PgAcceptReject, SpecialFunctionArgumentLists) {
    // COALESCE, NULLIF, GREATEST, LEAST and GROUPING are grammar productions
    // with a plain, nonempty expression list; NULLIF takes exactly two.
    expect_pg({"SELECT coalesce()", "SELECT nullif(1)", "SELECT nullif(1,2,3)", "SELECT greatest()",
               "SELECT least()", "SELECT grouping()", "SELECT coalesce(DISTINCT 1)",
               "SELECT coalesce(1 ORDER BY 1)", "SELECT coalesce(x => 1)", "SELECT coalesce(VARIADIC ARRAY[1])"},
              {"SELECT coalesce(1)", "SELECT coalesce(a, 0) FROM t", "SELECT nullif(1, 2)",
               "SELECT greatest(1, 2, 3)", "SELECT a FROM t GROUP BY a HAVING grouping(a) = 0",
               "SELECT now()", "SELECT 1 = ANY(ARRAY[1]) = true", "SELECT 1 < ALL(ARRAY[2]) = true"});
    EXPECT_FALSE(pg("SELECT true = 1 = ANY(ARRAY[1])"));
}

TEST(PgAcceptReject, ExtractFieldAndReturningLabel) {
    // EXTRACT takes an identifier that is no keyword, an interval field
    // keyword or a string; a RETURNING label without AS follows the target
    // list's rule.
    expect_pg({"SELECT EXTRACT(LATERAL FROM now())", "SELECT EXTRACT(name FROM now())",
               "INSERT INTO t (a) VALUES (1) RETURNING a FILTER"},
              {"SELECT EXTRACT(epoch FROM now())", "SELECT EXTRACT(year FROM now())",
               "SELECT EXTRACT('dow' FROM now())", "SELECT EXTRACT(\"epoch\" FROM now())",
               "INSERT INTO t (a) VALUES (1) RETURNING a x", "INSERT INTO t (a) VALUES (1) RETURNING a AS filter"});
}

TEST(PgAcceptReject, PostfixNullTestsAndEscapeStringUescape) {
    // ISNULL and NOTNULL are postfix null tests, never bare labels.
    expect_pg({"SELECT * notnull FROM t", "SELECT U&'x' UESCAPE E'\\\\\\\\'", "SELECT U&'x' UESCAPE E'\\''"},
              {"SELECT a notnull FROM t", "SELECT a isnull FROM t", "SELECT 1 ISNULL",
               "SELECT a FROM t WHERE a NOTNULL AND b ISNULL", "SELECT a notnull x FROM t",
               "SELECT a AS notnull FROM t", "SELECT U&'x' UESCAPE E'\\\\'", "SELECT U&'!0041' UESCAPE E'!'",
               "SELECT U&'x' UESCAPE E'\\x21'", "SELECT U&'x' UESCAPE E'\\041'",
               "SELECT U&\"a\" UESCAPE E'\\\\' FROM t"});
    EXPECT_EQ(pg_emit("SELECT a notnull FROM t"), "SELECT a IS NOT NULL FROM t");
    EXPECT_EQ(pg_emit("SELECT a isnull x FROM t"), "SELECT a IS NULL AS x FROM t");
}

TEST(PgAcceptReject, UnicodeNamesAreDecodedInEveryStatement) {
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT U&\"c\\0061\" FROM t; SELECT 1 AS U&\"!0062\" UESCAPE '!'";
    const BatchParseResult batch = parser.parse_all(sql.data(), sql.size());
    ASSERT_EQ(batch.statements.size(), 2u);
    std::vector<std::string> names;
    for (const auto& statement : batch.statements) {
        std::vector<const AstNode*> stack{statement.result.ast};
        while (!stack.empty()) {
            const AstNode* n = stack.back(); stack.pop_back();
            if (!n) continue;
            if ((n->type == NodeType::NODE_COLUMN_REF || n->type == NodeType::NODE_ALIAS) && n->value_len)
                names.emplace_back(n->value_ptr, n->value_len);
            for (const AstNode* c = n->first_child; c; c = c->next_sibling) stack.push_back(c);
        }
    }
    EXPECT_EQ(names, (std::vector<std::string>{"ca", "b"}));
}

// SHOW names a setting in one word, or in the two-word forms TIME ZONE and
// SESSION AUTHORIZATION; either first word alone is an ordinary name.
TEST(PgAcceptReject, ShowNamesASettingInOneOrTwoWords) {
    const auto setting = [](const std::string& sql) -> std::string {
        Parser<Dialect::PostgreSQL> parser;
        const ParseResult r = parser.parse(sql.data(), sql.size());
        if (!r.ok() || !r.ast || !r.ast->first_child) return "<none>";
        const AstNode* name = r.ast->first_child;
        return std::string(name->value_ptr, name->value_len);
    };
    for (const char* sql : {"SHOW TIME ZONE", "SHOW SESSION AUTHORIZATION", "SHOW time", "SHOW session",
                            "SHOW transaction isolation level", "SHOW all", "SHOW a.b"})
        EXPECT_TRUE(pg(sql)) << sql;
    for (const char* sql : {"SHOW TIME ZONE x", "SHOW SESSION AUTHORIZATION x", "SHOW time zone.x",
                            "SHOW \"time\" zone", "SHOW"})
        EXPECT_FALSE(pg(sql)) << sql;
    EXPECT_EQ(setting("SHOW TIME ZONE"), "timezone");
    EXPECT_EQ(setting("show session authorization"), "session_authorization");
    EXPECT_EQ(setting("SHOW time"), "time");
    EXPECT_EQ(setting("SHOW session"), "session");
    EXPECT_EQ(setting("SHOW TRANSACTION ISOLATION LEVEL"), "transaction_isolation");
}

TEST(MySQLAcceptReject, TrailingCommaOperatorAndDo) {
    for (const char* sql : {"SELECT 1,", "SELECT -", "SELECT 1, FROM t", "DO", "DO 1,", "DO 1, ,2"})
        EXPECT_FALSE(my(sql)) << sql;
    // `1a` is an identifier in MySQL; the statement is valid syntax.
    for (const char* sql : {"SELECT 1a", "SELECT 1a FROM t", "DO 1", "DO 1, 2", "DO SLEEP(1)"})
        EXPECT_TRUE(my(sql)) << sql;
}
