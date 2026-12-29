// PostgreSQL 19 grammar: what 19.0 accepts and 18 did not, what it changed,
// and the predicates and SET forms that gained their own tree nodes with it.
//
// Every accept and reject case below was checked on a PostgreSQL 19.0 server
// with the extended-protocol Parse message, the method of
// test_pg_accept_reject.cpp: a case is "rejected" when the server's raw
// parser (scan.l, gram.y, parser.c) reports the error, and "accepted"
// otherwise (an error of parse analysis, such as a missing relation or an
// unknown option name, is an accepted statement).
#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/emitter.h"
#include "sql_parser/digest.h"
#include "sql_parser/parameterize.h"
#include "sql_engine/plan_builder.h"

#include <cstring>
#include <initializer_list>
#include <string>
#include <vector>

using namespace sql_parser;

namespace {

struct Parsed {
    bool accepted = false;
    StmtType type = StmtType::UNKNOWN;
    std::string emitted;
};

Parsed parse19(const std::string& sql) {
    Parser<Dialect::PostgreSQL> parser;
    const ParseResult r = parser.parse(sql.data(), sql.size());
    Parsed out;
    out.accepted = r.ok() && r.full_input && !r.has_remaining() && r.stmt_type != StmtType::UNKNOWN;
    out.type = r.stmt_type;
    if (out.accepted && r.ast) {
        Emitter<Dialect::PostgreSQL> emitter(parser.arena());
        emitter.emit(r.ast);
        const StringRef text = emitter.result();
        out.emitted.assign(text.ptr, text.len);
    }
    return out;
}

bool pg(const std::string& sql) { return parse19(sql).accepted; }
std::string emit(const std::string& sql) { return parse19(sql).emitted; }

void expect_pg(std::initializer_list<const char*> rejected, std::initializer_list<const char*> accepted) {
    for (const char* sql : rejected) EXPECT_FALSE(pg(sql)) << sql;
    for (const char* sql : accepted) EXPECT_TRUE(pg(sql)) << sql;
}

// The statement is accepted with this type, and what the emitter prints for
// it parses again to the same text: the tree holds the whole statement.
void round_trip(const std::string& sql, StmtType type) {
    SCOPED_TRACE(sql);
    const Parsed first = parse19(sql);
    ASSERT_TRUE(first.accepted);
    EXPECT_EQ(first.type, type);
    ASSERT_FALSE(first.emitted.empty());
    const Parsed second = parse19(first.emitted);
    ASSERT_TRUE(second.accepted) << first.emitted;
    EXPECT_EQ(second.type, type);
    EXPECT_EQ(second.emitted, first.emitted);
}

// The first node of `type` in the statement's tree, in pre-order.
const AstNode* find(const AstNode* root, NodeType type) {
    std::vector<const AstNode*> stack{root};
    while (!stack.empty()) {
        const AstNode* node = stack.back();
        stack.pop_back();
        if (!node) continue;
        if (node->type == type) return node;
        std::vector<const AstNode*> children;
        for (const AstNode* c = node->first_child; c; c = c->next_sibling) children.push_back(c);
        for (auto it = children.rbegin(); it != children.rend(); ++it) stack.push_back(*it);
    }
    return nullptr;
}

std::string value_of(const AstNode* node) {
    return node ? std::string(node->value_ptr, node->value_len) : "<none>";
}

size_t child_count(const AstNode* node) {
    size_t n = 0;
    for (const AstNode* c = node ? node->first_child : nullptr; c; c = c->next_sibling) ++n;
    return n;
}

struct Digests {
    std::string ast;    // from the tree (Emitter in digest mode)
    std::string tokens; // from the token stream
};

Digests digests(const std::string& sql) {
    Parser<Dialect::PostgreSQL> parser;
    const ParseResult r = parser.parse(sql.data(), sql.size());
    Digests out;
    Arena arena(65536, 1u << 20);
    Digest<Dialect::PostgreSQL> digest(arena);
    if (r.ok() && r.ast) {
        const DigestResult d = digest.compute(r.ast);
        out.ast.assign(d.normalized.ptr, d.normalized.len);
    }
    const DigestResult t = digest.compute(sql.data(), sql.size());
    out.tokens.assign(t.normalized.ptr, t.normalized.len);
    return out;
}

} // namespace

// ---- Keywords ---------------------------------------------------------------

// IGNORE, LSN, REPACK, RESPECT and WAIT are unreserved keywords: still names
// of tables, columns, functions, types, aliases and settings.
TEST(Pg19Grammar, NewKeywordsStayNames) {
    for (const char* word : {"ignore", "lsn", "repack", "respect", "wait"}) {
        const std::string w = word;
        for (const std::string& sql : {
                "SELECT " + w + " FROM t", "SELECT 1 FROM " + w, "SELECT 1 AS " + w,
                "SELECT 1 FROM t " + w, "SELECT 1 FROM t AS " + w, "SELECT t." + w + " FROM t",
                "SELECT " + w + "." + w + " FROM " + w, "SELECT " + w + "(1)", "SELECT 1::" + w,
                "SELECT f(" + w + " => 1)", "CREATE TABLE " + w + " (" + w + " int)",
                "INSERT INTO " + w + " (" + w + ") VALUES (1) RETURNING " + w,
                "UPDATE " + w + " SET " + w + " = 1 WHERE " + w + " = 2", "UPDATE t " + w + " SET a = 1",
                "DELETE FROM " + w + " WHERE " + w + " = 1", "WITH " + w + " AS (SELECT 1) SELECT * FROM " + w,
                "SELECT * FROM t ORDER BY " + w, "SELECT * FROM t JOIN u USING (" + w + ")",
                "DROP TABLE " + w, "ALTER TABLE t ADD COLUMN " + w + " int", "CREATE INDEX " + w + " ON t (" + w + ")",
                "PREPARE " + w + " AS SELECT 1", "SAVEPOINT " + w, "SET " + w + " = 1", "SHOW " + w,
                "SELECT 1 AS \"" + w + "\"", "SELECT a \"" + w + "\" FROM t"})
            EXPECT_TRUE(pg(sql)) << sql;
    }
    EXPECT_EQ(emit("SELECT wait.lsn, repack.wait FROM wait, repack"), "SELECT wait.lsn, repack.wait FROM wait, repack");
    EXPECT_EQ(emit("SELECT ignore AS respect FROM ignore respect"), "SELECT ignore AS respect FROM ignore AS respect");
}

// kwlist.h marks IGNORE and RESPECT as labels that need AS (they were bare
// labels, as ordinary identifiers, up to 18). LSN, REPACK and WAIT are bare
// labels. Table aliases take any unreserved keyword.
TEST(Pg19Grammar, IgnoreAndRespectNeedAsAsColumnLabels) {
    expect_pg({"SELECT 1 ignore", "SELECT 1 respect", "SELECT a ignore FROM t", "SELECT a respect FROM t",
               "SELECT a IGNORE, b FROM t", "INSERT INTO t VALUES (1) RETURNING a ignore",
               "INSERT INTO t VALUES (1) RETURNING a respect", "SELECT f(x) ignore FROM t",
               "SELECT f(x) respect FROM t", "SELECT ignore respect FROM t", "SELECT lsn ignore FROM t"},
              {"SELECT 1 AS ignore", "SELECT 1 AS respect", "SELECT a \"ignore\" FROM t",
               "SELECT 1 lsn", "SELECT 1 repack", "SELECT 1 wait", "SELECT a wait, b lsn FROM t",
               "INSERT INTO t VALUES (1) RETURNING a wait", "INSERT INTO t VALUES (1) RETURNING a AS ignore",
               "SELECT ignore lsn FROM t", "SELECT respect wait FROM t",
               "SELECT 1 FROM t ignore", "SELECT 1 FROM t respect", "SELECT * FROM f(x) ignore",
               "UPDATE t ignore SET a = 1", "DELETE FROM t respect WHERE respect.a = 1"});
}

// Where the grammar takes an identifier that is no keyword of any kind, the
// five words are refused now; quoted, they are identifiers.
TEST(Pg19Grammar, NewKeywordsAreNotPlainIdentifiers) {
    expect_pg({"SELECT EXTRACT(wait FROM x) FROM t", "SELECT EXTRACT(lsn FROM x) FROM t",
               "SELECT EXTRACT(repack FROM x) FROM t", "SELECT EXTRACT(ignore FROM x) FROM t",
               "SELECT EXTRACT(respect FROM x) FROM t", "SET TIME ZONE wait", "SET TIME ZONE lsn",
               "CREATE AGGREGATE a (wait = int4, sfunc = f)"},
              {"SELECT EXTRACT(\"wait\" FROM x) FROM t", "SELECT EXTRACT(epoch FROM x) FROM t",
               "SET TIME ZONE \"wait\"", "SET TIME ZONE utc", "CREATE AGGREGATE a (basetype = int4, sfunc = f)"});
}

// ---- New statements ---------------------------------------------------------

TEST(Pg19Grammar, Repack) {
    for (const char* sql : {
            "REPACK", "REPACK t", "REPACK public.t", "REPACK db.public.t", "REPACK \"T\"", "REPACK t (a)",
            "REPACK t (a, b, c)", "REPACK t USING INDEX", "REPACK t USING INDEX i",
            "REPACK t (a, b) USING INDEX i", "REPACK t (a, b) USING INDEX", "REPACK USING INDEX",
            "REPACK (VERBOSE)", "REPACK (VERBOSE) t", "REPACK (VERBOSE, ANALYZE) t", "REPACK (ANALYSE) t",
            "REPACK (CONCURRENTLY true, VERBOSE false) public.t USING INDEX i",
            "REPACK (VERBOSE on, ANALYZE off) t (a, b)", "REPACK (VERBOSE) USING INDEX",
            "REPACK (unknown 1, other 'x', third -2.5, format json) t", "REPACK (v U&'x', w E'x', x $$x$$) t",
            "repack t using index i", "REPACK wait USING INDEX lsn", "REPACK repack (repack) USING INDEX repack",
            "REPACK ignore;"})
        round_trip(sql, StmtType::REPACK);
    expect_pg({"REPACK USING INDEX i", "REPACK USING", "REPACK t USING", "REPACK t USING i",
               "REPACK t USING INDEX i j", "REPACK t USING INDEX i.j", "REPACK t, u", "REPACK t ()",
               "REPACK t (a,)", "REPACK t (a b)", "REPACK t (1)", "REPACK t (a.b)", "REPACK ()", "REPACK () t",
               "REPACK (VERBOSE,) t", "REPACK (VERBOSE = true) t", "REPACK (select) t", "REPACK VERBOSE t",
               "REPACK VERBOSE", "REPACK ONLY t", "REPACK t *", "REPACK a.b.c.d", "REPACK t[1]", "REPACK t.*",
               "REPACK 't'", "REPACK 1", "REPACK t USING INDEX 'i'", "REPACK t USING INDEX (i)",
               "REPACK t (a) (b)", "REPACK t USING INDEX i (a)", "REPACK (VERBOSE) (ANALYZE) t",
               "REPACK CONCURRENTLY t", "REPACK t CONCURRENTLY", "REPACK TABLE t", "REPACK INDEX i",
               "REPACK select", "REPACK t USING INDEX select", "REPACK (v NULL) t", "REPACK (v 1 + 2) t",
               "EXPLAIN REPACK t"},
              {});
    EXPECT_EQ(emit("REPACK (VERBOSE, ANALYZE off) public.t (a, b) USING INDEX i"),
              "REPACK (VERBOSE, ANALYZE off) public . t (a, b) USING INDEX i");
}

// The command node holds the options, the relation, its columns and the index.
TEST(Pg19Grammar, RepackTree) {
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "REPACK (VERBOSE, ANALYZE off) s.t (a, b) USING INDEX i";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::REPACK);
    ASSERT_NE(r.ast, nullptr);
    EXPECT_EQ(r.ast->type, NodeType::NODE_PG_COMMAND_STMT);
    const AstNode* options = r.ast->first_child;
    ASSERT_NE(options, nullptr);
    EXPECT_EQ(options->type, NodeType::NODE_PG_DDL_LIST);
    EXPECT_EQ(child_count(options), 2u);
    EXPECT_EQ(value_of(options->first_child->first_child), "VERBOSE");
    const AstNode* analyze = options->first_child->next_sibling;
    EXPECT_EQ(value_of(analyze->first_child), "ANALYZE");
    EXPECT_EQ(value_of(analyze->first_child->next_sibling), "off");
    const AstNode* relation = options->next_sibling;
    ASSERT_NE(relation, nullptr);
    EXPECT_EQ(relation->type, NodeType::NODE_PG_DDL_CLAUSE);
    EXPECT_EQ(value_of(relation->first_child), "s");
    const AstNode* columns = relation->next_sibling;
    ASSERT_NE(columns, nullptr);
    EXPECT_EQ(columns->type, NodeType::NODE_PG_DDL_LIST);
    EXPECT_EQ(child_count(columns), 2u);
    EXPECT_EQ(value_of(columns->first_child), "a");
    const AstNode* using_word = columns->next_sibling;
    EXPECT_EQ(value_of(using_word), "USING");
    const AstNode* index = using_word->next_sibling->next_sibling;
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->type, NodeType::NODE_IDENTIFIER);
    EXPECT_EQ(value_of(index), "i");
}

TEST(Pg19Grammar, WaitForLsn) {
    for (const char* sql : {
            "WAIT FOR LSN '0/3000000'", "wait for lsn '0/1';", "WAIT FOR LSN '0/3000000' WITH (TIMEOUT '1s')",
            "WAIT FOR LSN '0/3000000' WITH (MODE 'standby_replay')",
            "WAIT FOR LSN '0/3000000' WITH (MODE standby_flush, TIMEOUT 100, NO_THROW true)",
            "WAIT FOR LSN '0/3000000' WITH (TIMEOUT '100ms', NO_THROW)",
            "WAIT FOR LSN '0/3000000' WITH (a 1, b -2.5, c on, d off, e 'x', analyze, format json)",
            "WAIT FOR LSN 'not an lsn'", "WAIT FOR LSN ''", "WAIT FOR LSN E'0/1'", "WAIT FOR LSN U&'0/1'",
            "WAIT FOR LSN $$0/1$$", "WAIT FOR LSN $a$0/1$a$", "WAIT FOR LSN '0/1' WITH (timeout U&'1s')"})
        round_trip(sql, StmtType::WAIT);
    expect_pg({"WAIT", "WAIT FOR", "WAIT FOR LSN", "WAIT LSN '0/1'", "WAIT FOR '0/1'", "WAIT FOR LSN 0/1",
               "WAIT FOR LSN 1", "WAIT FOR LSN lsn", "WAIT FOR LSN \"0/1\"", "WAIT FOR LSN NULL",
               "WAIT FOR LSN $1", "WAIT FOR LSN '0/1'::pg_lsn", "WAIT FOR LSN ('0/1')",
               "WAIT FOR LSN '0/1' || '0'", "WAIT FOR LSN '0/1', '0/2'", "WAIT FOR LSN '0/1' '0/2'",
               "WAIT FOR LSN B'01'", "WAIT FOR LSN X'01'", "WAIT FOR LSN N'0/1'", "WAIT FOR LSN '0/1' WITH",
               "WAIT FOR LSN '0/1' WITH ()", "WAIT FOR LSN '0/1' WITH (TIMEOUT '1s',)",
               "WAIT FOR LSN '0/1' WITH (TIMEOUT = '1s')", "WAIT FOR LSN '0/1' WITH TIMEOUT '1s'",
               "WAIT FOR LSN '0/1' (TIMEOUT '1s')", "WAIT FOR LSN '0/1' WITH (TIMEOUT '1s') WITH (NO_THROW)",
               "WAIT FOR LSN '0/1' WITH (select)", "WAIT FOR LSN '0/1' TIMEOUT 1", "WAIT FOR LSN '0/1' NOWAIT",
               "WAIT FOR XID '1'", "WAIT UNTIL LSN '0/1'", "WAIT FOR LSN '0/1' WITH (TIMEOUT NULL)",
               "EXPLAIN WAIT FOR LSN '0/1'"},
              {});
    // The LSN is a string literal child; the options are a list of name/value clauses.
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "WAIT FOR LSN '0/3000000' WITH (TIMEOUT '1s', NO_THROW)";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    const AstNode* lsn = find(r.ast, NodeType::NODE_LITERAL_STRING);
    ASSERT_NE(lsn, nullptr);
    EXPECT_EQ(value_of(lsn), "0/3000000");
    const AstNode* options = find(r.ast, NodeType::NODE_PG_DDL_LIST);
    ASSERT_NE(options, nullptr);
    EXPECT_EQ(child_count(options), 2u);
    EXPECT_EQ(value_of(options->first_child->first_child), "TIMEOUT");
    EXPECT_EQ(value_of(options->first_child->first_child->next_sibling), "1s");
}

// ---- Changed statements -----------------------------------------------------

TEST(Pg19Grammar, CheckpointOptions) {
    for (const char* sql : {
            "CHECKPOINT", "CHECKPOINT;", "CHECKPOINT (MODE FAST)", "CHECKPOINT (MODE SPREAD)",
            "CHECKPOINT (FLUSH_UNLOGGED)", "CHECKPOINT (FLUSH_UNLOGGED true)",
            "CHECKPOINT (FLUSH_UNLOGGED false, MODE fast)", "CHECKPOINT (MODE 'fast')", "CHECKPOINT (unknown)",
            "CHECKPOINT (unknown 1, other -2, x 1.5, y on, analyze, verbose off, format json)",
            "checkpoint (mode fast)"})
        round_trip(sql, StmtType::CHECKPOINT);
    expect_pg({"CHECKPOINT ()", "CHECKPOINT (MODE FAST,)", "CHECKPOINT (MODE = FAST)", "CHECKPOINT MODE FAST",
               "CHECKPOINT FAST", "CHECKPOINT (MODE FAST) (FLUSH_UNLOGGED)", "CHECKPOINT (select)",
               "CHECKPOINT (MODE NULL)", "CHECKPOINT (MODE FAST SPREAD)", "CHECKPOINT 1", "CHECKPOINT t",
               "CHECKPOINT (MODE FAST) t", "CHECKPOINT WITH (MODE FAST)", "CHECKPOINT (", "CHECKPOINT (MODE"},
              {});
    EXPECT_EQ(emit("CHECKPOINT (MODE FAST, FLUSH_UNLOGGED false)"), "CHECKPOINT (MODE FAST, FLUSH_UNLOGGED false)");
    EXPECT_EQ(emit("CHECKPOINT"), "CHECKPOINT");
}

// SET name { TO | = } NULL: NULL is the whole value, never a list element.
TEST(Pg19Grammar, SetToNull) {
    expect_pg({"SET search_path TO NULL, a", "SET search_path TO a, NULL", "SET search_path = NULL, NULL",
               "SET search_path TO NULL NULL", "SET search_path NULL", "SET search_path TO NOT NULL",
               "SET search_path TO (NULL)", "SET search_path TO NULL::text", "SET search_path TO -NULL",
               "SET search_path FROM NULL", "SET search_path TO DEFAULT, a", "SET search_path TO a, DEFAULT",
               "SET TIME ZONE NULL", "SET ROLE NULL",
               "SET SESSION AUTHORIZATION NULL", "SET XML OPTION NULL", "SET TRANSACTION NULL", "RESET NULL",
               "SET NULL TO 1"},
              {"SET search_path TO NULL", "SET search_path = NULL", "SET LOCAL search_path TO NULL",
               "SET SESSION search_path = NULL", "SET x.y TO NULL", "set datestyle to null",
               "SET search_path TO 'NULL'", "SET search_path TO \"NULL\"", "SET search_path TO DEFAULT"});
    EXPECT_EQ(emit("SET search_path TO NULL"), "SET search_path = NULL");
    EXPECT_EQ(emit("SET LOCAL x.y = null"), "SET LOCAL x.y = null");
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SET SESSION search_path TO NULL";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::SET);
    const AstNode* assignment = find(r.ast, NodeType::NODE_VAR_ASSIGNMENT);
    ASSERT_NE(assignment, nullptr);
    ASSERT_EQ(child_count(assignment), 2u);
    EXPECT_EQ(assignment->first_child->next_sibling->type, NodeType::NODE_LITERAL_NULL);
    // A quoted "NULL" is a name, a string 'NULL' a string.
    const std::string quoted = "SET search_path TO \"NULL\"";
    const ParseResult q = parser.parse(quoted.data(), quoted.size());
    ASSERT_TRUE(q.ok());
    EXPECT_EQ(find(q.ast, NodeType::NODE_LITERAL_NULL), nullptr);
}

// The same generic_set rule serves ALTER SYSTEM, ALTER ROLE, ALTER DATABASE
// and the SET clause of functions.
TEST(Pg19Grammar, SettingClausesTakeNull) {
    for (const char* sql : {
            "ALTER SYSTEM SET shared_preload_libraries TO NULL", "ALTER SYSTEM SET shared_preload_libraries = NULL",
            "ALTER SYSTEM SET x.y = NULL", "ALTER SYSTEM SET work_mem = 8192", "ALTER SYSTEM SET work_mem TO DEFAULT",
            "ALTER SYSTEM SET search_path = a, b", "ALTER SYSTEM RESET work_mem", "ALTER SYSTEM RESET ALL",
            "ALTER SYSTEM RESET x.y", "ALTER ROLE r SET search_path TO NULL", "ALTER ROLE r SET search_path = NULL",
            "ALTER ROLE r IN DATABASE d SET search_path TO NULL", "ALTER USER r SET search_path TO NULL",
            "ALTER ROLE ALL SET search_path TO NULL", "ALTER DATABASE d SET search_path TO NULL",
            "ALTER DATABASE d SET search_path = NULL", "ALTER DATABASE d SET search_path TO a, b",
            "ALTER DATABASE d SET work_mem FROM CURRENT", "ALTER DATABASE d RESET work_mem",
            "ALTER DATABASE d RESET ALL", "ALTER DATABASE d SET TABLESPACE ts", "ALTER DATABASE d SET tablespace TO x",
            "ALTER DATABASE d RESET tablespace", "ALTER DATABASE d RENAME TO e", "ALTER DATABASE d OWNER TO r",
            "ALTER DATABASE d SET TIME ZONE 'UTC'", "ALTER FUNCTION f() SET search_path TO NULL",
            "ALTER FUNCTION f() SET search_path = NULL", "ALTER PROCEDURE p() SET search_path TO NULL",
            "ALTER ROUTINE f SET search_path TO NULL"})
        round_trip(sql, StmtType::ALTER);
    for (const char* sql : {
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path TO NULL AS 'select 1'",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = NULL AS 'select 1'",
            "CREATE PROCEDURE p() LANGUAGE sql SET x.y = NULL AS 'select 1'"})
        round_trip(sql, StmtType::CREATE);
    expect_pg({"ALTER SYSTEM SET x TO NULL, a", "ALTER SYSTEM SET x TO a, NULL", "ALTER SYSTEM SET x NULL",
               "ALTER SYSTEM SET x FROM CURRENT", "ALTER SYSTEM SET TIME ZONE 'UTC'",
               "ALTER SYSTEM SET XML OPTION DOCUMENT", "ALTER SYSTEM SET SESSION AUTHORIZATION DEFAULT",
               "ALTER SYSTEM SET ROLE r", "ALTER SYSTEM SET SCHEMA 's'", "ALTER SYSTEM SET NAMES 'utf8'",
               "ALTER SYSTEM SET TRANSACTION READ ONLY", "ALTER SYSTEM RESET", "ALTER SYSTEM RESET TIME ZONE",
               "ALTER SYSTEM RESET SESSION AUTHORIZATION", "ALTER SYSTEM RESET a, b", "ALTER SYSTEM",
               "ALTER SYSTEM SET", "ALTER SYSTEM x = 1", "ALTER ROLE r SET search_path TO NULL, a",
               "ALTER DATABASE d SET search_path TO a, NULL", "ALTER DATABASE d SET TABLESPACE",
               "ALTER DATABASE d SET TABLESPACE a, b",
               "ALTER FUNCTION f() SET search_path TO NULL, a",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path TO a, NULL AS 'select 1'"},
              {});
    EXPECT_EQ(emit("ALTER SYSTEM SET search_path = NULL"), "ALTER SYSTEM SET search_path = NULL");
    EXPECT_EQ(emit("ALTER DATABASE d SET search_path TO NULL"), "ALTER DATABASE d SET search_path TO NULL");
}

// COPY ... TO in JSON format: the generic FORMAT option, FORCE_ARRAY, and the
// old-style JSON keyword.
TEST(Pg19Grammar, CopyJson) {
    for (const char* sql : {
            "COPY t TO STDOUT (FORMAT json)", "COPY t TO STDOUT (FORMAT JSON)", "COPY t TO STDOUT WITH (FORMAT json)",
            "COPY t TO STDOUT (FORMAT 'json')", "COPY t TO STDOUT (FORMAT json, FORCE_ARRAY)",
            "COPY t TO STDOUT (FORMAT json, FORCE_ARRAY true)", "COPY t TO STDOUT (FORCE_ARRAY false, FORMAT json)",
            "COPY (SELECT 1) TO STDOUT (FORMAT json)", "COPY t TO STDOUT JSON", "COPY t TO STDOUT WITH JSON",
            "COPY t TO 'f' JSON", "COPY t (a, b) TO STDOUT JSON", "COPY (SELECT 1) TO STDOUT JSON",
            "COPY t FROM STDIN (FORMAT json)", "COPY t FROM STDIN JSON", "COPY t TO STDOUT JSON HEADER",
            "COPY t FROM STDIN (ON_ERROR set_null)", "COPY t FROM STDIN (HEADER 2)",
            "COPY t FROM STDIN WITH (FORMAT csv, HEADER 3, ON_ERROR set_null, REJECT_LIMIT 5)"})
        round_trip(sql, StmtType::COPY);
    expect_pg({"COPY t TO STDOUT JSON (FORMAT json)", "COPY t TO STDOUT (FORMAT json) JSON",
               "COPY t TO STDOUT JSON,", "COPY t TO STDOUT FORMAT JSON", "COPY t TO STDOUT (FORMAT = json)",
               "COPY t TO STDOUT (FORMAT json,)", "COPY t TO STDOUT (FORMAT json FORCE_ARRAY)",
               "COPY t TO STDOUT (FORCE_ARRAY = true)", "COPY t TO STDOUT JSON 'x'", "COPY t TO STDOUT JSON AS 'x'"},
              {});
    // The old-style keyword is the FORMAT option.
    EXPECT_EQ(emit("COPY t TO STDOUT JSON"), "COPY t TO STDOUT WITH (FORMAT json)");
    EXPECT_EQ(emit("COPY t TO STDOUT (FORMAT json, FORCE_ARRAY true)"),
              "COPY t TO STDOUT WITH (FORMAT json, FORCE_ARRAY true)");
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "COPY t TO STDOUT (FORMAT json, FORCE_ARRAY)";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    const AstNode* format = find(r.ast, NodeType::NODE_COPY_OPTION);
    ASSERT_NE(format, nullptr);
    EXPECT_EQ(value_of(format), "FORMAT");
    EXPECT_EQ(value_of(format->first_child), "json");
    ASSERT_NE(format->next_sibling, nullptr);
    EXPECT_EQ(value_of(format->next_sibling), "FORCE_ARRAY");
    EXPECT_EQ(format->next_sibling->first_child, nullptr);
}

TEST(Pg19Grammar, ForeignDataWrapperConnection) {
    for (const char* sql : {
            "CREATE FOREIGN DATA WRAPPER w CONNECTION f", "CREATE FOREIGN DATA WRAPPER w CONNECTION s.f",
            "CREATE FOREIGN DATA WRAPPER w NO CONNECTION", "CREATE FOREIGN DATA WRAPPER w HANDLER h VALIDATOR v CONNECTION c",
            "CREATE FOREIGN DATA WRAPPER w CONNECTION c HANDLER h VALIDATOR v",
            "CREATE FOREIGN DATA WRAPPER w NO HANDLER NO VALIDATOR NO CONNECTION",
            "CREATE FOREIGN DATA WRAPPER w CONNECTION c OPTIONS (a 'b')", "CREATE FOREIGN DATA WRAPPER w CONNECTION \"C\"",
            "CREATE FOREIGN DATA WRAPPER connection CONNECTION connection", "CREATE FOREIGN DATA WRAPPER w CONNECTION no"})
        round_trip(sql, StmtType::CREATE);
    for (const char* sql : {
            "ALTER FOREIGN DATA WRAPPER w CONNECTION f", "ALTER FOREIGN DATA WRAPPER w CONNECTION s.f",
            "ALTER FOREIGN DATA WRAPPER w NO CONNECTION", "ALTER FOREIGN DATA WRAPPER w HANDLER h CONNECTION c",
            "ALTER FOREIGN DATA WRAPPER w CONNECTION c OPTIONS (ADD a 'b')",
            "ALTER FOREIGN DATA WRAPPER w NO CONNECTION OPTIONS (DROP a)"})
        round_trip(sql, StmtType::ALTER);
    expect_pg({"CREATE FOREIGN DATA WRAPPER w CONNECTION", "CREATE FOREIGN DATA WRAPPER w CONNECTION 'f'",
               "CREATE FOREIGN DATA WRAPPER w CONNECTION f()", "CREATE FOREIGN DATA WRAPPER w CONNECTION f, g",
               "CREATE FOREIGN DATA WRAPPER w NO", "CREATE FOREIGN DATA WRAPPER w NO CONNECTION f",
               "CREATE FOREIGN DATA WRAPPER w NO NO", "CREATE FOREIGN DATA WRAPPER w CONNECTION LIMIT 1",
               "CREATE FOREIGN DATA WRAPPER w CONNECT f", "CREATE FOREIGN DATA WRAPPER w OPTIONS (a 'b') CONNECTION c",
               "ALTER FOREIGN DATA WRAPPER w CONNECTION", "ALTER FOREIGN DATA WRAPPER w", "ALTER FOREIGN DATA WRAPPER w NO",
               "CREATE SERVER s FOREIGN DATA WRAPPER w CONNECTION c", "ALTER SERVER s CONNECTION c"},
              {});
    EXPECT_EQ(emit("CREATE FOREIGN DATA WRAPPER w HANDLER h NO VALIDATOR CONNECTION s.c"),
              "CREATE FOREIGN DATA WRAPPER w HANDLER h NO VALIDATOR CONNECTION s.c");
}

// CREATE and ALTER PUBLICATION, with the object lists of 18 and the
// ALL TABLES EXCEPT (...) and ALL SEQUENCES forms of 19.
TEST(Pg19Grammar, Publications) {
    for (const char* sql : {
            "CREATE PUBLICATION p", "CREATE PUBLICATION p WITH (publish = 'insert')", "CREATE PUBLICATION p FOR ALL TABLES",
            "CREATE PUBLICATION p FOR ALL TABLES WITH (publish = 'insert, update', publish_via_partition_root = true)",
            "CREATE PUBLICATION p FOR ALL SEQUENCES", "CREATE PUBLICATION p FOR ALL TABLES, ALL SEQUENCES",
            "CREATE PUBLICATION p FOR ALL SEQUENCES, ALL TABLES", "CREATE PUBLICATION p FOR ALL SEQUENCES WITH (publish = 'insert')",
            "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t)", "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t, u)",
            "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t, TABLE u)",
            "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE s.t, ONLY u, v *, ONLY (w))",
            "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t), ALL SEQUENCES",
            "CREATE PUBLICATION p FOR ALL SEQUENCES, ALL TABLES EXCEPT (TABLE t) WITH (publish = 'insert')",
            "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE a.b.c)", "CREATE PUBLICATION p FOR TABLE t",
            "CREATE PUBLICATION p FOR TABLE t, u", "CREATE PUBLICATION p FOR TABLE t, TABLE u",
            "CREATE PUBLICATION p FOR TABLE s.t (a, b) WHERE (a > 1)",
            "CREATE PUBLICATION p FOR TABLE t (a), u WHERE (b IS NULL), ONLY v, w *",
            "CREATE PUBLICATION p FOR TABLE ONLY (t) (a, b)", "CREATE PUBLICATION p FOR TABLE a.b.c",
            "CREATE PUBLICATION p FOR TABLES IN SCHEMA s", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, u",
            "CREATE PUBLICATION p FOR TABLES IN SCHEMA CURRENT_SCHEMA", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, CURRENT_SCHEMA",
            "CREATE PUBLICATION p FOR TABLE t, TABLES IN SCHEMA s, u, TABLE v, w",
            "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, TABLE t WHERE (a = 1)",
            "CREATE PUBLICATION p FOR TABLE t WITH (publish = 'insert')", "CREATE PUBLICATION p FOR TABLE t, tables (a)",
            "CREATE PUBLICATION p FOR TABLE \"current_schema\"", "CREATE PUBLICATION p FOR TABLE t WHERE (a IS DOCUMENT)",
            "CREATE PUBLICATION wait FOR TABLE repack, lsn"})
        round_trip(sql, StmtType::CREATE);
    for (const char* sql : {
            "ALTER PUBLICATION p SET (publish = 'insert')", "ALTER PUBLICATION p ADD TABLE t",
            "ALTER PUBLICATION p ADD TABLE t (a, b) WHERE (a > 0), u", "ALTER PUBLICATION p ADD TABLES IN SCHEMA s",
            "ALTER PUBLICATION p SET TABLE t", "ALTER PUBLICATION p SET TABLES IN SCHEMA s, CURRENT_SCHEMA",
            "ALTER PUBLICATION p SET ALL TABLES", "ALTER PUBLICATION p SET ALL SEQUENCES",
            "ALTER PUBLICATION p SET ALL TABLES, ALL SEQUENCES", "ALTER PUBLICATION p SET ALL TABLES EXCEPT (TABLE t, u)",
            "ALTER PUBLICATION p DROP TABLE t, u", "ALTER PUBLICATION p DROP TABLES IN SCHEMA s",
            "ALTER PUBLICATION p DROP TABLE t WHERE (a = 1)", "ALTER PUBLICATION p RENAME TO q",
            "ALTER PUBLICATION p OWNER TO r", "ALTER PUBLICATION p OWNER TO CURRENT_USER"})
        round_trip(sql, StmtType::ALTER);
    expect_pg({"CREATE PUBLICATION", "CREATE PUBLICATION p FOR", "CREATE PUBLICATION p FOR ALL",
               "CREATE PUBLICATION p FOR ALL TABLES, ALL TABLES", "CREATE PUBLICATION p FOR ALL SEQUENCES, ALL SEQUENCES",
               "CREATE PUBLICATION p FOR ALL TABLES, ALL SEQUENCES, ALL TABLES", "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (t)",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT TABLE t", "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE)",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT ()", "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t,)",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t (a))",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t WHERE (a = 1))",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLES IN SCHEMA s)",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE a.b.c.d)", "CREATE PUBLICATION p FOR ALL SEQUENCES EXCEPT (TABLE t)",
               "CREATE PUBLICATION p FOR ALL SEQUENCES EXCEPT (SEQUENCE s)",
               "CREATE PUBLICATION p FOR ALL TABLES EXCEPT (TABLE t) EXCEPT (TABLE u)", "CREATE PUBLICATION p FOR ALL TABLES, TABLE t",
               "CREATE PUBLICATION p FOR TABLE t, ALL SEQUENCES", "CREATE PUBLICATION p FOR ALL TABLES IN SCHEMA s",
               "CREATE PUBLICATION p FOR ALL VIEWS", "CREATE PUBLICATION p FOR SEQUENCES",
               "CREATE PUBLICATION p FOR ALL TABLES ALL SEQUENCES", "CREATE PUBLICATION p FOR t",
               "CREATE PUBLICATION p FOR t, TABLE u", "CREATE PUBLICATION p FOR CURRENT_SCHEMA", "CREATE PUBLICATION p FOR TABLE",
               "CREATE PUBLICATION p FOR TABLE t,", "CREATE PUBLICATION p FOR TABLE t WHERE a > 1",
               "CREATE PUBLICATION p FOR TABLE t ()", "CREATE PUBLICATION p FOR TABLE t (a) (b)",
               "CREATE PUBLICATION p FOR TABLE t, CURRENT_SCHEMA", "CREATE PUBLICATION p FOR TABLE a.b.c.d",
               "CREATE PUBLICATION p FOR TABLE t[1]", "CREATE PUBLICATION p FOR TABLE t.*", "CREATE PUBLICATION p FOR TABLE t AS x",
               "CREATE PUBLICATION p FOR TABLES IN SCHEMA", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s.t",
               "CREATE PUBLICATION p FOR TABLES IN SCHEMA s (a)", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s WHERE (a = 1)",
               "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, t (a)", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, t WHERE (a = 1)",
               "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, a.b", "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, ONLY t",
               "CREATE PUBLICATION p FOR TABLES IN SCHEMA s, t *", "CREATE PUBLICATION p FOR TABLES SCHEMA s",
               "CREATE PUBLICATION p WITH", "CREATE PUBLICATION p WITH ()", "CREATE PUBLICATION p (publish = 'insert')",
               "CREATE PUBLICATION p.q", "CREATE PUBLICATION IF NOT EXISTS p", "CREATE OR REPLACE PUBLICATION p",
               "ALTER PUBLICATION p", "ALTER PUBLICATION p SET", "ALTER PUBLICATION p ADD ALL TABLES",
               "ALTER PUBLICATION p DROP ALL TABLES", "ALTER PUBLICATION p ADD ALL SEQUENCES",
               "ALTER PUBLICATION p SET ALL TABLES, ALL TABLES", "ALTER PUBLICATION p SET ALL TABLES WITH (publish = 'insert')",
               "ALTER PUBLICATION p ADD (publish = 'insert')", "ALTER PUBLICATION p ADD t", "ALTER PUBLICATION p SET t",
               "ALTER PUBLICATION p DROP", "ALTER PUBLICATION p ADD TABLE t WITH (a = b)", "ALTER PUBLICATION p REFRESH"},
              {});
    EXPECT_EQ(emit("create publication p for all tables except (table s.t, only (u)), all sequences with (publish = 'insert')"),
              "create publication p for all tables except (table s.t, only (u)), all sequences with (publish = 'insert')");
}

// The row filter of a published table is an expression tree.
TEST(Pg19Grammar, PublicationTree) {
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "CREATE PUBLICATION p FOR TABLE s.t (a, b) WHERE (a > 1), TABLES IN SCHEMA x";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::CREATE);
    ASSERT_NE(r.ast, nullptr);
    EXPECT_EQ(r.ast->type, NodeType::NODE_PG_DDL_STMT);
    const AstNode* objects = find(r.ast, NodeType::NODE_PG_DDL_LIST);
    ASSERT_NE(objects, nullptr);
    ASSERT_EQ(child_count(objects), 2u);
    const AstNode* table = objects->first_child;
    EXPECT_EQ(value_of(table->first_child), "TABLE");
    const AstNode* name = table->first_child->next_sibling;
    ASSERT_NE(name, nullptr);
    EXPECT_EQ(name->type, NodeType::NODE_QUALIFIED_NAME);
    const AstNode* filter = find(table, NodeType::NODE_BINARY_OP);
    ASSERT_NE(filter, nullptr);
    EXPECT_EQ(value_of(filter), ">");
    EXPECT_EQ(value_of(table->next_sibling->first_child), "TABLES");
}

TEST(Pg19Grammar, Subscriptions) {
    for (const char* sql : {
            "CREATE SUBSCRIPTION s CONNECTION 'dbname=x' PUBLICATION p",
            "CREATE SUBSCRIPTION s CONNECTION 'dbname=x' PUBLICATION p, q WITH (connect = false)",
            "CREATE SUBSCRIPTION s CONNECTION 'dbname=x' PUBLICATION p WITH (slot_name = NONE, enabled = false, copy_data = true, origin = none)",
            "CREATE SUBSCRIPTION s CONNECTION E'dbname=x' PUBLICATION p", "CREATE SUBSCRIPTION s CONNECTION U&'dbname=x' PUBLICATION p",
            "CREATE SUBSCRIPTION s CONNECTION $$dbname=x$$ PUBLICATION p", "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p",
            "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p, q",
            "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p WITH (connect = false, retain_dead_tuples = true, max_retention_duration = 100)",
            "CREATE SUBSCRIPTION s SERVER \"Srv\" PUBLICATION \"P\"", "CREATE SUBSCRIPTION wait SERVER lsn PUBLICATION repack"})
        round_trip(sql, StmtType::CREATE);
    for (const char* sql : {
            "ALTER SUBSCRIPTION s SET (slot_name = 'x')", "ALTER SUBSCRIPTION s CONNECTION 'dbname=y'",
            "ALTER SUBSCRIPTION s SERVER srv", "ALTER SUBSCRIPTION s SERVER \"Srv\"", "ALTER SUBSCRIPTION s REFRESH PUBLICATION",
            "ALTER SUBSCRIPTION s REFRESH PUBLICATION WITH (copy_data = false)", "ALTER SUBSCRIPTION s REFRESH SEQUENCES",
            "ALTER SUBSCRIPTION s ADD PUBLICATION p", "ALTER SUBSCRIPTION s ADD PUBLICATION p, q WITH (refresh = false)",
            "ALTER SUBSCRIPTION s DROP PUBLICATION p", "ALTER SUBSCRIPTION s DROP PUBLICATION p, q WITH (refresh = false)",
            "ALTER SUBSCRIPTION s SET PUBLICATION p", "ALTER SUBSCRIPTION s SET PUBLICATION p, q WITH (refresh = false)",
            "ALTER SUBSCRIPTION s ENABLE", "ALTER SUBSCRIPTION s DISABLE", "ALTER SUBSCRIPTION s SKIP (lsn = '0/0')",
            "ALTER SUBSCRIPTION s SKIP (lsn = NONE)", "ALTER SUBSCRIPTION s RENAME TO t", "ALTER SUBSCRIPTION s OWNER TO r"})
        round_trip(sql, StmtType::ALTER);
    for (const char* sql : {"DROP SUBSCRIPTION s", "DROP SUBSCRIPTION IF EXISTS s", "DROP SUBSCRIPTION s CASCADE",
                            "DROP SUBSCRIPTION IF EXISTS s RESTRICT"})
        round_trip(sql, StmtType::DROP);
    expect_pg({"CREATE SUBSCRIPTION s", "CREATE SUBSCRIPTION s PUBLICATION p", "CREATE SUBSCRIPTION s CONNECTION 'x'",
               "CREATE SUBSCRIPTION s SERVER srv", "CREATE SUBSCRIPTION s SERVER PUBLICATION p",
               "CREATE SUBSCRIPTION s SERVER 'srv' PUBLICATION p", "CREATE SUBSCRIPTION s SERVER a.b PUBLICATION p",
               "CREATE SUBSCRIPTION s SERVER srv, srv2 PUBLICATION p", "CREATE SUBSCRIPTION s SERVER srv CONNECTION 'x' PUBLICATION p",
               "CREATE SUBSCRIPTION s CONNECTION 'x' SERVER srv PUBLICATION p", "CREATE SUBSCRIPTION s CONNECTION x PUBLICATION p",
               "CREATE SUBSCRIPTION s SERVER srv PUBLICATION", "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p,",
               "CREATE SUBSCRIPTION s SERVER srv PUBLICATION 'p'", "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p WITH",
               "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p (connect = false)", "CREATE SUBSCRIPTION s FOREIGN SERVER srv PUBLICATION p",
               "ALTER SUBSCRIPTION s", "ALTER SUBSCRIPTION s SERVER", "ALTER SUBSCRIPTION s SERVER 'srv'",
               "ALTER SUBSCRIPTION s SERVER a.b", "ALTER SUBSCRIPTION s SERVER srv WITH (a = b)",
               "ALTER SUBSCRIPTION s SERVER srv PUBLICATION p", "ALTER SUBSCRIPTION s REFRESH",
               "ALTER SUBSCRIPTION s REFRESH SEQUENCES WITH (copy_data = false)", "ALTER SUBSCRIPTION s REFRESH SEQUENCE",
               "ALTER SUBSCRIPTION s REFRESH TABLES", "ALTER SUBSCRIPTION s REFRESH PUBLICATION p",
               "ALTER SUBSCRIPTION s ADD SEQUENCES", "ALTER SUBSCRIPTION s SET SEQUENCES", "ALTER SUBSCRIPTION s ENABLE DISABLE",
               "ALTER SUBSCRIPTION s SKIP", "ALTER SUBSCRIPTION s SKIP lsn = '0/0'", "ALTER SUBSCRIPTION s SET",
               "ALTER SUBSCRIPTION s SET PUBLICATION", "ALTER SUBSCRIPTION s CONNECTION", "ALTER SUBSCRIPTION s CONNECTION x",
               "DROP SUBSCRIPTION", "DROP SUBSCRIPTION s, t", "DROP SUBSCRIPTION s.t"},
              {});
    EXPECT_EQ(emit("CREATE SUBSCRIPTION s SERVER srv PUBLICATION p, q WITH (connect = false)"),
              "CREATE SUBSCRIPTION s SERVER srv PUBLICATION p, q WITH (connect = false)");
    EXPECT_EQ(emit("ALTER SUBSCRIPTION s REFRESH SEQUENCES"), "ALTER SUBSCRIPTION s REFRESH SEQUENCES");
}

// ---- New clauses ------------------------------------------------------------

// { IGNORE | RESPECT } NULLS follows an ordinary function call, after WITHIN
// GROUP and FILTER and before OVER. The raw grammar takes it with or without
// OVER and on any function; parse analysis decides which functions support it.
TEST(Pg19Grammar, NullTreatment) {
    expect_pg({"SELECT lag(x) IGNORE OVER (ORDER BY y) FROM t", "SELECT lag(x) NULLS OVER (ORDER BY y) FROM t",
               "SELECT lag(x) IGNORE NULL OVER (ORDER BY y) FROM t", "SELECT lag(x) RESPECT OVER (ORDER BY y) FROM t",
               "SELECT lag(x) IGNORE NULLS RESPECT NULLS OVER (ORDER BY y) FROM t",
               "SELECT lag(x) IGNORE NULLS IGNORE NULLS OVER (ORDER BY y) FROM t",
               "SELECT lag(x) OVER (ORDER BY y) IGNORE NULLS FROM t", "SELECT lag(x) OVER (ORDER BY y IGNORE NULLS) FROM t",
               "SELECT lag(x IGNORE NULLS) OVER (ORDER BY y) FROM t",
               "SELECT lag(x) IGNORE NULLS FILTER (WHERE x > 0) OVER () FROM t",
               "SELECT lag(x) IGNORE NULLS WITHIN GROUP (ORDER BY x) FROM t", "SELECT lag(x) IGNORED NULLS OVER () FROM t",
               "SELECT lag(x) \"IGNORE\" NULLS OVER () FROM t", "SELECT lag(x) IGNORE \"NULLS\" OVER () FROM t",
               "SELECT x IGNORE NULLS FROM t", "SELECT (x) IGNORE NULLS FROM t", "SELECT 1 IGNORE NULLS",
               "SELECT lag IGNORE NULLS OVER () FROM t", "SELECT coalesce(x, 1) IGNORE NULLS FROM t",
               "SELECT nullif(x, 1) RESPECT NULLS FROM t", "SELECT CAST(x AS int) IGNORE NULLS FROM t",
               "SELECT extract(year FROM x) IGNORE NULLS FROM t", "SELECT current_date IGNORE NULLS",
               "SELECT json_arrayagg(x) IGNORE NULLS FROM t", "SELECT json_arrayagg(x) IGNORE NULLS OVER () FROM t",
               "SELECT json_objectagg(k : v) RESPECT NULLS OVER () FROM t", "SELECT greatest(a, b) IGNORE NULLS FROM t",
               "SELECT substring(a, 1) IGNORE NULLS FROM t", "SELECT trim(a) IGNORE NULLS FROM t",
               "SELECT * FROM f(x) IGNORE NULLS", "SELECT * FROM lag(x) RESPECT NULLS",
               "SELECT * FROM ROWS FROM (f(x) IGNORE NULLS)", "CREATE INDEX i ON t (f(x) IGNORE NULLS)",
               "CREATE TABLE p (a int) PARTITION BY RANGE (f(a) IGNORE NULLS)", "SELECT lag(x) IGNORE NULLS OVER FROM t"},
              {"SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) FROM t", "SELECT lag(x) RESPECT NULLS OVER (ORDER BY y) FROM t",
               "SELECT lead(x, 1) IGNORE NULLS OVER w FROM t WINDOW w AS (ORDER BY y)",
               "SELECT first_value(x) IGNORE NULLS OVER (PARTITION BY a ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
               "SELECT last_value(x) RESPECT NULLS OVER () FROM t", "SELECT nth_value(x, 2) IGNORE NULLS OVER (ORDER BY y) FROM t",
               "SELECT lag(x) ignore nulls over (order by y) FROM t", "SELECT lag(x) IGNORE NULLS FROM t",
               "SELECT f(x) RESPECT NULLS FROM t", "SELECT s.f(x) IGNORE NULLS OVER () FROM t",
               "SELECT count(*) IGNORE NULLS OVER () FROM t", "SELECT count(x) FILTER (WHERE x > 0) IGNORE NULLS OVER () FROM t",
               "SELECT sum(x) FILTER (WHERE x > 0) RESPECT NULLS FROM t",
               "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) IGNORE NULLS FROM t",
               "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 0) IGNORE NULLS OVER () FROM t",
               "SELECT array_agg(x ORDER BY y) IGNORE NULLS OVER () FROM t", "SELECT count(DISTINCT x) RESPECT NULLS FROM t",
               "SELECT f() IGNORE NULLS", "SELECT f(VARIADIC a) IGNORE NULLS FROM t",
               "SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) l FROM t", "SELECT lag(x) IGNORE NULLS AS l FROM t",
               "SELECT lag(x) IGNORE NULLS l FROM t", "SELECT lag(x) IGNORE NULLS + 1 FROM t",
               "SELECT 1 + lag(x) IGNORE NULLS OVER () FROM t", "SELECT (lag(x) IGNORE NULLS OVER ()) FROM t",
               "SELECT lag(x) IGNORE NULLS::int FROM t", "SELECT * FROM t WHERE f(x) IGNORE NULLS > 1",
               "SELECT * FROM t ORDER BY lag(x) IGNORE NULLS OVER (ORDER BY y)", "SELECT ignore(x) IGNORE NULLS OVER () FROM t",
               "SELECT respect(x) RESPECT NULLS OVER () FROM t", "SELECT lag(ignore) IGNORE NULLS OVER (ORDER BY respect) FROM t",
               "SELECT lag(x)\nIGNORE\nNULLS\nOVER () FROM t", "SELECT lag(x) IGNORE /* c */ NULLS OVER () FROM t",
               "SELECT pg_catalog.lag(x) RESPECT NULLS OVER () FROM t", "SELECT row_number() IGNORE NULLS OVER () FROM t",
               "SELECT pg_catalog.substring(a, 1) IGNORE NULLS FROM t", "SELECT left(a, 1) IGNORE NULLS FROM t",
               "INSERT INTO t SELECT lag(x) IGNORE NULLS OVER () FROM u",
               "CREATE VIEW v AS SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) FROM t",
               "CREATE INDEX i ON t ((f(x) IGNORE NULLS))", "SELECT * FROM f(x) ignore"});
    for (const char* sql : {
            "SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) FROM t", "SELECT lag(x) RESPECT NULLS OVER (ORDER BY y) FROM t",
            "SELECT lead(x, 1) IGNORE NULLS OVER w FROM t WINDOW w AS (ORDER BY y)",
            "SELECT first_value(x) IGNORE NULLS OVER (PARTITION BY a ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
            "SELECT count(x) FILTER (WHERE x > 0) IGNORE NULLS OVER () FROM t",
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 0) IGNORE NULLS OVER () FROM t",
            "SELECT array_agg(x ORDER BY y) IGNORE NULLS OVER () FROM t", "SELECT f() IGNORE NULLS",
            "SELECT s.f(x) RESPECT NULLS FROM t", "SELECT lag(x) IGNORE NULLS + 1 AS l FROM t"})
        EXPECT_EQ(emit(sql), sql);
    // The emitter prints the clause in capitals.
    EXPECT_EQ(emit("SELECT lag(x) ignore\n nulls over (order by y) l FROM t"),
              "SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) AS l FROM t");
}

TEST(Pg19Grammar, NullTreatmentTree) {
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT lag(x, 1) FILTER (WHERE x > 0) IGNORE NULLS OVER (ORDER BY y), f(a) RESPECT NULLS FROM t";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    // OVER wraps the null treatment, which wraps FILTER, which wraps the call.
    const AstNode* window = find(r.ast, NodeType::NODE_WINDOW_FUNCTION);
    ASSERT_NE(window, nullptr);
    const AstNode* treatment = window->first_child;
    ASSERT_NE(treatment, nullptr);
    ASSERT_EQ(treatment->type, NodeType::NODE_PG_NULL_TREATMENT);
    EXPECT_EQ(value_of(treatment), "IGNORE NULLS");
    ASSERT_EQ(child_count(treatment), 1u);
    const AstNode* filter = treatment->first_child;
    ASSERT_EQ(filter->type, NodeType::NODE_AGGREGATE_FILTER);
    ASSERT_NE(filter->first_child, nullptr);
    EXPECT_EQ(filter->first_child->type, NodeType::NODE_FUNCTION_CALL);
    EXPECT_EQ(value_of(filter->first_child), "lag");
    ASSERT_NE(treatment->next_sibling, nullptr);
    EXPECT_EQ(treatment->next_sibling->type, NodeType::NODE_WINDOW_SPEC);
    // Without OVER the treatment node is the select item's expression.
    const AstNode* list = find(r.ast, NodeType::NODE_SELECT_ITEM_LIST);
    ASSERT_NE(list, nullptr);
    ASSERT_EQ(child_count(list), 2u);
    const AstNode* plain = list->first_child->next_sibling->first_child;
    ASSERT_NE(plain, nullptr);
    ASSERT_EQ(plain->type, NodeType::NODE_PG_NULL_TREATMENT);
    EXPECT_EQ(value_of(plain), "RESPECT NULLS");
    ASSERT_NE(plain->first_child, nullptr);
    EXPECT_EQ(plain->first_child->type, NodeType::NODE_FUNCTION_CALL);
    EXPECT_EQ(value_of(plain->first_child), "f");
}

// IGNORE and RESPECT are a null treatment only before NULLS, and not when
// FIRST or LAST follows that NULLS: this is a sort order, which the server
// tells apart with the same lookahead. Anywhere else after a call they are
// names for whoever reads on: the operator class of an index key, of a
// partition key or of an exclusion constraint element.
TEST(Pg19Grammar, IgnoreAndRespectAfterACallAreNamesUnlessNullTreatmentFollows) {
    expect_pg({"CREATE INDEX i ON t (f(a) IGNORE NULLS)", "CREATE INDEX i ON t (f(a) IGNORE NULLS NULLS FIRST)",
               "SELECT f(a) IGNORE NULLS FIRST FROM t", "SELECT f(a) IGNORE NULLS LAST FROM t",
               "SELECT f(a) IGNORE NULLS first FROM t", "SELECT * FROM t ORDER BY f(a) IGNORE NULLS FIRST",
               "SELECT f(a) IGNORE OVER () FROM t", "SELECT f(a) ignore FROM t"},
              {"CREATE INDEX ON t (lower(a) ignore)", "CREATE INDEX ON t (lower(a) ignore NULLS FIRST)",
               "CREATE INDEX i ON t (f(a) respect.ops)", "CREATE INDEX i ON t (f(a) IGNORE NULLS FIRST)",
               "CREATE INDEX i ON t (f(a) RESPECT NULLS LAST)", "CREATE INDEX i ON t (f(a) ignore DESC NULLS LAST)",
               "CREATE INDEX i ON t (f(a) respect (x = 1))", "CREATE TABLE t (a int) PARTITION BY RANGE (f(a) ignore)",
               "ALTER TABLE t ADD CONSTRAINT c EXCLUDE USING gist (f(a) respect WITH &&)",
               "SELECT * FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST",
               "SELECT * FROM t ORDER BY f(a) RESPECT NULLS DESC NULLS LAST",
               "SELECT f(a) IGNORE NULLS OVER (ORDER BY b NULLS FIRST) FROM t", "SELECT f(a) IGNORE NULLS AS first FROM t",
               "SELECT f(a) IGNORE NULLS \"first\" FROM t", "SELECT array_agg(a ORDER BY f(b) IGNORE NULLS NULLS FIRST) FROM t",
               "SELECT rank() OVER (ORDER BY f(a) IGNORE NULLS NULLS LAST) FROM t"});
    for (const char* sql : {"CREATE INDEX ON t (lower(a) ignore)", "CREATE INDEX ON t (lower(a) ignore NULLS FIRST)",
                            "CREATE INDEX i ON t (f(a) respect.ops)", "CREATE INDEX i ON t (f(a) IGNORE NULLS FIRST)",
                            "CREATE INDEX i ON t (f(a) ignore DESC NULLS LAST)"}) {
        round_trip(sql, StmtType::CREATE);
        EXPECT_EQ(emit(sql), sql);
    }
    round_trip("SELECT * FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST", StmtType::SELECT);
    EXPECT_EQ(emit("SELECT * FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST"),
              "SELECT * FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST");

    // The operator class is no null treatment in the tree; the sort key is one.
    Parser<Dialect::PostgreSQL> parser;
    const std::string index = "CREATE INDEX i ON t (f(a) IGNORE NULLS FIRST)";
    ParseResult r = parser.parse(index.data(), index.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(find(r.ast, NodeType::NODE_PG_NULL_TREATMENT), nullptr);
    const std::string order = "SELECT * FROM t ORDER BY f(a) IGNORE NULLS NULLS FIRST";
    r = parser.parse(order.data(), order.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(value_of(find(r.ast, NodeType::NODE_PG_NULL_TREATMENT)), "IGNORE NULLS");
}

// ON CONFLICT ... DO SELECT [FOR strength] [WHERE condition].
TEST(Pg19Grammar, OnConflictDoSelect) {
    expect_pg({"INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT *", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT a",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT 1", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FROM t",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE OF t",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE NOWAIT",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE SKIP LOCKED",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE FOR SHARE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR KEY UPDATE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR NO KEY SHARE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR NO UPDATE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR READ ONLY", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE b > 0 FOR UPDATE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE b > 0 WHERE c > 0",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT SET b = 1", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT LIMIT 1",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT ORDER BY a", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT DISTINCT",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT ALL", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO (SELECT)",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) SELECT", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT NOTHING", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT DO NOTHING",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO DELETE", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO INSERT",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = 1 FOR UPDATE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING FOR UPDATE",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE CURRENT OF c",
               "MERGE INTO t USING s ON true WHEN MATCHED THEN DO SELECT"},
              {"INSERT INTO t VALUES (1) ON CONFLICT DO SELECT", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT",
               "insert into t values (1) on conflict (a) do select for update where b > 0 returning *",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE b IN (SELECT 1) RETURNING *",
               "PREPARE p AS INSERT INTO t VALUES ($1) ON CONFLICT (a) DO SELECT FOR UPDATE WHERE b = $2 RETURNING *",
               "EXPLAIN INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT RETURNING *",
               "WITH w AS (INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT RETURNING a) SELECT * FROM w"});
    for (const char* sql : {
            "INSERT INTO t VALUES (1) ON CONFLICT DO SELECT", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT RETURNING *",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE RETURNING *",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR NO KEY UPDATE RETURNING a",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR SHARE RETURNING a, b",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR KEY SHARE RETURNING a AS x",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT WHERE t.b > 0 RETURNING *",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR UPDATE WHERE t.b > 0 AND excluded.b < 5 RETURNING *",
            "INSERT INTO t VALUES (1) ON CONFLICT ON CONSTRAINT c DO SELECT FOR SHARE WHERE true RETURNING *",
            "INSERT INTO t (a, b) SELECT 1, 2 ON CONFLICT (a, b) DO SELECT FOR UPDATE",
            "INSERT INTO t AS x VALUES (1) ON CONFLICT (lower(a)) DO SELECT WHERE x.b = 1 RETURNING x.*"})
        EXPECT_EQ(emit(sql), sql);
}

TEST(Pg19Grammar, OnConflictDoSelectTree) {
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT FOR NO KEY UPDATE WHERE t.b > 0 RETURNING *";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::INSERT);
    const AstNode* action = find(r.ast, NodeType::NODE_CONFLICT_ACTION);
    ASSERT_NE(action, nullptr);
    EXPECT_EQ(value_of(action), "SELECT");
    ASSERT_EQ(child_count(action), 2u);
    const AstNode* lock = action->first_child;
    EXPECT_EQ(lock->type, NodeType::NODE_PG_ROW_LOCK);
    EXPECT_EQ(value_of(lock), "NO KEY UPDATE");
    EXPECT_EQ(lock->first_child, nullptr);
    EXPECT_EQ(lock->flags, 0);
    const AstNode* where = lock->next_sibling;
    EXPECT_EQ(where->type, NodeType::NODE_WHERE_CLAUSE);
    ASSERT_NE(where->first_child, nullptr);
    EXPECT_EQ(where->first_child->type, NodeType::NODE_BINARY_OP);
    // Neither clause: the action has no children.
    const std::string bare = "INSERT INTO t VALUES (1) ON CONFLICT (a) DO SELECT RETURNING a";
    const ParseResult b = parser.parse(bare.data(), bare.size());
    ASSERT_TRUE(b.ok() && b.full_input);
    const AstNode* bare_action = find(b.ast, NodeType::NODE_CONFLICT_ACTION);
    ASSERT_NE(bare_action, nullptr);
    EXPECT_EQ(value_of(bare_action), "SELECT");
    EXPECT_EQ(bare_action->first_child, nullptr);
    EXPECT_NE(find(b.ast, NodeType::NODE_RETURNING_CLAUSE), nullptr);
}

// ---- Predicates and SET forms with their own nodes ---------------------------

TEST(Pg19Grammar, BetweenSymmetric) {
    expect_pg({"SELECT 1 BETWEEN SYMMETRIC 3 AND", "SELECT 1 BETWEEN SYMMETRIC AND 3", "SELECT 1 BETWEEN SYMMETRIC 3",
               "SELECT 1 BETWEEN SYMMETRIC", "SELECT 1 BETWEEN SYMMETRIC ASYMMETRIC 0 AND 3",
               "SELECT 1 BETWEEN ASYMMETRIC SYMMETRIC 0 AND 3", "SELECT 1 BETWEEN SYMMETRIC SYMMETRIC 0 AND 3",
               "SELECT 1 SYMMETRIC BETWEEN 0 AND 3", "SELECT 1 BETWEEN NOT SYMMETRIC 0 AND 3",
               "SELECT 1 NOT SYMMETRIC BETWEEN 0 AND 3", "SELECT 1 BETWEEN SYMMETRIC 0, 3", "SELECT 1 BETWEEN SYMMETRIC 0 OR 3",
               "SELECT 1 BETWEEN \"SYMMETRIC\" 0 AND 3", "SELECT 1 BETWEEN SYMMETRIC 0 AND 3 BETWEEN SYMMETRIC 0 AND 1",
               "SELECT 1 BETWEEN SYMMETRIC 0 AND 3 BETWEEN 0 AND 1", "SELECT 1 BETWEEN 0 AND 3 BETWEEN SYMMETRIC 0 AND 1",
               "SELECT 1 BETWEEN SYMMETRIC 2 BETWEEN 0 AND 1 AND 3", "SELECT 1 BETWEEN SYMMETRIC 1 IS NULL AND 3",
               "SELECT 1 BETWEEN SYMMETRIC a IS UNKNOWN AND 3", "SELECT symmetric FROM t", "SELECT asymmetric FROM t",
               // The lower bound is a restricted expression; the predicate does not
               // chain with BETWEEN, IN or LIKE.
               "SELECT 'a' BETWEEN SYMMETRIC 'a' COLLATE \"C\" AND 'b'", "SELECT 1 BETWEEN SYMMETRIC NOT x AND 3",
               "SELECT 1 BETWEEN SYMMETRIC x LIKE y AND 3", "SELECT 1 BETWEEN SYMMETRIC 0 AND 2 IN (true)",
               "SELECT 1 BETWEEN SYMMETRIC 0 AND 2 LIKE 'a'", "SELECT 1 BETWEEN SYMMETRIC 0 AND 2 NOT IN (true)",
               "SELECT 1 NOT BETWEEN SYMMETRIC 0 AND 2 NOT BETWEEN SYMMETRIC false AND true",
               "SELECT 1 BETWEEN SYMMETRIC 1 AND x IN (1)"},
              {"SELECT 1 BETWEEN SYMMETRIC 3 AND 0", "SELECT 1 BETWEEN ASYMMETRIC 0 AND 3", "SELECT 1 NOT BETWEEN SYMMETRIC 3 AND 0",
               "SELECT 1 NOT BETWEEN ASYMMETRIC 0 AND 3", "SELECT * FROM t WHERE a between symmetric b and c",
               "SELECT * FROM t WHERE a NOT BETWEEN SYMMETRIC b + 1 AND c * 2 AND d",
               "SELECT a BETWEEN SYMMETRIC (SELECT 1) AND (SELECT 2) FROM t", "SELECT NOT a BETWEEN SYMMETRIC 1 AND 2 FROM t",
               "SELECT (a BETWEEN SYMMETRIC 1 AND 2) BETWEEN SYMMETRIC false AND true FROM t",
               "SELECT a BETWEEN SYMMETRIC 1 AND 2 IS TRUE FROM t", "SELECT a BETWEEN SYMMETRIC 1::int AND 2::int FROM t",
               "SELECT a BETWEEN SYMMETRIC 'a' || 'b' AND 'c' FROM t", "SELECT a BETWEEN SYMMETRIC 1 AND 2 = true FROM t",
               "SELECT a BETWEEN SYMMETRIC\n1\nAND\n2 FROM t", "SELECT 1 BETWEEN SYMMETRIC 1 AND 3 IS UNKNOWN",
               "UPDATE t SET a = 1 WHERE b BETWEEN SYMMETRIC 1 AND 2", "DELETE FROM t WHERE b NOT BETWEEN ASYMMETRIC 1 AND 2",
               "SELECT CASE WHEN a BETWEEN SYMMETRIC 1 AND 2 THEN 1 END FROM t", "SELECT 1 AS symmetric", "SELECT 1 symmetric",
               "SELECT 1 BETWEEN SYMMETRIC 1 = 1 AND 3", "SELECT 1 BETWEEN SYMMETRIC a IS DOCUMENT AND 3",
               "SELECT 1 BETWEEN SYMMETRIC x IS DISTINCT FROM y AND 3", "SELECT 'a' BETWEEN SYMMETRIC 'a' AND 'b' COLLATE \"C\"",
               "SELECT 1 BETWEEN SYMMETRIC 1 AND 3 = 3", "SELECT 1 BETWEEN SYMMETRIC -1 AND +2"});
    for (const char* sql : {
            "SELECT 1 BETWEEN SYMMETRIC 3 AND 0", "SELECT 1 BETWEEN ASYMMETRIC 0 AND 3", "SELECT 1 NOT BETWEEN SYMMETRIC 3 AND 0",
            "SELECT 1 NOT BETWEEN ASYMMETRIC 0 AND 3", "SELECT * FROM t WHERE a BETWEEN SYMMETRIC b AND c",
            "SELECT * FROM t WHERE a NOT BETWEEN SYMMETRIC b + 1 AND c * 2 AND d",
            "SELECT * FROM t WHERE a BETWEEN SYMMETRIC 1 AND 2 OR a BETWEEN ASYMMETRIC 3 AND 4",
            "SELECT a BETWEEN SYMMETRIC (SELECT 1) AND (SELECT 2) AS x FROM t",
            "SELECT (a BETWEEN SYMMETRIC 1 AND 2) BETWEEN SYMMETRIC false AND true FROM t",
            "DELETE FROM t WHERE b NOT BETWEEN ASYMMETRIC 1 AND 2"})
        EXPECT_EQ(emit(sql), sql);
    EXPECT_EQ(emit("SELECT a between\nsymmetric 1 and 2 FROM t"), "SELECT a BETWEEN SYMMETRIC 1 AND 2 FROM t");

    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT * FROM t WHERE a NOT BETWEEN SYMMETRIC b AND 10";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    const AstNode* between = find(r.ast, NodeType::NODE_PG_BETWEEN);
    ASSERT_NE(between, nullptr);
    EXPECT_EQ(value_of(between), "SYMMETRIC");
    ASSERT_EQ(child_count(between), 3u);
    EXPECT_EQ(value_of(between->first_child), "a");
    EXPECT_EQ(value_of(between->first_child->next_sibling), "b");
    EXPECT_EQ(between->first_child->next_sibling->next_sibling->type, NodeType::NODE_LITERAL_INT);
    // NOT is the unary operator around the predicate, as for BETWEEN.
    const AstNode* negation = find(r.ast, NodeType::NODE_UNARY_OP);
    ASSERT_NE(negation, nullptr);
    EXPECT_EQ(negation->first_child, between);
    // A plain BETWEEN keeps its node; the symmetric form never uses it.
    EXPECT_EQ(find(r.ast, NodeType::NODE_BETWEEN), nullptr);
    const std::string plain = "SELECT * FROM t WHERE a BETWEEN 1 AND 10";
    const ParseResult p = parser.parse(plain.data(), plain.size());
    ASSERT_TRUE(p.ok());
    EXPECT_NE(find(p.ast, NodeType::NODE_BETWEEN), nullptr);
    EXPECT_EQ(find(p.ast, NodeType::NODE_PG_BETWEEN), nullptr);
    const std::string asymmetric = "SELECT a BETWEEN ASYMMETRIC 1 AND 2 FROM t";
    const ParseResult q = parser.parse(asymmetric.data(), asymmetric.size());
    ASSERT_TRUE(q.ok());
    EXPECT_EQ(value_of(find(q.ast, NodeType::NODE_PG_BETWEEN)), "ASYMMETRIC");
}

TEST(Pg19Grammar, IsPredicates) {
    expect_pg({"SELECT x IS DOCUMENTS FROM t", "SELECT x IS \"DOCUMENT\" FROM t", "SELECT x IS NOT NOT DOCUMENT FROM t",
               "SELECT x IS NOT FROM t", "SELECT x IS CONTENT FROM t", "SELECT IS DOCUMENT",
               "SELECT a IS UNKNOWN b IS UNKNOWN FROM t", "SELECT a IS NOT NOT UNKNOWN FROM t", "SELECT a IS \"UNKNOWN\" FROM t",
               "SELECT a IS UNKNOW FROM t", "SELECT IS UNKNOWN", "SELECT a NOT IS UNKNOWN FROM t",
               "SELECT s IS NFX NORMALIZED FROM t", "SELECT s IS NFC FROM t", "SELECT s IS NOT NFC FROM t",
               "SELECT s IS NFC NFD NORMALIZED FROM t", "SELECT s IS \"NFC\" NORMALIZED FROM t",
               "SELECT s IS NFC \"NORMALIZED\" FROM t", "SELECT s IS 'NFC' NORMALIZED FROM t", "SELECT s IS NORMALIZE FROM t",
               "SELECT s IS NOT NOT NORMALIZED FROM t", "SELECT s IS NFC NOT NORMALIZED FROM t",
               // IS [NOT] DISTINCT FROM ends in an operand and does not chain; the postfix tests do.
               "SELECT x IS DISTINCT FROM y IS UNKNOWN FROM t", "SELECT x IS NOT DISTINCT FROM y IS DOCUMENT FROM t",
               "CREATE TABLE t (a boolean DEFAULT x IS UNKNOWN)", "CREATE TABLE t (a boolean DEFAULT x IS NORMALIZED)"},
              {"SELECT x IS DOCUMENT FROM t", "SELECT x IS NOT DOCUMENT FROM t", "SELECT xml '<a/>' IS DOCUMENT",
               "SELECT x is document, x is not document FROM t", "SELECT x IS DOCUMENT d FROM t", "SELECT NOT x IS DOCUMENT FROM t",
               "SELECT x || y IS DOCUMENT FROM t", "SELECT x IS DOCUMENT AND y IS NOT DOCUMENT FROM t",
               "SELECT x IS DOCUMENT = true FROM t", "SELECT x IS DOCUMENT IS TRUE FROM t", "SELECT x IS DOCUMENT IS NULL FROM t",
               "CREATE TABLE t (a boolean DEFAULT x IS DOCUMENT)", "CREATE TABLE t (a boolean DEFAULT (x IS UNKNOWN))",
               "SELECT x DOCUMENT FROM t", "SELECT x IS DOCUMENT DOCUMENT FROM t", "SELECT document FROM t",
               "SELECT b IS UNKNOWN FROM t", "SELECT b IS NOT UNKNOWN FROM t", "SELECT b is unknown, b is not unknown FROM t",
               "SELECT b IS UNKNOWN u FROM t", "SELECT * FROM t WHERE a IS NOT UNKNOWN AND b IS UNKNOWN",
               "SELECT * FROM t WHERE a = b IS UNKNOWN", "SELECT * FROM t WHERE NOT a IS UNKNOWN",
               "SELECT * FROM t WHERE (a IS UNKNOWN) IS NOT UNKNOWN", "SELECT a > b IS UNKNOWN FROM t",
               "SELECT a LIKE b IS UNKNOWN FROM t", "SELECT a IN (1, 2) IS UNKNOWN FROM t",
               "SELECT a BETWEEN 1 AND 2 IS NOT UNKNOWN FROM t", "SELECT NULL IS UNKNOWN", "SELECT (SELECT true) IS UNKNOWN",
               "SELECT a IS UNKNOWN::text FROM t", "SELECT a IS UNKNOWN = b FROM t", "SELECT a IS UNKNOWN IS NOT UNKNOWN FROM t",
               "SELECT x IS UNKNOWN IS DISTINCT FROM y FROM t", "SELECT x IS NORMALIZED IS NORMALIZED FROM t",
               "SELECT x IS DOCUMENT IS DOCUMENT FROM t",
               "SELECT a IS UNKNOWN UNKNOWN FROM t", "SELECT unknown FROM t", "SELECT 1 unknown", "SELECT 'x'::unknown",
               "SELECT s IS NORMALIZED FROM t", "SELECT s IS NOT NORMALIZED FROM t", "SELECT s IS NFC NORMALIZED FROM t",
               "SELECT s IS NFD NORMALIZED FROM t", "SELECT s IS NFKC NORMALIZED FROM t", "SELECT s IS NFKD NORMALIZED FROM t",
               "SELECT s IS NOT NFC NORMALIZED FROM t", "SELECT s IS NOT NFD NORMALIZED FROM t",
               "SELECT s IS NOT NFKC NORMALIZED FROM t", "SELECT s IS NOT NFKD NORMALIZED FROM t",
               "SELECT s is nfkc normalized, s is not normalized FROM t", "SELECT U&'\\00E4' IS NORMALIZED AS n",
               "SELECT s IS NFC NORMALIZED n FROM t", "SELECT s || 'a' IS NFC NORMALIZED FROM t",
               "SELECT s IS NORMALIZED = true FROM t", "SELECT s IS NFC NORMALIZED IS TRUE FROM t",
               "SELECT s IS NORMALIZED NFC FROM t", "SELECT s NORMALIZED FROM t", "SELECT nfc, normalized FROM t",
               "SELECT normalize(s), normalize(s, NFC), s IS NFC NORMALIZED FROM t"});
    for (const char* sql : {
            "SELECT x IS DOCUMENT FROM t", "SELECT x IS NOT DOCUMENT FROM t", "SELECT b IS UNKNOWN FROM t",
            "SELECT b IS NOT UNKNOWN AS u FROM t", "SELECT * FROM t WHERE a = b IS UNKNOWN",
            "SELECT * FROM t WHERE (a IS UNKNOWN) IS NOT UNKNOWN", "SELECT * FROM t WHERE a IS UNKNOWN OR a IS TRUE OR a IS NOT FALSE",
            "SELECT s IS NORMALIZED FROM t", "SELECT s IS NOT NORMALIZED FROM t", "SELECT s IS NFC NORMALIZED FROM t",
            "SELECT s IS NOT NFKD NORMALIZED FROM t", "SELECT s || 'a' IS NFKC NORMALIZED AS n FROM t",
            "SELECT x IS DOCUMENT AND y IS NOT DOCUMENT FROM t"})
        EXPECT_EQ(emit(sql), sql);
    EXPECT_EQ(emit("SELECT s is  not\n nfkd  normalized FROM t"), "SELECT s IS NOT NFKD NORMALIZED FROM t");
    EXPECT_EQ(emit("SELECT x is document d, b is unknown FROM t"), "SELECT x IS DOCUMENT AS d, b IS UNKNOWN FROM t");

    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SELECT * FROM t WHERE a = b IS NOT UNKNOWN";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    const AstNode* predicate = find(r.ast, NodeType::NODE_PG_IS_PREDICATE);
    ASSERT_NE(predicate, nullptr);
    EXPECT_EQ(value_of(predicate), "IS NOT UNKNOWN");
    // IS binds looser than a comparison: the operand is `a = b`.
    ASSERT_EQ(child_count(predicate), 1u);
    EXPECT_EQ(predicate->first_child->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(value_of(predicate->first_child), "=");
    for (const auto& [text, value] : std::vector<std::pair<std::string, std::string>>{
            {"SELECT x IS DOCUMENT", "IS DOCUMENT"}, {"SELECT x is not document", "IS NOT DOCUMENT"},
            {"SELECT x IS UNKNOWN", "IS UNKNOWN"}, {"SELECT x IS NORMALIZED", "IS NORMALIZED"},
            {"SELECT x IS NOT NORMALIZED", "IS NOT NORMALIZED"}, {"SELECT x IS nfc NORMALIZED", "IS NFC NORMALIZED"},
            {"SELECT x IS NFD NORMALIZED", "IS NFD NORMALIZED"}, {"SELECT x IS NFKC NORMALIZED", "IS NFKC NORMALIZED"},
            {"SELECT x IS NOT NFKD NORMALIZED", "IS NOT NFKD NORMALIZED"}}) {
        const ParseResult one = parser.parse(text.data(), text.size());
        ASSERT_TRUE(one.ok() && one.full_input) << text;
        EXPECT_EQ(value_of(find(one.ast, NodeType::NODE_PG_IS_PREDICATE)), value) << text;
    }
    // IS NULL, IS TRUE and IS JSON keep the nodes they had.
    const std::string others = "SELECT a IS NULL, a IS TRUE, a IS JSON FROM t";
    const ParseResult o = parser.parse(others.data(), others.size());
    ASSERT_TRUE(o.ok());
    EXPECT_EQ(find(o.ast, NodeType::NODE_PG_IS_PREDICATE), nullptr);
}

TEST(Pg19Grammar, SetXmlOption) {
    expect_pg({"SET XML OPTION", "SET XML OPTION 'DOCUMENT'", "SET XML OPTION document, content", "SET XML OPTION = DOCUMENT",
               "SET XML OPTION TO DOCUMENT", "SET XML DOCUMENT", "SET XML OPTION TEXT", "SET XML OPTION DEFAULT",
               "SET XML OPTION \"DOCUMENT\"", "SET XML OPTIONS DOCUMENT", "SET LOCAL XML OPTION", "SET XML OPTION DOCUMENT CONTENT"},
              {"SET XML OPTION DOCUMENT", "SET XML OPTION CONTENT", "set xml option content", "SET LOCAL XML OPTION DOCUMENT",
               "SET SESSION XML OPTION CONTENT", "SET xmloption = document", "SET xml TO 1", "SET xml.option = 1"});
    EXPECT_EQ(emit("SET XML OPTION DOCUMENT"), "SET XML OPTION DOCUMENT");
    // The scope keeps its spelling, as in `SET local x = 1`; the form is printed in capitals.
    EXPECT_EQ(emit("set local xml option content"), "SET local XML OPTION CONTENT");
    EXPECT_EQ(emit("SET SESSION XML OPTION CONTENT"), "SET SESSION XML OPTION CONTENT");
    EXPECT_EQ(emit("SET xmloption TO content"), "SET xmloption = content");
    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SET LOCAL XML OPTION DOCUMENT";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::SET);
    const AstNode* assignment = find(r.ast, NodeType::NODE_VAR_ASSIGNMENT);
    ASSERT_NE(assignment, nullptr);
    EXPECT_TRUE(assignment->flags & FLAG_SET_PG_XML_OPTION);
    const AstNode* target = assignment->first_child;
    ASSERT_NE(target, nullptr);
    ASSERT_EQ(child_count(target), 2u);
    EXPECT_EQ(value_of(target->first_child), "LOCAL");
    EXPECT_EQ(value_of(target->first_child->next_sibling), "xmloption");
    EXPECT_EQ(value_of(target->next_sibling), "DOCUMENT");
}

// SET [LOCAL | SESSION] TIME ZONE zone_value: a string, a non-keyword
// identifier, a signed number, an hour/minute interval, DEFAULT or LOCAL.
TEST(Pg19Grammar, SetTimeZone) {
    expect_pg({"SET TIME ZONE", "SET TIME ZONE 1 + 2", "SET TIME ZONE - - 8", "SET TIME ZONE -(8)", "SET TIME ZONE (8)",
               "SET TIME ZONE 8, 9", "SET TIME ZONE 'UTC', 'x'", "SET TIME ZONE 'a' || 'b'", "SET TIME ZONE = 'UTC'",
               "SET TIME ZONE TO 'UTC'", "SET TIME ZONE NULL", "SET TIME ZONE true", "SET TIME ZONE on", "SET TIME ZONE a.b",
               "SET TIME ZONE zone", "SET TIME ZONE time", "SET TIME ZONE select", "SET TIME ZONE current_user",
               "SET TIME ZONE now()", "SET TIME ZONE 'UTC'::text", "SET TIME ZONE $1", "SET TIME ZONE -'8'",
               "SET TIME ZONE INTERVAL '1' DAY", "SET TIME ZONE INTERVAL '1' YEAR TO MONTH", "SET TIME ZONE INTERVAL '1' HOUR TO SECOND",
               "SET TIME ZONE INTERVAL '1' MINUTE TO SECOND", "SET TIME ZONE INTERVAL '1' SECOND", "SET TIME ZONE INTERVAL(2) '1' HOUR",
               "SET TIME ZONE INTERVAL 1", "SET TIME ZONE INTERVAL", "SET TIME ZONE INTERVAL '1' HOUR HOUR",
               "SET TIME ZONE INTERVAL '1' DAY TO MINUTE", "SET TIME ZONE B'1'", "SET TIME ZONE X'1'", "SET TIME ZONES 'UTC'",
               "SET TIME 'UTC'", "SET LOCAL TIME ZONE", "SET LOCAL TIME ZONE 1 + 2", "SET LOCAL TIME 8", "SET SESSION TIME ZONE",
               "SET LOCAL LOCAL TIME ZONE 8", "SET SESSION LOCAL TIME ZONE 8", "SET TIME ZONE 'UTC' 'x'"},
              {"SET TIME ZONE 'UTC'", "SET TIME ZONE \"UTC\"", "SET TIME ZONE utc", "SET TIME ZONE PST8PDT", "SET TIME ZONE DEFAULT",
               "SET TIME ZONE LOCAL", "SET TIME ZONE 0", "SET TIME ZONE -8", "SET TIME ZONE +8", "SET TIME ZONE 10.5",
               "SET TIME ZONE - 5.5", "SET TIME ZONE .5", "SET TIME ZONE 1e1", "SET TIME ZONE 0x10", "SET TIME ZONE 1_0",
               "SET TIME ZONE INTERVAL '-08:00' HOUR TO MINUTE", "SET TIME ZONE INTERVAL '8' HOUR", "SET TIME ZONE INTERVAL '30' MINUTE",
               "SET TIME ZONE INTERVAL '8'", "SET TIME ZONE INTERVAL(2) '8'", "SET TIME ZONE INTERVAL '-08:00' hour   to   minute",
               "SET TIME ZONE E'UTC'", "SET TIME ZONE U&'UTC'", "SET TIME ZONE $$UTC$$", "SET LOCAL TIME ZONE 'Europe/Paris'",
               "SET LOCAL TIME ZONE -8", "SET LOCAL TIME ZONE - 8", "SET LOCAL TIME ZONE 10.5", "SET LOCAL TIME ZONE DEFAULT",
               "SET LOCAL TIME ZONE LOCAL", "SET LOCAL TIME ZONE utc", "SET LOCAL TIME ZONE INTERVAL '-08:00' HOUR TO MINUTE",
               "SET SESSION TIME ZONE 'UTC'", "SET SESSION TIME ZONE 3", "SET SESSION TIME ZONE -3.5", "SET SESSION TIME ZONE DEFAULT",
               "SET time = 1", "SET time.zone = 1", "SET timezone TO -8", "set time zone 'UTC'"});
    for (const char* sql : {
            "SET TIME ZONE 'UTC'", "SET TIME ZONE utc", "SET TIME ZONE DEFAULT", "SET TIME ZONE LOCAL", "SET TIME ZONE -8",
            "SET TIME ZONE 10.5", "SET TIME ZONE INTERVAL '-08:00' HOUR TO MINUTE", "SET TIME ZONE INTERVAL(2) '8'",
            "SET TIME ZONE U&'UTC'", "SET LOCAL TIME ZONE 'Europe/Paris'", "SET LOCAL TIME ZONE -8", "SET LOCAL TIME ZONE 10.5",
            "SET LOCAL TIME ZONE LOCAL", "SET SESSION TIME ZONE 'UTC'", "SET SESSION TIME ZONE -3.5"})
        EXPECT_EQ(emit(sql), sql);
    EXPECT_EQ(emit("set local time zone - 8"), "SET local TIME ZONE -8");
    // The setting written by name is an ordinary assignment.
    EXPECT_EQ(emit("SET LOCAL timezone = 10.5"), "SET LOCAL timezone = 10.5");

    Parser<Dialect::PostgreSQL> parser;
    const std::string sql = "SET LOCAL TIME ZONE -8";
    const ParseResult r = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(r.ok() && r.full_input);
    EXPECT_EQ(r.stmt_type, StmtType::SET);
    const AstNode* assignment = find(r.ast, NodeType::NODE_VAR_ASSIGNMENT);
    ASSERT_NE(assignment, nullptr);
    EXPECT_TRUE(assignment->flags & FLAG_SET_PG_TIME_ZONE);
    const AstNode* target = assignment->first_child;
    ASSERT_EQ(child_count(target), 2u);
    EXPECT_EQ(value_of(target->first_child), "LOCAL");
    EXPECT_EQ(value_of(target->first_child->next_sibling), "timezone");
    const AstNode* value = target->next_sibling;
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(value->type, NodeType::NODE_UNARY_OP);
    ASSERT_NE(value->first_child, nullptr);
    EXPECT_EQ(value->first_child->type, NodeType::NODE_LITERAL_INT);
    const std::string plain = "SET timezone = 'UTC'";
    const ParseResult p = parser.parse(plain.data(), plain.size());
    ASSERT_TRUE(p.ok());
    EXPECT_EQ(find(p.ast, NodeType::NODE_VAR_ASSIGNMENT)->flags, 0);
}

// SET SCHEMA takes a value; DEFAULT belongs to SET NAMES.
TEST(Pg19Grammar, SetSchemaTakesNoDefault) {
    expect_pg({"SET SCHEMA DEFAULT", "SET LOCAL SCHEMA DEFAULT", "SET SESSION SCHEMA DEFAULT",
               "ALTER ROLE r SET SCHEMA DEFAULT", "ALTER FUNCTION f() SET SCHEMA DEFAULT",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET SCHEMA DEFAULT AS 'select 1'"},
              {"SET SCHEMA 'public'", "ALTER ROLE r SET SCHEMA 's'", "SET NAMES DEFAULT", "SET NAMES 'utf8'", "SET NAMES"});
    EXPECT_EQ(emit("SET SCHEMA 'public'"), "SET search_path = 'public'");
}

// ---- Forms next to the ones above, corrected to the server's grammar ----------

// The lower bound of BETWEEN is a restricted expression (b_expr): it takes
// comparisons, IS [NOT] DISTINCT FROM and IS [NOT] DOCUMENT, but no NOT,
// COLLATE, AT TIME ZONE or other predicate outside parentheses. The upper
// bound is a full expression up to the next predicate.
TEST(Pg19Grammar, BetweenBounds) {
    expect_pg({"SELECT 'a' BETWEEN 'a' COLLATE \"C\" AND 'b'", "SELECT now() BETWEEN now() AT TIME ZONE 'UTC' AND now()",
               "SELECT 1 BETWEEN NOT x AND 3", "SELECT 1 BETWEEN x IS NULL AND 3", "SELECT 1 BETWEEN x IS TRUE AND 3",
               "SELECT 1 BETWEEN x LIKE y AND 3", "SELECT 1 BETWEEN x IN (1) AND 3", "SELECT 1 BETWEEN 1 OR 2 AND 3"},
              {"SELECT 1 BETWEEN 1 = 1 AND 3", "SELECT 1 BETWEEN 1 < 2 AND 3", "SELECT 1 BETWEEN x IS DOCUMENT AND 3",
               "SELECT 1 BETWEEN x IS DISTINCT FROM y AND 3", "SELECT 'a' BETWEEN 'a' AND 'b' COLLATE \"C\"",
               "SELECT now() BETWEEN now() AND now() AT TIME ZONE 'UTC'", "SELECT 1 BETWEEN 1 AND NOT x",
               "SELECT 1 BETWEEN (1 OR 2) AND 3", "SELECT 1 BETWEEN 1 + 1 AND 2 * 3", "SELECT 1 BETWEEN -1 AND +2",
               "SELECT 1 BETWEEN 1::int AND 2::int", "SELECT 1 BETWEEN a.b AND c[1]", "SELECT 1 BETWEEN 1 @@ 2 AND 3 ## 4",
               "SELECT 1 BETWEEN 1 AND 2 AND 3", "SELECT 1 BETWEEN 1 AND 2 OR true", "SELECT 1 BETWEEN 1 AND 3 = 3"});
    EXPECT_EQ(emit("SELECT 1 BETWEEN 1 = 1 AND 3"), "SELECT 1 BETWEEN 1 = 1 AND 3");
}

// A subscript holds a full expression wherever its array stands: in the lower
// bound of BETWEEN, in POSITION, in a column default. The restriction is on
// the operator chain around the reference, not inside the brackets.
TEST(Pg19Grammar, SubscriptsInRestrictedExpressions) {
    expect_pg({"SELECT * FROM t WHERE a BETWEEN b[c] IS NULL AND e", "SELECT * FROM t WHERE a BETWEEN b[c AND d]",
               "SELECT * FROM t WHERE a BETWEEN b[c AND d] OR e AND f", "SELECT POSITION(b AND c IN e) FROM t",
               "SELECT POSITION(b IN e[1] OR f) FROM t"},
              {"SELECT * FROM t WHERE a BETWEEN b[c IS NULL] AND e", "SELECT * FROM t WHERE a BETWEEN b[c AND d] AND e",
               "SELECT * FROM t WHERE a BETWEEN b[c IN (1, 2)] AND e", "SELECT * FROM t WHERE a BETWEEN b[c OR d] AND e",
               "SELECT * FROM t WHERE a BETWEEN b[c LIKE 'x'] AND e", "SELECT * FROM t WHERE a BETWEEN b[1:c OR d] AND e",
               "SELECT * FROM t WHERE a BETWEEN b.c[d AND e] AND f", "SELECT * FROM t WHERE a NOT BETWEEN b[c IS NULL] AND e",
               "SELECT * FROM t WHERE a BETWEEN SYMMETRIC b[c AND d] AND e", "SELECT * FROM t WHERE a BETWEEN b[NOT c] AND e",
               "SELECT * FROM t WHERE a BETWEEN b[c BETWEEN 1 AND 2] AND e", "SELECT * FROM t WHERE a BETWEEN (b)[c IS NULL] AND e",
               "SELECT * FROM t WHERE a BETWEEN b[c][d OR e] AND f", "SELECT * FROM t WHERE a BETWEEN b[1:2][c IS NULL] AND f",
               "SELECT * FROM t WHERE a BETWEEN (b).c[d AND e] AND f", "SELECT * FROM t WHERE a BETWEEN $1[c AND d] AND f",
               "SELECT * FROM t WHERE a BETWEEN b < c[d OR e] AND f",
               "SELECT * FROM t WHERE a BETWEEN b IS DISTINCT FROM c[d AND e] AND f",
               "SELECT * FROM t WHERE a BETWEEN b[c]::int AND e", "SELECT * FROM t WHERE a BETWEEN b::numeric(10, 2) AND e",
               "SELECT * FROM t WHERE a BETWEEN b[c] AND d AND e", "SELECT POSITION(b[c AND d] IN e) FROM t",
               "SELECT POSITION(b[c IS NULL] IN e[f OR g]) FROM t", "CREATE TABLE t (a int DEFAULT b[c IS NULL])",
               "CREATE TABLE t (a int DEFAULT b[c AND d])"});
    for (const char* sql : {"SELECT * FROM t WHERE a BETWEEN b[c IS NULL] AND e", "SELECT * FROM t WHERE a BETWEEN b[1:c OR d] AND e",
                            "SELECT * FROM t WHERE a NOT BETWEEN b.c[d AND e] AND f",
                            "SELECT * FROM t WHERE a BETWEEN SYMMETRIC b[c IN (1, 2)] AND e",
                            "SELECT POSITION(b[c IS NULL] IN e[f OR g]) FROM t"}) {
        round_trip(sql, StmtType::SELECT);
        EXPECT_EQ(emit(sql), sql);
    }
}

// A quantified comparison (= ANY, <> ALL, < SOME) is no restricted
// expression: as the lower bound of BETWEEN, in POSITION or in a column
// default it needs parentheses.
TEST(Pg19Grammar, QuantifiedComparisonIsNoRestrictedExpression) {
    expect_pg({"SELECT * FROM t WHERE a BETWEEN b = ANY (c) AND d", "SELECT * FROM t WHERE a BETWEEN b = ALL (c) AND d",
               "SELECT * FROM t WHERE a BETWEEN b < SOME (c) AND d", "SELECT * FROM t WHERE a BETWEEN b <> ALL (ARRAY[1]) AND d",
               "SELECT * FROM t WHERE a BETWEEN SYMMETRIC b = ANY (c) AND d", "SELECT * FROM t WHERE a NOT BETWEEN b = ANY (c) AND d",
               "SELECT * FROM t WHERE a BETWEEN b OPERATOR(pg_catalog.=) ANY (c) AND d",
               "SELECT * FROM t WHERE a BETWEEN b LIKE ANY (c) AND d", "SELECT * FROM t WHERE a BETWEEN -b = ANY (c) AND d",
               "SELECT POSITION(a = ANY (b) IN c) FROM t", "SELECT POSITION(a IN b = ANY (c)) FROM t",
               "CREATE TABLE t (a boolean DEFAULT b = ANY (c))"},
              {"SELECT * FROM t WHERE a BETWEEN (b = ANY (c)) AND d", "SELECT * FROM t WHERE a BETWEEN b AND c = ANY (d)",
               "SELECT * FROM t WHERE a BETWEEN f(b = ANY (c)) AND d", "SELECT * FROM t WHERE a BETWEEN b[c = ANY (d)] AND e",
               "SELECT POSITION((a = ANY (b)) IN c) FROM t"});
}

// A grammar rule that ends in an operand does not chain with the operators of
// its own precedence level: BETWEEN and the LIKE family with BETWEEN, IN and
// LIKE; IS [NOT] DISTINCT FROM with IS. The rules that end in a keyword or a
// parenthesis (IS NULL, IS UNKNOWN, IN (...)) chain.
TEST(Pg19Grammar, PredicatesThatEndInAnOperandDoNotChain) {
    expect_pg({"SELECT 1 BETWEEN 1 AND 2 BETWEEN 3 AND 4", "SELECT 1 BETWEEN 1 AND 2 IN (true)", "SELECT 1 BETWEEN 1 AND 2 LIKE 'a'",
               "SELECT 1 BETWEEN 1 AND 2 NOT IN (true)", "SELECT 1 BETWEEN 1 AND 2 SIMILAR TO 'a'",
               "SELECT 1 BETWEEN 1 AND 2 ILIKE 'a'", "SELECT 1 BETWEEN 1 AND 2 NOT BETWEEN 3 AND 4",
               "SELECT 1 BETWEEN 1 AND 2 NOT LIKE 'a'", "SELECT 1 NOT BETWEEN 0 AND 2 BETWEEN false AND true",
               "SELECT 1 NOT BETWEEN 0 AND 2 IN (true)", "SELECT 1 BETWEEN 1 AND x LIKE y", "SELECT 1 BETWEEN 1 AND x IN (1)",
               "SELECT 'a' LIKE 'b' LIKE 'c'", "SELECT 'a' LIKE 'b' IN (true)", "SELECT 'a' LIKE 'b' BETWEEN false AND true",
               "SELECT x IS DISTINCT FROM y IS NULL FROM t", "SELECT x IS DISTINCT FROM y IS DISTINCT FROM z FROM t",
               "SELECT x IS NOT DISTINCT FROM y ISNULL FROM t"},
              {"SELECT 1 IN (1) BETWEEN false AND true", "SELECT 1 IN (1) LIKE 'a'", "SELECT 1 IN (1) IN (true)",
               "SELECT 1 BETWEEN 0 AND 2 = true", "SELECT true = 1 BETWEEN 0 AND 2",
               "SELECT 1 BETWEEN 0 AND 2 IS NOT DISTINCT FROM true", "SELECT 1 BETWEEN 1 AND 2 IS NULL",
               "SELECT 1 BETWEEN 1 AND 2 ISNULL", "SELECT x IS NULL IS NULL FROM t", "SELECT x IS NULL IS NOT NULL FROM t",
               "SELECT x ISNULL ISNULL FROM t", "SELECT x IS NULL IS DISTINCT FROM y FROM t",
               "SELECT x IS DISTINCT FROM y = z FROM t", "SELECT x = y IS DISTINCT FROM z FROM t",
               "SELECT x IS JSON IS NULL FROM t", "SELECT NOT x IS UNKNOWN IS UNKNOWN FROM t",
               "SELECT (x IS DISTINCT FROM y) IS NULL FROM t", "SELECT (1 BETWEEN 1 AND 2) IN (true)"});
}

// NOT over BETWEEN, IN or LIKE is printed in the infix form, `c NOT BETWEEN d
// AND e`, where the predicate is a whole operand: at the top of an expression
// and after AND, OR, a comparison or IS [NOT] DISTINCT FROM. As the operand of
// anything tighter (arithmetic, LIKE, a bound of BETWEEN, a sign) it keeps
// the prefix form: the infix one is a syntax error there
// (`a BETWEEN b AND c NOT BETWEEN d AND e`) or another expression
// (`a + c NOT BETWEEN d AND e` is `(a + c) NOT BETWEEN d AND e`).
TEST(Pg19Grammar, NotOverAPredicateKeepsThePrefixFormAsAnOperand) {
    expect_pg({"SELECT a BETWEEN b AND c NOT BETWEEN d AND e FROM t",
               "SELECT a BETWEEN SYMMETRIC b AND c NOT BETWEEN SYMMETRIC d AND e FROM t",
               "SELECT a LIKE c NOT BETWEEN d AND e FROM t", "SELECT a BETWEEN NOT b IN (1) AND c FROM t"},
              {"SELECT a + c NOT BETWEEN d AND e FROM t", "SELECT a = c NOT BETWEEN d AND e FROM t",
               "SELECT a AND c NOT BETWEEN d AND e FROM t", "SELECT a OR c NOT LIKE 'x' FROM t", "SELECT a < c NOT IN (1) FROM t",
               "SELECT a <> c NOT BETWEEN SYMMETRIC d AND e FROM t", "SELECT a IS DISTINCT FROM c NOT IN (1) FROM t",
               "SELECT a IS NOT DISTINCT FROM c NOT BETWEEN d AND e FROM t", "SELECT c NOT BETWEEN d AND e FROM t",
               "SELECT NOT c NOT BETWEEN d AND e FROM t", "SELECT f(c NOT BETWEEN d AND e) FROM t",
               "SELECT a + (c NOT BETWEEN d AND e) FROM t"});
    // Printed as written.
    for (const char* sql : {"SELECT a BETWEEN SYMMETRIC b AND NOT c BETWEEN SYMMETRIC d AND e FROM t",
                            "SELECT a BETWEEN b AND NOT c BETWEEN d AND e FROM t",
                            "SELECT a NOT BETWEEN b AND NOT c NOT BETWEEN d AND e FROM t",
                            "SELECT a BETWEEN b AND NOT c IN (1) FROM t", "SELECT a BETWEEN b AND NOT c LIKE 'x' FROM t",
                            "SELECT a + NOT c BETWEEN d AND e FROM t", "SELECT a * NOT c BETWEEN SYMMETRIC d AND e + 1 FROM t",
                            "SELECT a + NOT c IN (1, 2) FROM t", "SELECT a + NOT c LIKE 'x' FROM t",
                            "SELECT a + NOT c ILIKE 'x' FROM t", "SELECT a + NOT c SIMILAR TO 'x' FROM t",
                            "SELECT a || NOT c LIKE 'x' FROM t", "SELECT a @> NOT c IN (1) FROM t",
                            "SELECT a OPERATOR(pg_catalog.=) NOT c IN (1) FROM t", "SELECT a LIKE NOT c IN (1) FROM t",
                            "SELECT a LIKE NOT c BETWEEN d AND e FROM t", "SELECT a NOT LIKE NOT c BETWEEN d AND e FROM t",
                            "SELECT a NOT ILIKE NOT c IN (1) FROM t", "SELECT a SIMILAR TO NOT c IN (1) FROM t",
                            "SELECT a ILIKE b ESCAPE NOT c IN (1) FROM t", "SELECT a AT TIME ZONE NOT c IN (1) FROM t",
                            "SELECT - NOT c BETWEEN d AND e FROM t", "SELECT NOT a + NOT c BETWEEN d AND e FROM t",
                            "SELECT a + NOT c IS NULL FROM t", "SELECT a + NOT c FROM t",
                            "SELECT a + c NOT BETWEEN d AND e FROM t"}) {
        round_trip(sql, StmtType::SELECT);
        EXPECT_EQ(emit(sql), sql);
    }
    EXPECT_NE(digests("SELECT a + NOT c BETWEEN d AND e FROM t").ast, digests("SELECT a + c NOT BETWEEN d AND e FROM t").ast);
    // Where the predicate is a whole operand, the infix form.
    const char* const infix[][2] = {
        {"SELECT NOT c BETWEEN d AND e FROM t", "SELECT c NOT BETWEEN d AND e FROM t"},
        {"SELECT NOT NOT c BETWEEN d AND e FROM t", "SELECT NOT c NOT BETWEEN d AND e FROM t"},
        {"SELECT a AND NOT c BETWEEN d AND e FROM t", "SELECT a AND c NOT BETWEEN d AND e FROM t"},
        {"SELECT a OR NOT c LIKE 'x' FROM t", "SELECT a OR c NOT LIKE 'x' FROM t"},
        {"SELECT a = NOT c BETWEEN d AND e FROM t", "SELECT a = c NOT BETWEEN d AND e FROM t"},
        {"SELECT a < NOT c IN (1) FROM t", "SELECT a < c NOT IN (1) FROM t"},
        {"SELECT a <> NOT c BETWEEN SYMMETRIC d AND e FROM t", "SELECT a <> c NOT BETWEEN SYMMETRIC d AND e FROM t"},
        {"SELECT a IS DISTINCT FROM NOT c IN (1) FROM t", "SELECT a IS DISTINCT FROM c NOT IN (1) FROM t"},
        {"SELECT a IS NOT DISTINCT FROM NOT c BETWEEN d AND e FROM t", "SELECT a IS NOT DISTINCT FROM c NOT BETWEEN d AND e FROM t"},
        {"SELECT f(NOT c BETWEEN d AND e) FROM t", "SELECT f(c NOT BETWEEN d AND e) FROM t"},
        {"SELECT a + (NOT c BETWEEN d AND e) FROM t", "SELECT a + (c NOT BETWEEN d AND e) FROM t"},
    };
    for (const auto& pair : infix) {
        round_trip(pair[0], StmtType::SELECT);
        EXPECT_EQ(emit(pair[0]), pair[1]);
        EXPECT_EQ(emit(pair[1]), pair[1]);
        EXPECT_EQ(digests(pair[0]).ast, digests(pair[1]).ast);
    }
}

// WHERE CURRENT OF belongs to UPDATE and DELETE; the WHERE clauses of ON
// CONFLICT take a condition. A column named current is a condition anywhere.
TEST(Pg19Grammar, WhereCurrentOf) {
    expect_pg({"INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = 1 WHERE CURRENT OF c",
               "INSERT INTO t VALUES (1) ON CONFLICT (a) WHERE CURRENT OF c DO NOTHING",
               "UPDATE t SET a = 1 WHERE CURRENT OF", "UPDATE t SET a = 1 WHERE CURRENT c", "SELECT * FROM t WHERE CURRENT OF c"},
              {"UPDATE t SET a = 1 WHERE CURRENT OF c", "DELETE FROM t WHERE CURRENT OF c", "UPDATE t SET a = 1 WHERE current = 1",
               "DELETE FROM t WHERE current", "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = 1 WHERE current = 1"});
    EXPECT_EQ(emit("UPDATE t SET a = 1 WHERE CURRENT OF c"), "UPDATE t SET a = 1 WHERE CURRENT OF c");
    EXPECT_EQ(emit("DELETE FROM t WHERE current"), "DELETE FROM t WHERE current");
}

// SUBSTRING(a, b) is a production of its own, like COALESCE: no FILTER, OVER
// or null treatment. Schema-qualified or quoted, it is an ordinary function.
TEST(Pg19Grammar, SubstringTakesNoCallClauses) {
    expect_pg({"SELECT substring(a, 1) OVER () FROM t", "SELECT substring(a, 1) FILTER (WHERE true) FROM t",
               "SELECT substring(a FROM 1) OVER () FROM t", "SELECT coalesce(a, 1) OVER () FROM t",
               "SELECT coalesce(a, 1) FILTER (WHERE true) FROM t"},
              {"SELECT substring(a, 1) FROM t", "SELECT substring(a, 1) || 'x' AS s FROM t",
               "SELECT pg_catalog.substring(a, 1) OVER () FROM t"});
}

// CREATE FUNCTION and CREATE PROCEDURE read SET and RESET with the rule of
// ALTER FUNCTION.
TEST(Pg19Grammar, FunctionSettingClauses) {
    expect_pg({"CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path TO select AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = 1 + 2 AS 'select 1'"},
              {"CREATE FUNCTION f() RETURNS int LANGUAGE sql SET TIME ZONE 'UTC' AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET XML OPTION DOCUMENT AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql RESET search_path AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql RESET ALL AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path FROM CURRENT AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = a, b AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET work_mem = 1 SET search_path = 'x' AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET a.b TO on AS 'select 1'",
               "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET SESSION AUTHORIZATION DEFAULT AS 'select 1'"});
}

// ---- Unchanged language, digests, consumers ----------------------------------

// The 19 grammar rewrote these rules (shared option lists, one node for
// CLUSTER and REPACK, FETCH, constraint triggers) without changing what they
// accept.
TEST(Pg19Grammar, RewrittenRulesAcceptWhatTheyDid) {
    expect_pg({"CLUSTER ()", "CLUSTER (VERBOSE) VERBOSE", "CLUSTER VERBOSE (VERBOSE)", "CLUSTER t (a)", "CLUSTER t USING INDEX i",
               "CLUSTER USING INDEX", "CLUSTER (VERBOSE) i ON t", "ANALYZE (VERBOSE) VERBOSE t", "ANALYZE VERBOSE (VERBOSE) t",
               "ANALYZE ()", "REINDEX () TABLE t", "REINDEX VERBOSE TABLE t", "FETCH 1 1 c",
               "CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t NOT VALID FOR EACH ROW EXECUTE FUNCTION f()",
               "CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t NO INHERIT FOR EACH ROW EXECUTE FUNCTION f()",
               "CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t NOT ENFORCED FOR EACH ROW EXECUTE FUNCTION f()"},
              {"CLUSTER", "CLUSTER VERBOSE", "CLUSTER (VERBOSE)", "CLUSTER (VERBOSE) t", "CLUSTER (VERBOSE) t USING i",
               "CLUSTER VERBOSE t", "CLUSTER VERBOSE t USING i", "CLUSTER t USING i", "CLUSTER i ON t", "CLUSTER VERBOSE i ON t",
               "ANALYZE", "ANALYZE VERBOSE", "ANALYZE (VERBOSE)", "ANALYZE (VERBOSE) t", "ANALYZE VERBOSE t (a, b), u",
               "ANALYZE (VERBOSE, SKIP_LOCKED) t (a)", "ANALYSE (VERBOSE) t", "REINDEX (VERBOSE) TABLE t", "REINDEX TABLE t",
               "VACUUM (VERBOSE) t", "VACUUM FULL VERBOSE t", "FETCH 1 FROM c", "FETCH -1 c", "FETCH +1 IN c",
               "FETCH FORWARD 1 c", "FETCH c", "FETCH FROM c",
               "CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION f()",
               "SELECT xmlforest(a AS b, c) FROM t", "SELECT xmlelement(name e, xmlattributes(a AS b, c)) FROM t",
               "SELECT x IS JSON, x IS NOT JSON OBJECT, x IS JSON ARRAY WITH UNIQUE KEYS FROM t",
               "EXPLAIN (ANALYZE, IO) SELECT 1", "GRANT SELECT ON t TO r GRANTED BY g",
               "CREATE AGGREGATE a (int) (sfunc = f, stype = int, support = s)", "ALTER TABLE t ALTER CONSTRAINT c NOT ENFORCED"});
    // CLUSTER and REPACK are one parse node in the server; here two statement types.
    EXPECT_EQ(parse19("CLUSTER t USING i").type, StmtType::CLUSTER);
    EXPECT_EQ(parse19("REPACK t USING INDEX i").type, StmtType::REPACK);
}

// standard_conforming_strings is always on in a 19 server. The setting is
// still valid syntax (the server refuses the value when it runs the
// statement), and the parser's switch remains for clients of older servers.
TEST(Pg19Grammar, StandardConformingStrings) {
    expect_pg({"SELECT 'a\\'b'"},
              {"SET standard_conforming_strings = off", "SET standard_conforming_strings = on",
               "SET escape_string_warning = off", "SELECT 'a\\'", "SELECT 'a\\\\b'", "SELECT E'a\\'b'", "SELECT U&'d\\0061t'"});
    ParserConfig config;
    EXPECT_TRUE(config.pg_standard_conforming_strings);
    config.pg_standard_conforming_strings = false;
    Parser<Dialect::PostgreSQL> older(config);
    const std::string escaped("SELECT 'a\\'b'");  // one string, for a server before 19 with the setting off
    EXPECT_TRUE(older.parse(escaped.data(), escaped.size()).ok());
}

// The AST digest prints the new clauses in capitals and replaces their
// literal operands; the token digest replaces the same literals and, as for
// every PostgreSQL keyword that is not a token of its own, keeps the spelling
// of the words.
TEST(Pg19Grammar, Digests) {
    Digests d = digests("SELECT lag(x, 2) ignore nulls OVER (ORDER BY y) FROM t WHERE a = 5");
    EXPECT_EQ(d.ast, "SELECT lag(x, ?) IGNORE NULLS OVER (ORDER BY y) FROM t WHERE a = ?");
    EXPECT_EQ(d.tokens, "SELECT LAG (x, ?) ignore nulls OVER (ORDER BY y) FROM t WHERE a = ?");
    EXPECT_EQ(digests("SELECT lag(x, 3) IGNORE NULLS OVER (ORDER BY y) FROM t WHERE a = 7").ast, d.ast);
    EXPECT_NE(digests("SELECT lag(x, 2) RESPECT NULLS OVER (ORDER BY y) FROM t WHERE a = 5").ast, d.ast);
    EXPECT_NE(digests("SELECT lag(x, 2) OVER (ORDER BY y) FROM t WHERE a = 5").ast, d.ast);

    d = digests("INSERT INTO t (a, b) VALUES (1, 'x') ON CONFLICT (a) DO SELECT FOR UPDATE WHERE t.b = 'y' RETURNING a");
    EXPECT_EQ(d.ast, "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT (a) DO SELECT FOR UPDATE WHERE t.b = ? RETURNING a");
    EXPECT_EQ(d.tokens, d.ast);
    EXPECT_NE(digests("INSERT INTO t (a, b) VALUES (1, 'x') ON CONFLICT (a) DO SELECT WHERE t.b = 'y' RETURNING a").ast, d.ast);
    EXPECT_NE(digests("INSERT INTO t (a, b) VALUES (1, 'x') ON CONFLICT (a) DO NOTHING RETURNING a").ast, d.ast);

    d = digests("SELECT * FROM t WHERE a between symmetric 10 AND 1");
    EXPECT_EQ(d.ast, "SELECT * FROM t WHERE a BETWEEN SYMMETRIC ? AND ?");
    EXPECT_EQ(d.tokens, "SELECT * FROM t WHERE a BETWEEN symmetric ? AND ?");
    // A symmetric range is another statement than a plain one.
    EXPECT_NE(digests("SELECT * FROM t WHERE a BETWEEN 10 AND 1").ast, d.ast);
    EXPECT_EQ(digests("SELECT * FROM t WHERE a NOT BETWEEN ASYMMETRIC 1 AND 10").ast,
              "SELECT * FROM t WHERE a NOT BETWEEN ASYMMETRIC ? AND ?");

    d = digests("SELECT * FROM t WHERE b is not unknown AND x = 3");
    EXPECT_EQ(d.ast, "SELECT * FROM t WHERE b IS NOT UNKNOWN AND x = ?");
    EXPECT_EQ(d.tokens, "SELECT * FROM t WHERE b IS NOT unknown AND x = ?");
    EXPECT_EQ(digests("SELECT * FROM t WHERE s IS nfc NORMALIZED AND x = 'a'").ast,
              "SELECT * FROM t WHERE s IS NFC NORMALIZED AND x = ?");
    EXPECT_EQ(digests("SELECT x IS DOCUMENT FROM t WHERE y = 1").ast, "SELECT x IS DOCUMENT FROM t WHERE y = ?");

    // NULL is a keyword of the statement, not a value to replace.
    d = digests("SET search_path TO NULL");
    EXPECT_EQ(d.ast, "SET search_path = NULL");
    EXPECT_EQ(d.tokens, "SET search_path TO NULL");
    EXPECT_NE(digests("SET search_path TO 'a'").ast, d.ast);
    EXPECT_EQ(digests("SET XML OPTION DOCUMENT").ast, "SET XML OPTION DOCUMENT");
    EXPECT_EQ(digests("SET LOCAL TIME ZONE -8").ast, "SET LOCAL TIME ZONE -?");
    EXPECT_EQ(digests("SET TIME ZONE 'UTC'").ast, "SET TIME ZONE ?");
    EXPECT_EQ(digests("SET TIME ZONE 'UTC'").tokens, "SET TIME ZONE ?");
    EXPECT_EQ(digests("SET TIME ZONE INTERVAL '-08:00' HOUR TO MINUTE").ast, "SET TIME ZONE INTERVAL ? HOUR TO MINUTE");

    // Statements that differ in the LSN or in an option value share a digest.
    d = digests("WAIT FOR LSN '0/3000000' WITH (TIMEOUT '1s', NO_THROW)");
    EXPECT_EQ(d.ast, "WAIT FOR LSN ? WITH (TIMEOUT ?, NO_THROW)");
    EXPECT_EQ(d.tokens, d.ast);
    EXPECT_EQ(digests("WAIT FOR LSN '0/4000000' WITH (TIMEOUT '2s', NO_THROW)").ast, d.ast);
    EXPECT_EQ(digests("CHECKPOINT (MODE FAST, FLUSH_UNLOGGED true)").ast, "CHECKPOINT (MODE FAST, FLUSH_UNLOGGED true)");
    EXPECT_EQ(digests("COPY t TO STDOUT (FORMAT json, FORCE_ARRAY true)").ast,
              "COPY t TO STDOUT WITH (FORMAT json, FORCE_ARRAY true)");
    EXPECT_EQ(digests("CREATE PUBLICATION p FOR TABLE t WHERE (a > 5), TABLES IN SCHEMA s WITH (publish = 'insert')").ast,
              "CREATE PUBLICATION p FOR TABLE t WHERE (a > ?), TABLES IN SCHEMA s WITH (publish = ?)");
    EXPECT_EQ(digests("ALTER SYSTEM SET work_mem = 8192").ast, "ALTER SYSTEM SET work_mem = ?");
    EXPECT_EQ(digests("ALTER SYSTEM SET search_path TO NULL").ast, "ALTER SYSTEM SET search_path TO NULL");
}

// The local engine has no operator for the new clauses and predicates, and
// the parameterizer does not bind inside them: both refuse the statement
// instead of treating it as the plain form.
TEST(Pg19Grammar, EngineAndParameterizerRefuseTheNewNodes) {
    for (const char* sql : {
            "SELECT lag(x) IGNORE NULLS OVER (ORDER BY y) FROM t", "SELECT f(x) RESPECT NULLS FROM t",
            "SELECT * FROM t WHERE a BETWEEN SYMMETRIC 10 AND 1", "SELECT * FROM t WHERE a NOT BETWEEN ASYMMETRIC 1 AND 10",
            "SELECT * FROM t WHERE b IS UNKNOWN", "SELECT * FROM t WHERE s IS NFC NORMALIZED",
            "SELECT x IS DOCUMENT FROM t"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::PostgreSQL> parser;
        const ParseResult r = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(r.ok() && r.full_input);
        EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::PostgreSQL>::supports_query_features(r.ast));
        Arena copied;
        EXPECT_NE(parameterize_ast<Dialect::PostgreSQL>(r, copied).error, AstError::None);
    }
    // The plain forms next to them are still supported.
    Parser<Dialect::PostgreSQL> parser;
    const std::string plain = "SELECT * FROM t WHERE a BETWEEN 1 AND 10 AND b IS NULL";
    const ParseResult p = parser.parse(plain.data(), plain.size());
    ASSERT_TRUE(p.ok() && p.full_input);
    EXPECT_TRUE(sql_engine::PlanBuilder<Dialect::PostgreSQL>::supports_query_features(p.ast));
    for (const char* sql : {"REPACK t", "WAIT FOR LSN '0/1'", "CHECKPOINT (MODE FAST)"}) {
        SCOPED_TRACE(sql);
        const ParseResult r = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(r.ok() && r.full_input);
        EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::PostgreSQL>::supports_query_features(r.ast));
        Arena copied;
        EXPECT_EQ(parameterize_ast<Dialect::PostgreSQL>(r, copied).error, AstError::UnsupportedRoot);
    }
}

// The MySQL dialect is unchanged: its own IGNORE and the words that are
// PostgreSQL 19 keywords keep their MySQL meaning.
TEST(Pg19Grammar, MySQLDialectIsUnchanged) {
    for (const char* sql : {"SELECT 1 wait", "SELECT a repack, b lsn FROM t", "INSERT IGNORE INTO t VALUES (1)",
                            "SELECT respect FROM t", "SELECT * FROM t WHERE a BETWEEN 1 AND 2"}) {
        Parser<Dialect::MySQL> parser;
        const ParseResult r = parser.parse(sql, std::strlen(sql));
        EXPECT_TRUE(r.ok() && r.full_input) << sql;
    }
    for (const char* sql : {"REPACK t", "WAIT FOR LSN '0/1'", "SELECT * FROM t WHERE a BETWEEN SYMMETRIC 1 AND 2",
                            "SELECT a IS UNKNOWN FROM t"}) {
        Parser<Dialect::MySQL> parser;
        const ParseResult r = parser.parse(sql, std::strlen(sql));
        EXPECT_FALSE(r.ok() && r.full_input && r.stmt_type != StmtType::UNKNOWN) << sql;
    }
}

// The emitter is shared with MySQL, whose parser here reads a comparison
// before BETWEEN: there the prefix form is kept after a comparison too, and
// the infix form only at the top of an expression and after AND, OR and XOR.
TEST(Pg19Grammar, MySQLNotOverAPredicateKeepsThePrefixFormAsAnOperand) {
    const auto my_emit = [](const std::string& sql) -> std::string {
        Parser<Dialect::MySQL> parser;
        const ParseResult r = parser.parse(sql.data(), sql.size());
        if (!r.ok() || !r.full_input || !r.ast) return "<rejected>";
        Emitter<Dialect::MySQL> emitter(parser.arena());
        emitter.emit(r.ast);
        const StringRef text = emitter.result();
        return std::string(text.ptr, text.len);
    };
    for (const char* sql : {"SELECT a + NOT c BETWEEN d AND e FROM t", "SELECT a BETWEEN b AND NOT c BETWEEN d AND e FROM t",
                            "SELECT a LIKE NOT b IN (1) FROM t", "SELECT a LIKE b ESCAPE NOT c IN (1) FROM t",
                            "SELECT a = NOT c BETWEEN d AND e FROM t", "SELECT a <=> NOT c IN (1) FROM t",
                            "SELECT a + NOT c LIKE 'x' FROM t", "SELECT a + NOT c REGEXP 'x' FROM t",
                            "SELECT a DIV NOT c IN (1) FROM t", "SELECT a REGEXP NOT c IN (1) FROM t",
                            "SELECT a + c NOT BETWEEN d AND e FROM t", "SELECT a = c NOT BETWEEN d AND e FROM t",
                            "SELECT c NOT BETWEEN d AND e FROM t", "SELECT a AND c NOT IN (1) FROM t"}) {
        EXPECT_EQ(my_emit(sql), sql);
    }
    const char* const infix[][2] = {
        {"SELECT NOT c BETWEEN d AND e FROM t", "SELECT c NOT BETWEEN d AND e FROM t"},
        {"SELECT a AND NOT c BETWEEN d AND e FROM t", "SELECT a AND c NOT BETWEEN d AND e FROM t"},
        {"SELECT a OR NOT c LIKE 'x' FROM t", "SELECT a OR c NOT LIKE 'x' FROM t"},
        {"SELECT a XOR NOT c IN (1) FROM t", "SELECT a XOR c NOT IN (1) FROM t"},
        {"SELECT a FROM t WHERE NOT c REGEXP 'x'", "SELECT a FROM t WHERE c NOT REGEXP 'x'"},
        {"SELECT IF(NOT c IN (1), 1, 2) FROM t", "SELECT IF(c NOT IN (1), 1, 2) FROM t"},
    };
    for (const auto& pair : infix) {
        EXPECT_EQ(my_emit(pair[0]), pair[1]);
        EXPECT_EQ(my_emit(pair[1]), pair[1]);
    }
}
