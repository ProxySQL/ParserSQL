#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/emitter.h"
#include "sql_parser/parameterize.h"
#include "sql_engine/plan_builder.h"
#include <cstring>
#include <string>

using namespace sql_parser;

namespace {
std::string emit_mysql(const AstNode* ast, Arena& arena) {
    Emitter<Dialect::MySQL> emitter(arena);
    emitter.emit(ast);
    auto text = emitter.result();
    return std::string(text.ptr, text.len);
}
void check_query(const char* sql, bool parameterizable = false) {
    SCOPED_TRACE(sql);
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
    ASSERT_NE(result.ast, nullptr);
    EXPECT_EQ(emit_mysql(result.ast, parser.arena()), sql);
    EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::MySQL>::supports_query_features(result.ast));
    EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::MySQL>::supports_dml_features(result.ast));
    Arena destination;
    if (!parameterizable) EXPECT_FALSE(parameterize_ast<Dialect::MySQL>(result, destination).ok());
    std::string output = emit_mysql(result.ast, parser.arena());
    Parser<Dialect::MySQL> again;
    auto reparsed = again.parse(output.data(), output.size());
    ASSERT_TRUE(reparsed.ok());
    ASSERT_TRUE(reparsed.full_input);
    EXPECT_EQ(emit_mysql(reparsed.ast, again.arena()), output);
}
void check_rejected(const char* sql) {
    SCOPED_TRACE(sql);
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    EXPECT_FALSE(result.ok() && result.full_input);
}
}

TEST(MySQLTables, PreservePartitionSelectionAndClauseOrder) {
    for (const char* sql : {
         "SELECT * FROM pt PARTITION (p0)",
         "SELECT a.id FROM db.pt PARTITION (`p0`, p1) AS a WHERE a.id = 1",
         "SELECT * FROM pt PARTITION (p0) JOIN u AS b ON pt.id = b.id",
         "UPDATE pt PARTITION (p0) AS a SET a.n = 2 WHERE a.id = 1",
         "DELETE FROM pt PARTITION (p0) WHERE id = 1",
         "DELETE FROM pt AS a PARTITION (p0) WHERE a.id = 1",
         "DELETE a FROM pt PARTITION (p0) AS a JOIN u ON a.id = u.id"}) check_query(sql);
}

TEST(MySQLTables, PreserveIndexHintKindsScopesAndEmptyUse) {
    for (const char* sql : {
         "SELECT * FROM t USE INDEX ()",
         "SELECT * FROM t FORCE INDEX (idx) WHERE id = 1",
         "SELECT a.id FROM t AS a IGNORE KEY FOR JOIN (idx, PRIMARY)",
         "SELECT * FROM t USE INDEX FOR ORDER BY (idx) IGNORE INDEX FOR GROUP BY (PRIMARY)",
         "SELECT * FROM pt PARTITION (p0) AS a FORCE KEY FOR ORDER BY (idx)",
         "UPDATE t AS a USE INDEX (idx) SET a.n = 2 WHERE a.id = 1",
         "DELETE a FROM t AS a FORCE INDEX (idx) JOIN u ON a.id = u.id"}) check_query(sql);
}

TEST(MySQLTables, RejectMalformedTableModifiers) {
    for (const char* sql : {
         "SELECT * FROM pt PARTITION ()", "SELECT * FROM pt PARTITION (p0,)",
         "SELECT * FROM pt PARTITION (1)", "SELECT * FROM pt PARTITION ('p0')",
         "SELECT * FROM pt PARTITION (p0", "SELECT * FROM pt AS a PARTITION (p0)",
         "SELECT * FROM pt PARTITION (p0) PARTITION (p1)",
         "SELECT * FROM t FORCE INDEX ()", "SELECT * FROM t IGNORE KEY ()",
         "SELECT * FROM t USE INDEX (idx,)", "SELECT * FROM t USE INDEX (1)",
         "SELECT * FROM t USE INDEX ('idx')", "SELECT * FROM t FORCE INDEX idx",
         "SELECT * FROM t USE INDEX FOR ORDER (idx)",
         "SELECT * FROM t USE INDEX FOR WHERE (idx)",
         "SELECT * FROM t FORCE BOGUS (idx)",
         "SELECT * FROM t USE INDEX (idx) AS a",
         "DELETE FROM pt PARTITION (p0) USING pt",
         "DELETE FROM t USE INDEX (idx)"}) check_rejected(sql);
}

TEST(MySQLTables, ParseLateralDerivedQueriesAndColumnAliases) {
    for (const char* sql : {
         "SELECT * FROM t, LATERAL (SELECT t.id) AS d",
         "SELECT d.n FROM t JOIN LATERAL (SELECT t.n + 1 AS n) AS d ON d.n > 0",
         "SELECT * FROM LATERAL (SELECT 1 AS x UNION ALL SELECT 2) AS d",
         "SELECT * FROM LATERAL (SELECT 1, 2) AS d(x, `y`)",
         "SELECT * FROM (SELECT 1, 2) AS d(x, y)"}) check_query(sql, true);
}

TEST(MySQLTables, LateralRequiresCompleteQueryAndAlias) {
    for (const char* sql : {
         "SELECT * FROM LATERAL t", "SELECT * FROM LATERAL f(1) AS d",
         "SELECT * FROM LATERAL (t) AS d", "SELECT * FROM LATERAL (SELECT 1)",
         "SELECT * FROM LATERAL (SELECT 1 AS d", "SELECT * FROM LATERAL (SELECT) AS d",
         "SELECT * FROM LATERAL (SELECT 1 +) AS d",
         "SELECT * FROM LATERAL (SELECT 1 UNION ALL) AS d",
         "SELECT * FROM LATERAL (SELECT 1) AS d()",
         "SELECT * FROM LATERAL (SELECT 1) AS d(x,)",
         "SELECT * FROM LATERAL (SELECT 1) AS d(1)",
         "SELECT * FROM LATERAL (SELECT 1) AS d USE INDEX (idx)"}) check_rejected(sql);
}

TEST(MySQLTables, DerivedAliasesRequireNamesAndSourceQueriesStayComplete) {
    for (const char* sql : {
         "SELECT * FROM LATERAL (SELECT 1) 123",
         "SELECT * FROM LATERAL (SELECT 1) AS 123",
         "SELECT * FROM LATERAL (SELECT 1) 'd'",
         "SELECT * FROM LATERAL (SELECT 1) AS 'd'",
         "SELECT * FROM LATERAL (SELECT 1 FROM WHERE) AS d",
         "SELECT * FROM LATERAL (SELECT 1 WHERE) AS d",
         "SELECT * FROM LATERAL (SELECT 1 ORDER BY) AS d",
         "SELECT * FROM LATERAL (SELECT 1 LIMIT) AS d"}) check_rejected(sql);
}

TEST(MySQLTables, DelimitedNamesDoNotBecomeSyntaxAndUseMayHaveNoIndexes) {
    for (const char* sql : {
         "SELECT * FROM pt PARTITION (`p0`) AS `force` USE KEY FOR JOIN ()",
         "SELECT * FROM t AS `use` FORCE INDEX (`idx`)",
         "SELECT * FROM LATERAL ((SELECT 1 AS x)) AS `lateral`(`x`)"}) check_query(sql, true);
}

TEST(MySQLTables, ReservedNamesRequireDelimitersExceptPrimaryIndex) {
    for (const char* word : {"PRIMARY", "LATERAL", "WINDOW", "SYSTEM", "CUME_DIST", "ROW_NUMBER", "SQLSTATE"}) {
        for (const char* prefix : {"SELECT * FROM t PARTITION (", "SELECT * FROM LATERAL (SELECT 1) AS d("}) {
            check_rejected((std::string(prefix) + word + ")").c_str());
            check_query((std::string(prefix) + "`" + word + "`)").c_str(), true);
        }
        check_rejected((std::string("SELECT * FROM LATERAL (SELECT 1) AS ") + word).c_str());
        if (std::string(word) != "PRIMARY")
            check_rejected((std::string("SELECT * FROM t FORCE INDEX (") + word + ")").c_str());
    }
}

TEST(MySQLTables, DerivedQueriesPreserveLockingAndRequireCompleteClauses) {
    for (const char* sql : {
         "SELECT * FROM LATERAL (SELECT 1 FOR UPDATE NOWAIT) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR SHARE SKIP LOCKED) AS d",
         "SELECT * FROM LATERAL (SELECT * FROM t FOR UPDATE OF t NOWAIT) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR SHARE OF db.t, t.*, db.t.* SKIP LOCKED) AS d"})
        check_query(sql, true);
    for (const char* sql : {
         "SELECT (SELECT 1 FOR UPDATE NOWAIT)",
         "SELECT (SELECT 1 FOR SHARE SKIP LOCKED)"}) {
        Parser<Dialect::MySQL> parser;
        auto result = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(result.ok());
        ASSERT_TRUE(result.full_input);
        EXPECT_EQ(emit_mysql(result.ast, parser.arena()), sql);
    }
    for (const char* sql : {
         "SELECT * FROM LATERAL (SELECT 1 GROUP 1) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR garbage) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR UPDATE SKIP) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR UPDATE OF) AS d",
         "SELECT * FROM LATERAL (SELECT 1 FOR UPDATE OF t,) AS d"}) check_rejected(sql);
}

namespace {
std::string text(StringRef value) { return std::string(value.ptr, value.len); }

const AstNode* from_clause(const ParseResult& result) {
    for (const AstNode* child = result.ast ? result.ast->first_child : nullptr; child; child = child->next_sibling)
        if (child->type == NodeType::NODE_FROM_CLAUSE) return child;
    return nullptr;
}

// Parses, emits, and checks the emitted form is `expected` and is stable.
void check_nested(const char* sql, const char* expected) {
    SCOPED_TRACE(sql);
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
    const std::string output = emit_mysql(result.ast, parser.arena());
    EXPECT_EQ(output, expected);
    EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::MySQL>::supports_query_features(result.ast));
    Arena destination;
    EXPECT_FALSE(parameterize_ast<Dialect::MySQL>(result, destination).ok());
    Parser<Dialect::MySQL> again;
    auto reparsed = again.parse(output.data(), output.size());
    ASSERT_TRUE(reparsed.ok());
    ASSERT_TRUE(reparsed.full_input);
    EXPECT_EQ(emit_mysql(reparsed.ast, again.arena()), output);
}
}

// Every statement here is accepted by MySQL 8.4.11 and gives the same rows
// from the emitted form; every rejected one is a MySQL syntax error.
TEST(MySQLTables, ParenthesizedTableGroupsKeepTheirJoins) {
    for (const char* sql : {
         "SELECT accounts.col FROM accounts JOIN (items AS m1 JOIN items AS m2)",
         "SELECT accounts.col FROM accounts JOIN (accounts AS u1 JOIN items)",
         "SELECT * FROM (a, b) JOIN c ON a.id = c.id",
         "SELECT * FROM a LEFT JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id",
         "SELECT * FROM ((a JOIN b ON a.id = b.id) JOIN c ON a.id = c.id)",
         "SELECT * FROM (a, (b, c))",
         "SELECT * FROM (a JOIN b ON a.id = b.id), c",
         "SELECT * FROM (a JOIN b ON a.id = b.id) RIGHT JOIN c ON a.n = c.n",
         "SELECT * FROM a NATURAL JOIN (b JOIN c ON b.id = c.id)",
         "SELECT * FROM a STRAIGHT_JOIN (b, c)",
         "SELECT * FROM a JOIN (LATERAL (SELECT 1) AS d, b)",
         "UPDATE (a JOIN b ON a.id = b.id) SET a.n = 1",
         "DELETE a FROM (a JOIN b ON a.id = b.id) WHERE a.id = 1",
         "DELETE FROM a USING (a JOIN b ON a.id = b.id) WHERE a.id = 1"}) check_query(sql);
    // Doubled parentheses around a group are one group.
    check_nested("SELECT * FROM ((a JOIN b ON a.id = b.id))", "SELECT * FROM (a JOIN b ON a.id = b.id)");

    const char* sql = "SELECT a.id FROM a LEFT JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok() && result.full_input);
    const AstNode* from = from_clause(result);
    ASSERT_NE(from, nullptr);
    ASSERT_NE(from->first_child, nullptr);
    EXPECT_EQ(from->first_child->type, NodeType::NODE_TABLE_REF);
    const AstNode* outer = from->first_child->next_sibling;
    ASSERT_NE(outer, nullptr);
    ASSERT_EQ(outer->type, NodeType::NODE_JOIN_CLAUSE);
    EXPECT_EQ(text(outer->value()), "LEFT JOIN");
    const AstNode* group = outer->first_child;
    ASSERT_NE(group, nullptr);
    ASSERT_EQ(group->type, NodeType::NODE_MYSQL_TABLE_GROUP);
    EXPECT_EQ(group->flags, 0);
    EXPECT_EQ(text(group->source()), "(b JOIN c ON b.id = c.id)");
    ASSERT_NE(group->next_sibling, nullptr);
    EXPECT_EQ(group->next_sibling->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(group->next_sibling->next_sibling, nullptr);
    ASSERT_NE(group->first_child, nullptr);
    EXPECT_EQ(group->first_child->type, NodeType::NODE_TABLE_REF);
    const AstNode* inner = group->first_child->next_sibling;
    ASSERT_NE(inner, nullptr);
    ASSERT_EQ(inner->type, NodeType::NODE_JOIN_CLAUSE);
    ASSERT_NE(inner->first_child, nullptr);
    ASSERT_NE(inner->first_child->next_sibling, nullptr);
    EXPECT_EQ(inner->first_child->next_sibling->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(inner->next_sibling, nullptr);
}

TEST(MySQLTables, ParenthesizedSingleTableStaysATableReference) {
    for (const char* sql : {"SELECT * FROM (t)", "SELECT * FROM ((t))", "SELECT * FROM (t AS u)",
                            "SELECT * FROM (t AS u USE INDEX (PRIMARY))", "SELECT * FROM a JOIN (t) ON a.id = t.id",
                            "UPDATE (t) SET t.n = 1"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser;
        auto result = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(result.ok() && result.full_input);
        bool group = false;
        auto walk = [&](auto&& self, const AstNode* node) -> void {
            for (; node; node = node->next_sibling) {
                group = group || node->type == NodeType::NODE_MYSQL_TABLE_GROUP;
                self(self, node->first_child);
            }
        };
        walk(walk, result.ast);
        EXPECT_FALSE(group);
    }
    // A grouped UPDATE is a multi-table UPDATE: its list is not hoisted.
    const char* sql = "UPDATE (a JOIN b ON a.id = b.id) SET a.n = 1";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok() && result.full_input);
    const AstNode* from = from_clause(result);
    ASSERT_NE(from, nullptr);
    ASSERT_NE(from->first_child, nullptr);
    EXPECT_EQ(from->first_child->type, NodeType::NODE_MYSQL_TABLE_GROUP);
}

TEST(MySQLTables, JoinConditionAfterANestedJoinClosesTheOpenJoin) {
    // MySQL's right operand of a join is a table reference: the condition
    // after a complete nested join belongs to the latest open join.
    check_nested("SELECT accounts.col FROM accounts LEFT JOIN orders AS e LEFT JOIN items AS m1 "
                 "ON m1.col = e.col ON accounts.col = e.col",
                 "SELECT accounts.col FROM accounts LEFT JOIN (orders AS e LEFT JOIN items AS m1 "
                 "ON m1.col = e.col) ON accounts.col = e.col");
    check_nested("SELECT * FROM a JOIN b JOIN c JOIN d ON x ON y ON z",
                 "SELECT * FROM a JOIN (b JOIN (c JOIN d ON x) ON y) ON z");
    check_nested("SELECT * FROM a JOIN b JOIN c ON x JOIN d ON y ON z",
                 "SELECT * FROM a JOIN (b JOIN c ON x JOIN d ON y) ON z");
    check_nested("SELECT * FROM a, b JOIN c JOIN d ON x ON y", "SELECT * FROM a, b JOIN (c JOIN d ON x) ON y");
    check_nested("SELECT * FROM a LEFT JOIN b JOIN c USING (k) ON y",
                 "SELECT * FROM a LEFT JOIN (b JOIN c USING (k)) ON y");
    check_nested("SELECT * FROM a JOIN b NATURAL JOIN c JOIN d ON x ON y",
                 "SELECT * FROM a JOIN (b NATURAL JOIN c JOIN d ON x) ON y");
    check_nested("SELECT * FROM a CROSS JOIN b STRAIGHT_JOIN c ON x ON y",
                 "SELECT * FROM a CROSS JOIN (b STRAIGHT_JOIN c ON x) ON y");
    check_nested("UPDATE a JOIN b JOIN c ON x ON y SET a.n = 1", "UPDATE a JOIN (b JOIN c ON x) ON y SET a.n = 1");

    const char* sql = "SELECT * FROM a LEFT JOIN b JOIN c ON x ON y";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok() && result.full_input);
    const AstNode* from = from_clause(result);
    ASSERT_NE(from, nullptr);
    const AstNode* outer = from->first_child ? from->first_child->next_sibling : nullptr;
    ASSERT_NE(outer, nullptr);
    EXPECT_EQ(outer->next_sibling, nullptr);
    EXPECT_EQ(text(outer->value()), "LEFT JOIN");
    const AstNode* group = outer->first_child;
    ASSERT_NE(group, nullptr);
    ASSERT_EQ(group->type, NodeType::NODE_MYSQL_TABLE_GROUP);
    EXPECT_EQ(group->flags, 1);
    ASSERT_NE(group->next_sibling, nullptr);
    EXPECT_EQ(text(group->next_sibling->value()), "y");
    ASSERT_NE(group->first_child, nullptr);
    EXPECT_EQ(group->first_child->type, NodeType::NODE_TABLE_REF);
    const AstNode* inner = group->first_child->next_sibling;
    ASSERT_NE(inner, nullptr);
    EXPECT_EQ(text(inner->value()), "JOIN");
    ASSERT_NE(inner->first_child, nullptr);
    ASSERT_NE(inner->first_child->next_sibling, nullptr);
    EXPECT_EQ(text(inner->first_child->next_sibling->value()), "x");
    EXPECT_EQ(inner->next_sibling, nullptr);
}

TEST(MySQLTables, JoinListsKeepTheirReadingWithoutAnExtraCondition) {
    // Unchanged: a condition goes to the latest join without one, and ON
    // DUPLICATE KEY ends the list of INSERT ... SELECT. (MySQL rejects the
    // INSERT, reading that ON as the open join's condition; the parser keeps
    // the reading it had, so a statement it accepted keeps its tree.)
    for (const char* sql : {
         "SELECT * FROM a JOIN b JOIN c ON a.id = c.id",
         "SELECT * FROM a JOIN b LEFT JOIN c ON b.id = c.id",
         "INSERT INTO t SELECT a.id FROM a JOIN b JOIN c ON b.id = c.id ON DUPLICATE KEY UPDATE n = 1"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser;
        auto result = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(result.ok() && result.full_input);
        EXPECT_EQ(emit_mysql(result.ast, parser.arena()), sql);
        const AstNode* query = result.ast;
        if (query->type == NodeType::NODE_INSERT_STMT)
            for (query = query->first_child; query && query->type != NodeType::NODE_SELECT_STMT; query = query->next_sibling) {}
        ASSERT_NE(query, nullptr);
        const AstNode* from = nullptr;
        for (const AstNode* child = query->first_child; child; child = child->next_sibling)
            if (child->type == NodeType::NODE_FROM_CLAUSE) from = child;
        ASSERT_NE(from, nullptr);
        int joins = 0;
        for (const AstNode* child = from->first_child; child; child = child->next_sibling) {
            joins += child->type == NodeType::NODE_JOIN_CLAUSE;
            for (const AstNode* part = child->first_child; part; part = part->next_sibling)
                EXPECT_NE(part->type, NodeType::NODE_MYSQL_TABLE_GROUP);
        }
        EXPECT_EQ(joins, 2);
    }
}

TEST(MySQLTables, RejectsGroupsAndConditionsMySqlRejects) {
    for (const char* sql : {
         "SELECT * FROM (a JOIN b ON a.id = b.id) AS g",
         "SELECT * FROM (a) b",
         "SELECT * FROM (a JOIN b",
         "SELECT * FROM (a,)",
         "SELECT * FROM ()",
         "SELECT * FROM a JOIN b ON x JOIN c ON y ON z",
         "SELECT * FROM a, b JOIN c ON x ON y",
         "SELECT * FROM a NATURAL JOIN b JOIN c ON x ON y",
         "SELECT * FROM a JOIN b ON x ON y",
         "SELECT * FROM a JOIN b JOIN c ON x ON y ON z",
         "SELECT * FROM a LEFT STRAIGHT_JOIN b ON x",
         "SELECT * FROM a NATURAL STRAIGHT_JOIN b",
         // A list holding a group needs complete joins: an outer join has a
         // condition, a NATURAL join none, and DUAL is no table there.
         "SELECT * FROM (a LEFT JOIN b)",
         "SELECT * FROM a LEFT JOIN (b JOIN c ON x)",
         "SELECT * FROM x JOIN (a NATURAL JOIN b ON k)",
         "SELECT * FROM a LEFT JOIN b JOIN c JOIN d ON x ON y",
         "SELECT * FROM (DUAL, a)"}) check_rejected(sql);
}

TEST(MySQLTables, NaturalJoinWithAConditionIsNotNestedFurther) {
    // MySQL reads `a JOIN b LEFT JOIN c NATURAL JOIN d ON x ON y` as
    // `a JOIN (b LEFT JOIN (c NATURAL JOIN d) ON x) ON y`. The flat list
    // gives `ON x` to the NATURAL join, so the second ON is refused rather
    // than nested into a group MySQL would reject.
    for (const char* sql : {"SELECT * FROM a JOIN b LEFT JOIN c NATURAL JOIN d ON x ON y",
                            "SELECT * FROM a LEFT JOIN b JOIN c NATURAL JOIN d ON x ON y",
                            "SELECT * FROM a LEFT JOIN b NATURAL JOIN c ON x ON y"}) check_rejected(sql);
    // The written form of that reading is accepted as it is.
    check_query("SELECT * FROM a JOIN (b LEFT JOIN (c NATURAL JOIN d) ON x) ON y");
    // A quoted `dual` is an ordinary table.
    check_query("SELECT * FROM (`dual`, a)");
}
