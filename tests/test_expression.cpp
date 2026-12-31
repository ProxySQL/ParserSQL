#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/expression_parser.h"
#include "sql_parser/emitter.h"

using namespace sql_parser;

// Helper: parse an expression from a SQL string using a fresh parser context.
// We use the tokenizer directly since expression parsing is an internal function.
class ExpressionTest : public ::testing::Test {
protected:
    Arena arena{4096};
    Tokenizer<Dialect::MySQL> tok;

    AstNode* parse_expr(const char* sql) {
        tok.reset(sql, strlen(sql));
        ExpressionParser<Dialect::MySQL> ep(tok, arena);
        return ep.parse();
    }
};

// ===== Task 1: Literals and Identifiers =====

TEST_F(ExpressionTest, IntegerLiteral) {
    AstNode* node = parse_expr("42");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_INT);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "42");
}

TEST_F(ExpressionTest, FloatLiteral) {
    AstNode* node = parse_expr("3.14");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_FLOAT);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "3.14");
}

TEST_F(ExpressionTest, StringLiteral) {
    AstNode* node = parse_expr("'hello'");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_STRING);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "hello");
}

TEST_F(ExpressionTest, NullLiteral) {
    AstNode* node = parse_expr("NULL");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_NULL);
}

TEST_F(ExpressionTest, TrueLiteral) {
    AstNode* node = parse_expr("TRUE");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_INT);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "TRUE");
}

TEST_F(ExpressionTest, FalseLiteral) {
    AstNode* node = parse_expr("FALSE");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_LITERAL_INT);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "FALSE");
}

TEST_F(ExpressionTest, SimpleIdentifier) {
    AstNode* node = parse_expr("my_column");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_COLUMN_REF);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "my_column");
}

TEST_F(ExpressionTest, QualifiedIdentifier) {
    AstNode* node = parse_expr("t.col");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_QUALIFIED_NAME);
    // first child = table, second child = column
    ASSERT_NE(node->first_child, nullptr);
    ASSERT_NE(node->first_child->next_sibling, nullptr);
}

TEST_F(ExpressionTest, Asterisk) {
    AstNode* node = parse_expr("*");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_ASTERISK);
}

TEST_F(ExpressionTest, Placeholder) {
    AstNode* node = parse_expr("?");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_PLACEHOLDER);
}

TEST_F(ExpressionTest, DefaultKeyword) {
    AstNode* node = parse_expr("DEFAULT");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_IDENTIFIER);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "DEFAULT");
}

TEST_F(ExpressionTest, UserVariable) {
    AstNode* node = parse_expr("@my_var");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_USER_VARIABLE);
    EXPECT_EQ(std::string(node->value().ptr, node->value().len), "my_var");
    EXPECT_EQ(std::string(node->source().ptr, node->source().len), "@my_var");
}

TEST_F(ExpressionTest, LosslessLiteralSourcesAndTypes) {
    struct LiteralCase {
        const char* sql;
        NodeType type;
    };
    const LiteralCase cases[] = {
        {"1", NodeType::NODE_LITERAL_INT},
        {"1.25", NodeType::NODE_LITERAL_FLOAT},
        {".25", NodeType::NODE_LITERAL_FLOAT},
        {"1.", NodeType::NODE_LITERAL_FLOAT},
        {"1e3", NodeType::NODE_LITERAL_FLOAT},
        {"1.2E-3", NodeType::NODE_LITERAL_FLOAT},
        {"0xCAFE", NodeType::NODE_LITERAL_HEX},
        {"X'CAFE'", NodeType::NODE_LITERAL_HEX},
        {"0b101", NodeType::NODE_LITERAL_BIT},
        {"B'101'", NodeType::NODE_LITERAL_BIT},
        {"'a''b'", NodeType::NODE_LITERAL_STRING},
        {"\"a\\\"b\"", NodeType::NODE_LITERAL_STRING},
        {"NULL", NodeType::NODE_LITERAL_NULL},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.sql);
        arena.reset();
        AstNode* node = parse_expr(tc.sql);
        ASSERT_NE(node, nullptr);
        EXPECT_EQ(node->type, tc.type);
        EXPECT_EQ(std::string(node->source().ptr, node->source().len), tc.sql);
    }
}

TEST_F(ExpressionTest, UserVariableNamesDecodeWithoutLosingSource) {
    struct VariableCase {
        const char* sql;
        const char* decoded;
    };
    const VariableCase cases[] = {
        {"@plain", "plain"},
        {"@with.dot", "with.dot"},
        {"@with$dollar", "with$dollar"},
        {"@'quoted-name'", "quoted-name"},
        {"@\"quoted-name\"", "quoted-name"},
        {"@`quoted-name`", "quoted-name"},
        {"@'a''b'", "a'b"},
        {"@\"a\"\"b\"", "a\"b"},
        {"@`a``b`", "a`b"},
        {"@'back\\\\slash'", "back\\\\slash"},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.sql);
        arena.reset();
        AstNode* node = parse_expr(tc.sql);
        ASSERT_NE(node, nullptr);
        EXPECT_EQ(node->type, NodeType::NODE_USER_VARIABLE);
        EXPECT_EQ(std::string(node->value().ptr, node->value().len), tc.decoded);
        EXPECT_EQ(std::string(node->source().ptr, node->source().len), tc.sql);
    }
}

TEST_F(ExpressionTest, UserVariableNamesEnforceDecodedLengthLimit) {
    std::string accepted = "@" + std::string(64, 'a');
    AstNode* node = parse_expr(accepted.c_str());
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->value().len, 64u);

    arena.reset();
    std::string rejected = "@" + std::string(65, 'a');
    EXPECT_EQ(parse_expr(rejected.c_str()), nullptr);
}

TEST_F(ExpressionTest, UnarySignsRetainWholeSourceSpan) {
    AstNode* negative = parse_expr("-1.2E-3");
    ASSERT_NE(negative, nullptr);
    EXPECT_EQ(negative->type, NodeType::NODE_UNARY_OP);
    EXPECT_EQ(std::string(negative->source().ptr, negative->source().len), "-1.2E-3");

    arena.reset();
    AstNode* positive = parse_expr("+0xCAFE");
    ASSERT_NE(positive, nullptr);
    EXPECT_EQ(positive->type, NodeType::NODE_UNARY_OP);
    EXPECT_EQ(std::string(positive->source().ptr, positive->source().len), "+0xCAFE");
}

TEST_F(ExpressionTest, ParenthesizedExpression) {
    AstNode* node = parse_expr("(42)");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_EXPRESSION);
    EXPECT_EQ(std::string(node->source().ptr, node->source().len), "(42)");
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_LITERAL_INT);
}

// ===== Task 2: Binary Operators, IS NULL, BETWEEN, IN, Functions =====

TEST_F(ExpressionTest, BinaryAdd) {
    AstNode* node = parse_expr("1 + 2");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "+");
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_LITERAL_INT);
    ASSERT_NE(node->first_child->next_sibling, nullptr);
    EXPECT_EQ(node->first_child->next_sibling->type, NodeType::NODE_LITERAL_INT);
}

TEST_F(ExpressionTest, Precedence_MulOverAdd) {
    // 1 + 2 * 3 should parse as 1 + (2 * 3)
    AstNode* node = parse_expr("1 + 2 * 3");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "+");
    // Right child should be 2*3
    AstNode* right = node->first_child->next_sibling;
    ASSERT_NE(right, nullptr);
    EXPECT_EQ(right->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(right->value_ptr, right->value_len), "*");
}

TEST_F(ExpressionTest, ComparisonEqual) {
    AstNode* node = parse_expr("x = 1");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "=");
}

TEST_F(ExpressionTest, LogicalAnd) {
    AstNode* node = parse_expr("a = 1 AND b = 2");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "AND");
}

TEST_F(ExpressionTest, LogicalOr) {
    AstNode* node = parse_expr("a = 1 OR b = 2");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "OR");
}

TEST_F(ExpressionTest, UnaryMinus) {
    AstNode* node = parse_expr("-42");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_UNARY_OP);
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_LITERAL_INT);
}

TEST_F(ExpressionTest, UnaryNot) {
    AstNode* node = parse_expr("NOT x");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_UNARY_OP);
}

TEST_F(ExpressionTest, IsNull) {
    AstNode* node = parse_expr("x IS NULL");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_IS_NULL);
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_COLUMN_REF);
}

TEST_F(ExpressionTest, IsNotNull) {
    AstNode* node = parse_expr("x IS NOT NULL");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_IS_NOT_NULL);
}

TEST_F(ExpressionTest, Between) {
    AstNode* node = parse_expr("x BETWEEN 1 AND 10");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BETWEEN);
    // 3 children: expr, low, high
    ASSERT_NE(node->first_child, nullptr);
    ASSERT_NE(node->first_child->next_sibling, nullptr);
    ASSERT_NE(node->first_child->next_sibling->next_sibling, nullptr);
}

TEST_F(ExpressionTest, InList) {
    AstNode* node = parse_expr("x IN (1, 2, 3)");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_IN_LIST);
    // Children: expr, val1, val2, val3 = 4 children
    int count = 0;
    for (AstNode* c = node->first_child; c; c = c->next_sibling) ++count;
    EXPECT_EQ(count, 4);
}

template <Dialect D>
static void check_large_in_list() {
    // Cross arena blocks and inspect every value: appending must neither drop
    // elements nor reorder/overwrite the left-hand expression or list tail.
    constexpr int count = 3000;
    std::string sql = "key_col IN (";
    for (int i = 0; i < count; ++i) {
        if (i) sql += ", ";
        sql += std::to_string(i);
    }
    sql += ")";
    Arena arena;
    Tokenizer<D> tok;
    tok.reset(sql.data(), sql.size());
    ExpressionParser<D> parser(tok, arena);
    AstNode* node = parser.parse();
    ASSERT_NE(node, nullptr);
    ASSERT_EQ(node->type, NodeType::NODE_IN_LIST);
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(std::string(node->first_child->value_ptr, node->first_child->value_len), "key_col");
    const AstNode* value = node->first_child->next_sibling;
    for (int i = 0; i < count; ++i) {
        ASSERT_NE(value, nullptr) << "Missing item " << i;
        EXPECT_EQ(value->type, NodeType::NODE_LITERAL_INT);
        EXPECT_EQ(std::string(value->value_ptr, value->value_len), std::to_string(i));
        value = value->next_sibling;
    }
    EXPECT_EQ(value, nullptr);
    EXPECT_EQ(tok.peek().type, TokenType::TK_EOF);
    Emitter<D> emitter(arena);
    emitter.emit(node);
    StringRef result = emitter.result();
    EXPECT_EQ(std::string(result.ptr, result.len), sql);
}

TEST(InListAppend, LargeMySQLListRetainsEveryValue) {
    check_large_in_list<Dialect::MySQL>();
}

TEST(InListAppend, LargePostgreSQLListRetainsEveryValue) {
    check_large_in_list<Dialect::PostgreSQL>();
}

template <Dialect D>
static void check_nested_in_lists() {
    const char* cases[] = {
        "x IN (1)",
        "x NOT IN (1, NULL, f(2, 3), 4 + 5)",
        "(x, y) IN ((1, 2), (3, 4))",
        "x IN (1, (y IN (2, 3)), 4)",
        "x IN (SELECT y FROM t WHERE z IN (2, 3))",
    };
    Parser<D> parser;
    for (const char* expression : cases) {
        const std::string sql = std::string("SELECT * FROM t WHERE ") + expression;
        SCOPED_TRACE(sql);
        auto result = parser.parse(sql.data(), sql.size());
        ASSERT_EQ(result.status, ParseResult::OK);
        ASSERT_TRUE(result.full_input);
        ASSERT_NE(result.ast, nullptr);
        Emitter<D> emitter(parser.arena());
        emitter.emit(result.ast);
        StringRef emitted = emitter.result();
        const std::string expected = D == Dialect::MySQL && std::strstr(expression, "f(")
            ? "SELECT * FROM t WHERE x NOT IN (1, NULL, F(2, 3), 4 + 5)" : sql;
        EXPECT_EQ(std::string(emitted.ptr, emitted.len), expected);
    }
}

TEST(InListAppend, NestedMySQLListsAndSubqueryRoundTrip) {
    check_nested_in_lists<Dialect::MySQL>();
}

TEST(InListAppend, NestedPostgreSQLListsAndSubqueryRoundTrip) {
    check_nested_in_lists<Dialect::PostgreSQL>();
}

TEST_F(ExpressionTest, FunctionCall) {
    AstNode* node = parse_expr("COUNT(*)");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_FUNCTION_CALL);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "COUNT");
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_ASTERISK);
}

TEST_F(ExpressionTest, FunctionCallMultiArg) {
    AstNode* node = parse_expr("COALESCE(a, b, 0)");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_FUNCTION_CALL);
    int count = 0;
    for (AstNode* c = node->first_child; c; c = c->next_sibling) ++count;
    EXPECT_EQ(count, 3);
}

TEST_F(ExpressionTest, NestedParens) {
    AstNode* node = parse_expr("(1 + 2) * 3");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "*");
    // Left child should be 1+2
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_EXPRESSION);
    ASSERT_NE(node->first_child->first_child, nullptr);
    EXPECT_EQ(node->first_child->first_child->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->first_child->first_child->value_ptr,
                          node->first_child->first_child->value_len), "+");
}

TEST_F(ExpressionTest, LikeOperator) {
    AstNode* node = parse_expr("name LIKE '%test%'");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "LIKE");
}

TEST_F(ExpressionTest, StringConcat) {
    AstNode* node = parse_expr("a || b");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_BINARY_OP);
}

TEST_F(ExpressionTest, NotIn) {
    AstNode* node = parse_expr("x NOT IN (1, 2)");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_UNARY_OP); // NOT wraps IN_LIST
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_IN_LIST);
}

TEST_F(ExpressionTest, NotBetween) {
    AstNode* node = parse_expr("x NOT BETWEEN 1 AND 10");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_UNARY_OP); // NOT wraps BETWEEN
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_BETWEEN);
}

TEST_F(ExpressionTest, NotLike) {
    AstNode* node = parse_expr("name NOT LIKE '%test'");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_UNARY_OP); // NOT wraps LIKE
    ASSERT_NE(node->first_child, nullptr);
    EXPECT_EQ(node->first_child->type, NodeType::NODE_BINARY_OP);
}

TEST_F(ExpressionTest, CaseWhenSimple) {
    AstNode* node = parse_expr("CASE WHEN x = 1 THEN 'a' ELSE 'b' END");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_CASE_WHEN);
}

TEST_F(ExpressionTest, CaseWhenSearched) {
    AstNode* node = parse_expr("CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_CASE_WHEN);
}

TEST_F(ExpressionTest, ZeroArgFunction) {
    AstNode* node = parse_expr("NOW()");
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->type, NodeType::NODE_FUNCTION_CALL);
    EXPECT_EQ(node->first_child, nullptr); // no args
}

TEST_F(ExpressionTest, MySqlLogicalAndAndNullSafeEqualityPrecedence) {
    AstNode* node = parse_expr("a && b <=> c");
    ASSERT_NE(node, nullptr);
    ASSERT_EQ(node->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(node->value_ptr, node->value_len), "&&");
    ASSERT_NE(node->first_child, nullptr);
    AstNode* right = node->first_child->next_sibling;
    ASSERT_NE(right, nullptr);
    ASSERT_EQ(right->type, NodeType::NODE_BINARY_OP);
    EXPECT_EQ(std::string(right->value_ptr, right->value_len), "<=>");
}

TEST_F(ExpressionTest, MySQLIntervalUnitAliases) {
    for (const char* unit : {"YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"}) {
        std::string sql = "SELECT DATE_ADD(d, INTERVAL f() SQL_TSI_";
        sql += unit;
        sql += ")";
        Parser<Dialect::MySQL> parser;
        auto parsed = parser.parse(sql.data(), sql.size());
        ASSERT_TRUE(parsed.ok() && parsed.full_input) << sql;
        Emitter<Dialect::MySQL> emitter(parser.arena());
        emitter.emit(parsed.ast);
        const auto emitted = emitter.result();
        EXPECT_NE(std::string(emitted.ptr, emitted.len).find(std::string("SQL_TSI_") + unit), std::string::npos);
    }
}
