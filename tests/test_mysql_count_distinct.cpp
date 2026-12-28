#include <gtest/gtest.h>
#include "sql_parser/parser.h"
#include "sql_parser/expression_parser.h"
#include "sql_parser/compound_query_parser.h"
#include "sql_parser/parameterize.h"
#include "sql_parser/emitter.h"
#include "sql_parser/common.h"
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

AstNode* first_function_call(AstNode* node) {
    if (!node) return nullptr;
    if (node->type == NodeType::NODE_FUNCTION_CALL) return node;
    for (AstNode* child = node->first_child; child; child = child->next_sibling) {
        if (auto* found = first_function_call(child)) return found;
    }
    return nullptr;
}

}

TEST(MySQLCountDistinct, DefaultParserRejectsCountDistinct) {
    const char* sql = "SELECT COUNT(DISTINCT id) FROM items";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    // A SELECT whose operand cannot be read fails as a whole (no partial tree).
    EXPECT_EQ(result.status, ParseResult::PARTIAL);
    EXPECT_FALSE(result.full_input);
    EXPECT_EQ(result.ast, nullptr);
    EXPECT_EQ(result.stmt_type, StmtType::SELECT);
    Arena output_arena;
    EXPECT_FALSE(parameterize_ast<Dialect::MySQL>(result, output_arena).ok());
}

TEST(MySQLCountDistinct, OptInParserAcceptsCountDistinctAndSourceSpan) {
    const char* sql = "SELECT COUNT(DISTINCT id) FROM items";
    ParserConfig config;
    config.allow_mysql_count_distinct = true;
    Parser<Dialect::MySQL> parser(config);
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
    ASSERT_NE(result.ast, nullptr);
    EXPECT_EQ(emit_mysql(result.ast, parser.arena()), sql);
    EXPECT_FALSE(sql_engine::PlanBuilder<Dialect::MySQL>::supports_query_features(result.ast));
    Arena output_arena;
    const auto parameterized = parameterize_ast<Dialect::MySQL>(result, output_arena);
    ASSERT_TRUE(parameterized.ok());
    ASSERT_NE(first_function_call(parameterized.ast), nullptr);
    EXPECT_EQ(first_function_call(parameterized.ast)->flags, FLAG_FUNCTION_DISTINCT);
    EXPECT_EQ(emit_mysql(parameterized.ast, output_arena), sql);
    AstNode* function = first_function_call(result.ast);
    ASSERT_NE(function, nullptr);
    EXPECT_NE((unsigned)(function->flags & FLAG_FUNCTION_DISTINCT), 0U);
    EXPECT_EQ(std::string(function->source().ptr, function->source().len),
              std::string("COUNT(DISTINCT id)"));
}

TEST(MySQLCountDistinct, OptInParserRejectsMalformedCountDistinct) {
    ParserConfig config;
    config.allow_mysql_count_distinct = true;
    const char* cases[] = {
        "SELECT COUNT(DISTINCT) FROM items",
        "SELECT COUNT(DISTINCT *) FROM items",
        "SELECT COUNT(DISTINCT DISTINCT id) FROM items",
        "SELECT COUNT(DISTINCT ALL id) FROM items",
        "SELECT COUNT(DISTINCT id, id) FROM items",
        "SELECT COUNT(DISTINCT id+) FROM items",
        "SELECT `COUNT`(DISTINCT id) FROM items",
        "SELECT db.COUNT(DISTINCT id) FROM items",
        "SELECT COUNT(DISTINCT x, y) FROM items",
        "SELECT COUNT(DISTINCT id,) FROM items",
        "SELECT COUNT(DISTINCT id FROM items",
        "SELECT COUNT(DISTINCT id+1) FROM items",
        "SELECT COUNT(DISTINCT (id, id)) FROM items",
        "SELECT COUNT(DISTINCT SUM(id)) FROM items",
        "SELECT SUM(DISTINCT id) FROM items",
        "SELECT AVG(DISTINCT id) FROM items",
        "SELECT f(DISTINCT id) FROM items",
    };
    for (const char* sql : cases) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser(config);
        auto result = parser.parse(sql, std::strlen(sql));
        EXPECT_FALSE(result.ok() && result.full_input);
    }
}

TEST(MySQLCountDistinct, StrictOperandsRejectMalformedTail) {
    const char* sql = "COUNT(DISTINCT id+)";
    Tokenizer<Dialect::MySQL> tokenizer;
    tokenizer.reset(sql, std::strlen(sql));
    Arena arena;
    ExpressionParser<Dialect::MySQL> parser(tokenizer, arena, true, true);
    AstNode* node = parser.parse();
    EXPECT_EQ(node, nullptr);
}

TEST(MySQLCountDistinct, PostgreSQLDistinctFlagsUnchanged) {
    const char* sql = "SELECT count(DISTINCT x)";
    Parser<Dialect::PostgreSQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
    AstNode* function = first_function_call(result.ast);
    ASSERT_NE(function, nullptr);
    EXPECT_NE((unsigned)(function->flags & FLAG_FUNCTION_DISTINCT), 0U);
}

TEST(MySQLCountDistinct, OrdinaryOldFunctionsUnchanged) {
    ParserConfig config;
    config.allow_mysql_count_distinct = true;
    const char* cases[] = {
        "SELECT COUNT(*) FROM items",
        "SELECT COUNT(id) FROM items",
        "SELECT COUNT(`distinct`) FROM items",
    };
    for (const char* sql : cases) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser(config);
        auto result = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(result.ok());
        ASSERT_TRUE(result.full_input);
        AstNode* function = first_function_call(result.ast);
        ASSERT_NE(function, nullptr);
        EXPECT_EQ((unsigned)(function->flags & FLAG_FUNCTION_DISTINCT), 0U);
    }
}

TEST(MySQLCountDistinct, StrictHavingAcceptsCountDistinctWithOrdinaryAggregates) {
    const char* sql = "SELECT COUNT(*) FROM items HAVING COUNT(DISTINCT id) > 1 AND SUM(id) > 2";
    ParserConfig config;
    config.allow_mysql_count_distinct = true;
    Parser<Dialect::MySQL> parser(config);
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
    ASSERT_NE(result.ast, nullptr);
}

TEST(MySQLCountDistinct, StrictHavingDefaultOffRejectsCountDistinct) {
    const char* sql = "SELECT COUNT(*) FROM items HAVING COUNT(DISTINCT id) > 1";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    EXPECT_EQ(result.status, ParseResult::PARTIAL);
    EXPECT_FALSE(result.full_input);
}

TEST(MySQLCountDistinct, StrictHavingOptInAcceptsCountDistinct) {
    const char* sql = "SELECT COUNT(*) FROM items HAVING COUNT(DISTINCT id) > 1 AND SUM(id) > 2";
    ParserConfig config;
    config.allow_mysql_count_distinct = true;
    Parser<Dialect::MySQL> parser(config);
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    ASSERT_TRUE(result.full_input);
}

TEST(MySQLCountDistinct, StrictCompoundPropagatesOptInAndPreservesRealPriorError) {
    const char* sql = "SELECT COUNT(*) FROM items HAVING COUNT(DISTINCT items.id)>1 AND SUM(id)>2 ORDER BY COUNT(DISTINCT id)";
    for (const bool enabled : {false, true}) {
        Tokenizer<Dialect::MySQL> tokens; tokens.reset(sql, std::strlen(sql));
        ASSERT_EQ(tokens.next_token().type, TokenType::TK_SELECT);
        Arena arena;
        CompoundQueryParser<Dialect::MySQL> parser(tokens, arena, true, enabled);
        const auto* ast = parser.parse();
        const bool complete = ast && tokens.next_token().type == TokenType::TK_EOF &&
            !tokens.has_fatal_error();
        EXPECT_EQ(complete, enabled);
    }
    const char* poisoned = "DISTINCT COUNT(DISTINCT id)";
    Tokenizer<Dialect::MySQL> tokens; tokens.reset(poisoned, std::strlen(poisoned));
    Arena arena;
    ExpressionParser<Dialect::MySQL> parser(tokens, arena, true, true);
    EXPECT_EQ(parser.parse(), nullptr);
    tokens.skip();
    EXPECT_EQ(parser.parse(), nullptr);
}

TEST(MySQLCountDistinct, QualifiedAndDelimitedSourcesRetainFullSpelling) {
    for (const char* sql : {"SELECT COUNT(DISTINCT items.id) FROM items",
        "SELECT count(DISTINCT `distinct`) FROM items",
        "SELECT COUNT(DISTINCT db.items.id) FROM items"}) {
        ParserConfig config; config.allow_mysql_count_distinct = true;
        Parser<Dialect::MySQL> parser(config);
        const auto result = parser.parse(sql, std::strlen(sql));
        ASSERT_TRUE(result.ok()); ASSERT_TRUE(result.full_input);
        const auto* function = first_function_call(result.ast); ASSERT_NE(function, nullptr);
        EXPECT_EQ(function->flags, FLAG_FUNCTION_DISTINCT);
        EXPECT_EQ(std::string(function->source().ptr, function->source().len),
            std::string(sql).substr(7, std::string(sql).find(" FROM") - 7));
    }
}

TEST(MySQLCountDistinct, DefaultAndOptInOldDigestsAndParseStatusesMatch) {
    for (const char* sql : {"SELECT COUNT(*) FROM items", "SELECT COUNT(id) FROM items",
        "SELECT COUNT(`distinct`) FROM items", "SELECT SUM(id),MAX(id) FROM items",
        "SELECT COUNT (id) FROM items", "SELECT `COUNT`(id) FROM items",
        "SELECT db.COUNT(id) FROM items", "SELECT COUNT(id", "SELECT f(id+)"}) {
        Parser<Dialect::MySQL> baseline;
        const auto a = baseline.parse(sql, std::strlen(sql));
        ParserConfig config; config.allow_mysql_count_distinct = true;
        Parser<Dialect::MySQL> opted(config);
        const auto b = opted.parse(sql, std::strlen(sql));
        EXPECT_EQ(a.status, b.status) << sql; EXPECT_EQ(a.full_input, b.full_input) << sql;
        EXPECT_EQ(a.stmt_type, b.stmt_type) << sql; EXPECT_EQ(a.has_remaining(), b.has_remaining()) << sql;
        ASSERT_EQ(a.ast != nullptr, b.ast != nullptr) << sql;
        if (a.ast) {
            Emitter<Dialect::MySQL> left(baseline.arena(), EmitMode::DIGEST);
            Emitter<Dialect::MySQL> right(opted.arena(), EmitMode::DIGEST);
            left.emit(a.ast); right.emit(b.ast);
            auto x = left.result(), y = right.result();
            EXPECT_EQ(std::string(x.ptr,x.len), std::string(y.ptr,y.len)) << sql;
        }
    }
}
