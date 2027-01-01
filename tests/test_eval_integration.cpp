#include <gtest/gtest.h>
#include "sql_engine/expression_eval.h"
#include "sql_engine/function_registry.h"
#include "sql_engine/datetime_parse.h"
#include "sql_parser/parser.h"
#include "sql_parser/common.h"
#include <string>

using namespace sql_engine;
using namespace sql_parser;

// Integration test fixture: parse SQL, navigate to expression, evaluate.
class EvalIntegrationTest : public ::testing::Test {
protected:
    Parser<Dialect::MySQL> mysql_parser;
    FunctionRegistry<Dialect::MySQL> mysql_funcs;

    Parser<Dialect::PostgreSQL> pg_parser;
    FunctionRegistry<Dialect::PostgreSQL> pg_funcs;

    // No columns needed for these tests -- resolver always returns NULL.
    std::function<Value(StringRef)> no_columns = [](StringRef) -> Value {
        return value_null();
    };

    void SetUp() override {
        mysql_funcs.register_builtins();
        pg_funcs.register_builtins();
    }

    // Parse a SELECT, navigate to the first select item's expression, evaluate.
    // SELECT <expr>  ->  AST: SELECT_STMT -> SELECT_ITEM_LIST -> SELECT_ITEM -> expr
    //
    // Note: We copy string results before returning since arena memory is reused.
    // For tests, we just avoid calling reset() until TearDown.
    Value eval_select_mysql(const char* sql) {
        auto r = mysql_parser.parse(sql, std::strlen(sql));
        EXPECT_EQ(r.status, ParseResult::OK) << "Failed to parse: " << sql;
        if (!r.ast) return value_null();

        // Navigate: SELECT_STMT -> SELECT_ITEM_LIST -> first SELECT_ITEM -> first child (expression)
        const AstNode* item_list = find_child(r.ast, NodeType::NODE_SELECT_ITEM_LIST);
        if (!item_list || !item_list->first_child) return value_null();
        const AstNode* first_item = item_list->first_child;

        // The select item's first child is the expression
        const AstNode* expr = first_item->first_child;
        if (!expr) return value_null();

        return evaluate_expression<Dialect::MySQL>(
            expr, no_columns, mysql_funcs, mysql_parser.arena());
    }

    Value eval_select_pg(const char* sql) {
        auto r = pg_parser.parse(sql, std::strlen(sql));
        EXPECT_EQ(r.status, ParseResult::OK) << "Failed to parse: " << sql;
        if (!r.ast) return value_null();

        const AstNode* item_list = find_child(r.ast, NodeType::NODE_SELECT_ITEM_LIST);
        if (!item_list || !item_list->first_child) return value_null();
        const AstNode* first_item = item_list->first_child;
        const AstNode* expr = first_item->first_child;
        if (!expr) return value_null();

        return evaluate_expression<Dialect::PostgreSQL>(
            expr, no_columns, pg_funcs, pg_parser.arena());
    }

    // Helper to find a child node by type
    static const AstNode* find_child(const AstNode* node, NodeType type) {
        for (const AstNode* c = node->first_child; c; c = c->next_sibling) {
            if (c->type == type) return c;
        }
        return nullptr;
    }

    // Helper to safely extract string from Value (copies before arena could be reused)
    static std::string str(const Value& v) {
        if (v.tag != Value::TAG_STRING) return "";
        return std::string(v.str_val.ptr, v.str_val.len);
    }
};

// ===== Literal Evaluation =====

TEST_F(EvalIntegrationTest, SelectInteger) {
    auto v = eval_select_mysql("SELECT 42");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, 42);
}

TEST_F(EvalIntegrationTest, SelectFloat) {
    auto v = eval_select_mysql("SELECT 3.14");
    EXPECT_EQ(v.tag, Value::TAG_DOUBLE);
    EXPECT_DOUBLE_EQ(v.double_val, 3.14);
}

TEST_F(EvalIntegrationTest, SelectString) {
    auto v = eval_select_mysql("SELECT 'hello'");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "hello");
}

TEST_F(EvalIntegrationTest, SelectNull) {
    auto v = eval_select_mysql("SELECT NULL");
    EXPECT_TRUE(v.is_null());
}

TEST_F(EvalIntegrationTest, SelectTrue) {
    auto v = eval_select_mysql("SELECT TRUE");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectFalse) {
    auto v = eval_select_mysql("SELECT FALSE");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_FALSE(v.bool_val);
}

// ===== Arithmetic =====

TEST_F(EvalIntegrationTest, SelectOnePlusTwo) {
    auto v = eval_select_mysql("SELECT 1 + 2");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, 3);
}

TEST_F(EvalIntegrationTest, SelectIntegerDivision) {
    auto v = eval_select_mysql("SELECT 10 / 3");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, 3);
}

TEST_F(EvalIntegrationTest, SelectFloatDivision) {
    auto v = eval_select_mysql("SELECT 10.0 / 3");
    EXPECT_EQ(v.tag, Value::TAG_DOUBLE);
    EXPECT_NEAR(v.double_val, 3.333333, 0.001);
}

TEST_F(EvalIntegrationTest, SelectArithmeticPrecedence) {
    auto v = eval_select_mysql("SELECT 2 + 3 * 4");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, 14);
}

TEST_F(EvalIntegrationTest, SelectDivisionByZero) {
    auto v = eval_select_mysql("SELECT 1 / 0");
    EXPECT_TRUE(v.is_null());
}

TEST_F(EvalIntegrationTest, SelectModulo) {
    auto v = eval_select_mysql("SELECT 10 % 3");
    EXPECT_EQ(v.int_val, 1);
}

// ===== Comparison =====

TEST_F(EvalIntegrationTest, SelectComparison) {
    auto v = eval_select_mysql("SELECT 1 < 2");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectEqualityTrue) {
    auto v = eval_select_mysql("SELECT 42 = 42");
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectEqualityFalse) {
    auto v = eval_select_mysql("SELECT 1 = 2");
    EXPECT_FALSE(v.bool_val);
}

// MySQL spells AND as && too: the same three-valued result.
TEST_F(EvalIntegrationTest, MySQLDoubleAmpersandIsAnd) {
    for (const char* op : {"AND", "&&"}) {
        const std::string o = std::string(" ") + op + " ";
        auto v = eval_select_mysql(("SELECT (1 = 1)" + o + "(2 = 2)").c_str());
        ASSERT_EQ(v.tag, Value::TAG_BOOL) << op;
        EXPECT_TRUE(v.bool_val) << op;
        v = eval_select_mysql(("SELECT (1 = 1)" + o + "(1 = 2)").c_str());
        ASSERT_EQ(v.tag, Value::TAG_BOOL) << op;
        EXPECT_FALSE(v.bool_val) << op;
        v = eval_select_mysql(("SELECT (1 = 2)" + o + "NULL").c_str());
        ASSERT_EQ(v.tag, Value::TAG_BOOL) << op;
        EXPECT_FALSE(v.bool_val) << op;
        EXPECT_TRUE(eval_select_mysql(("SELECT (1 = 1)" + o + "NULL").c_str()).is_null()) << op;
    }
}

// A number is a truth value in AND and OR: zero is false.
TEST_F(EvalIntegrationTest, NumbersAreTruthValuesInAndOr) {
    struct Case { const char* sql; bool expected; };
    for (const Case& c : {Case{"SELECT 1 AND 1", true}, Case{"SELECT 0 AND 1", false},
                          Case{"SELECT 1 AND 0", false}, Case{"SELECT 0 AND NULL", false},
                          Case{"SELECT 1 OR 0", true}, Case{"SELECT 0 OR 1", true},
                          Case{"SELECT 0 OR 0", false}, Case{"SELECT 1 OR NULL", true},
                          Case{"SELECT 0.0 OR 0", false}, Case{"SELECT 1 && 0", false},
                          Case{"SELECT 0 || 2", true}}) {
        auto v = eval_select_mysql(c.sql);
        ASSERT_EQ(v.tag, Value::TAG_BOOL) << c.sql;
        EXPECT_EQ(v.bool_val, c.expected) << c.sql;
    }
    EXPECT_TRUE(eval_select_mysql("SELECT 1 AND NULL").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT 0 OR NULL").is_null());
}

// MySQL <=> compares like = and is never NULL: two NULLs are equal.
TEST_F(EvalIntegrationTest, MySQLNullSafeEqual) {
    struct Case { const char* sql; bool expected; };
    for (const Case& c : {Case{"SELECT 1 <=> 1", true}, Case{"SELECT 1 <=> 2", false},
                          Case{"SELECT 'a' <=> 'a'", true}, Case{"SELECT 'a' <=> 'b'", false},
                          Case{"SELECT NULL <=> NULL", true}, Case{"SELECT 1 <=> NULL", false},
                          Case{"SELECT NULL <=> 1", false}}) {
        auto v = eval_select_mysql(c.sql);
        ASSERT_EQ(v.tag, Value::TAG_BOOL) << c.sql;
        EXPECT_EQ(v.bool_val, c.expected) << c.sql;
    }
    EXPECT_TRUE(eval_select_mysql("SELECT 1 = NULL").is_null());
}

// ===== Function Calls =====

TEST_F(EvalIntegrationTest, SelectUpperFunction) {
    auto v = eval_select_mysql("SELECT UPPER('hello')");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "HELLO");
}

TEST_F(EvalIntegrationTest, SelectCoalesceFunction) {
    auto v = eval_select_mysql("SELECT COALESCE(NULL, 42)");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, 42);
}

TEST_F(EvalIntegrationTest, SelectCoalesceMultipleNulls) {
    auto v = eval_select_mysql("SELECT COALESCE(NULL, NULL, 42)");
    EXPECT_EQ(v.int_val, 42);
}

TEST_F(EvalIntegrationTest, SelectAbsFunction) {
    auto v = eval_select_mysql("SELECT ABS(-42)");
    EXPECT_EQ(v.int_val, 42);
}

TEST_F(EvalIntegrationTest, SelectConcatFunction) {
    auto v = eval_select_mysql("SELECT CONCAT('hello', ' ', 'world')");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "hello world");
}

TEST_F(EvalIntegrationTest, SelectLengthFunction) {
    auto v = eval_select_mysql("SELECT LENGTH('hello')");
    EXPECT_EQ(v.int_val, 5);
}

TEST_F(EvalIntegrationTest, SelectLengthUsesByteCountForUtf8) {
    auto v = eval_select_mysql("SELECT LENGTH('caf" "\xC3" "\xA9" "')");
    EXPECT_EQ(v.int_val, 5);
}

TEST_F(EvalIntegrationTest, SelectCharLengthUsesCodePointCountForUtf8) {
    auto v = eval_select_mysql("SELECT CHAR_LENGTH('caf" "\xC3" "\xA9" "')");
    EXPECT_EQ(v.int_val, 4);
}

TEST_F(EvalIntegrationTest, PgSelectCharLengthUsesCodePointCountForUtf8) {
    auto v = eval_select_pg("SELECT CHAR_LENGTH('A" "\xF0" "\x9F" "\x98" "\x80" "B')");
    EXPECT_EQ(v.int_val, 3);
}

// ===== CASE/WHEN =====

TEST_F(EvalIntegrationTest, SelectSearchedCase) {
    auto v = eval_select_mysql("SELECT CASE WHEN 1 > 2 THEN 'a' ELSE 'b' END");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "b");
}

TEST_F(EvalIntegrationTest, SelectSimpleCase) {
    auto v = eval_select_mysql("SELECT CASE 1 WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "one");
}

TEST_F(EvalIntegrationTest, SelectSimpleCaseSecondBranch) {
    auto v = eval_select_mysql("SELECT CASE 2 WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "two");
}

TEST_F(EvalIntegrationTest, SelectSimpleCaseElse) {
    auto v = eval_select_mysql("SELECT CASE 99 WHEN 1 THEN 'one' ELSE 'other' END");
    EXPECT_EQ(str(v), "other");
}

// ===== IN =====

TEST_F(EvalIntegrationTest, SelectInList) {
    auto v = eval_select_mysql("SELECT 1 IN (1, 2, 3)");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectNotInList) {
    auto v = eval_select_mysql("SELECT 5 IN (1, 2, 3)");
    EXPECT_FALSE(v.bool_val);
}

// ===== BETWEEN =====

TEST_F(EvalIntegrationTest, SelectBetween) {
    auto v = eval_select_mysql("SELECT 5 BETWEEN 1 AND 10");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectNotBetween) {
    auto v = eval_select_mysql("SELECT 15 BETWEEN 1 AND 10");
    EXPECT_FALSE(v.bool_val);
}

// ===== IS NULL =====

TEST_F(EvalIntegrationTest, SelectIsNull) {
    auto v = eval_select_mysql("SELECT NULL IS NULL");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectIsNotNull) {
    auto v = eval_select_mysql("SELECT 1 IS NOT NULL");
    EXPECT_TRUE(v.bool_val);
}

// ===== LIKE =====

TEST_F(EvalIntegrationTest, SelectLike) {
    auto v = eval_select_mysql("SELECT 'test' LIKE 't%'");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectLikeNoMatch) {
    auto v = eval_select_mysql("SELECT 'test' LIKE 'x%'");
    EXPECT_FALSE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectLikeUnderscore) {
    auto v = eval_select_mysql("SELECT 'test' LIKE 'tes_'");
    EXPECT_TRUE(v.bool_val);
}

// ===== Logical Operators =====

TEST_F(EvalIntegrationTest, SelectAndOr) {
    auto v = eval_select_mysql("SELECT TRUE AND FALSE");
    EXPECT_FALSE(v.bool_val);

    v = eval_select_mysql("SELECT TRUE OR FALSE");
    EXPECT_TRUE(v.bool_val);
}

TEST_F(EvalIntegrationTest, SelectNotExpression) {
    auto v = eval_select_mysql("SELECT NOT TRUE");
    EXPECT_EQ(v.tag, Value::TAG_BOOL);
    EXPECT_FALSE(v.bool_val);
}

// ===== Unary Minus =====

TEST_F(EvalIntegrationTest, SelectUnaryMinus) {
    auto v = eval_select_mysql("SELECT -42");
    EXPECT_EQ(v.tag, Value::TAG_INT64);
    EXPECT_EQ(v.int_val, -42);
}

// ===== PostgreSQL-specific =====

TEST_F(EvalIntegrationTest, PgSelectConcat) {
    auto v = eval_select_pg("SELECT 'hello' || ' world'");
    EXPECT_EQ(v.tag, Value::TAG_STRING);
    EXPECT_EQ(str(v), "hello world");
}

TEST_F(EvalIntegrationTest, PgSelectCaseSensitiveLike) {
    auto v = eval_select_pg("SELECT 'Hello' LIKE 'hello'");
    EXPECT_FALSE(v.bool_val);  // PostgreSQL is case-sensitive
}

// ===== Complex Expressions =====

TEST_F(EvalIntegrationTest, NestedArithmetic) {
    // Test operator precedence without leading paren (parser limitation)
    auto v = eval_select_mysql("SELECT 2 + 3 * 7");
    EXPECT_EQ(v.int_val, 23);
}

TEST_F(EvalIntegrationTest, NestedFunctionCalls) {
    auto v = eval_select_mysql("SELECT ABS(-1) + ABS(-2)");
    EXPECT_EQ(v.int_val, 3);
}

TEST_F(EvalIntegrationTest, NullArithmeticPropagation) {
    auto v = eval_select_mysql("SELECT NULL + 1");
    EXPECT_TRUE(v.is_null());
}

TEST_F(EvalIntegrationTest, ExpandedBuiltinCallsThroughParser) {
    EXPECT_DOUBLE_EQ(eval_select_mysql("SELECT COS(0)").double_val, 1.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT LOG(100)").double_val, 2.0);
    EXPECT_EQ(eval_select_mysql("SELECT BIT_COUNT(15)").int_val, 4);
    EXPECT_EQ(str(eval_select_pg("SELECT CHR(65)")), "A");
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY[1,2,3])").int_val, 3);
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_POSITION(ARRAY[1,NULL,3], NULL)").int_val, 2);
    const auto weekday = eval_select_mysql("SELECT WEEKDAY('2026-12-28')");
    ASSERT_EQ(weekday.tag, Value::TAG_INT64);
    EXPECT_EQ(weekday.int_val, 0);
    EXPECT_EQ(eval_select_mysql("SELECT DAYOFYEAR('2024-12-31')").int_val, 366);
    EXPECT_EQ(eval_select_mysql("SELECT CRC32('123456789')").uint_val, 0xcbf43926u);
    EXPECT_EQ(str(eval_select_mysql("SELECT SUBSTRING_INDEX('a:b:c', ':', -2)")), "b:c");
    EXPECT_EQ(eval_select_pg("SELECT NUM_NONNULLS(1, NULL, 3)").int_val, 2);
    EXPECT_TRUE(eval_select_pg("SELECT LOG(0, 10)").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT ACOS()").is_null());
    EXPECT_TRUE(eval_select_pg("SELECT LOG(1,2,3)").is_null());
}

TEST_F(EvalIntegrationTest, MoreMySQLBuiltins) {
    EXPECT_EQ(eval_select_mysql("SELECT ISNULL(NULL)").int_val, 1);
    EXPECT_EQ(eval_select_mysql("SELECT INTERVAL(5,1,5,10)").int_val, 2);
    EXPECT_EQ(str(eval_select_mysql("SELECT HEX(CHAR(65, NULL, 256))")), "410100");
    EXPECT_EQ(str(eval_select_mysql("SELECT INSERT('abc', 2, 1, 'xy')")), "axyc");
    EXPECT_EQ(str(eval_select_mysql("SELECT LEFT('ébc', 1)")), "é");
    EXPECT_EQ(str(eval_select_mysql("SELECT RIGHT('abé', 1)")), "é");
    EXPECT_TRUE(eval_select_mysql("SELECT LEFT(1, 2)").is_null());
    EXPECT_EQ(str(eval_select_mysql("SELECT INSERT('ébc', 2, 1, 'xy')")), "éxyc");
    EXPECT_EQ(str(eval_select_mysql("SELECT MAKE_SET(5, 'a', 'b', 'c')")), "a,c");
    EXPECT_EQ(str(eval_select_mysql("SELECT EXPORT_SET(5, 'Y', 'N', ',', 4)")), "Y,N,Y,N");
    EXPECT_EQ(str(eval_select_mysql("SELECT QUOTE('abc')")), "'abc'");
    EXPECT_EQ(eval_select_mysql("SELECT FIELD('b','a','b','c')").int_val, 2);
    EXPECT_EQ(eval_select_mysql("SELECT MAKEDATE(2024,60)").date_val, datetime_parse::days_since_epoch(2024,2,29));
    EXPECT_EQ(eval_select_mysql("SELECT LAST_DAY('2024-02-01')").date_val, datetime_parse::days_since_epoch(2024,2,29));
    EXPECT_TRUE(eval_select_mysql("SELECT LAST_DAY('2024-02-31')").is_null());
    for (const auto& test : std::vector<std::pair<const char*, int64_t>>{
             {"SELECT TIME_TO_SEC(SEC_TO_TIME(1234.5))", 1234},
             {"SELECT TIME_TO_SEC(MAKETIME(-1,2,3.5))", -3723},
             {"SELECT TIME_TO_SEC('-01:02:03.5')", -3723},
             {"SELECT TIME_TO_SEC('01:02:03.5')", 3723}}) {
        const auto value = eval_select_mysql(test.first);
        ASSERT_EQ(value.tag, Value::TAG_INT64) << test.first;
        EXPECT_EQ(value.int_val, test.second);
    }
    EXPECT_TRUE(eval_select_mysql("SELECT TIME_TO_SEC('12:00:00x')").is_null());
    EXPECT_EQ(str(eval_select_mysql("SELECT TO_BASE64('abc')")), "YWJj");
    EXPECT_EQ(str(eval_select_mysql("SELECT HEX(FROM_BASE64('YWJj'))")), "616263");
    EXPECT_TRUE(eval_select_mysql("SELECT FROM_BASE64('a===')").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT FROM_BASE64('aGk')").is_null());
}

TEST_F(EvalIntegrationTest, MorePostgreSQLBuiltins) {
    EXPECT_EQ(eval_select_pg("SELECT GCD(1071,462)").int_val, 21);
    EXPECT_EQ(eval_select_pg("SELECT LCM(1071,462)").int_val, 23562);
    EXPECT_EQ(eval_select_pg("SELECT DIV(-9,4)").int_val, -2);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT SIND(30)").double_val, 0.5);
    const auto cosd = eval_select_pg("SELECT COSD(90)");
    ASSERT_EQ(cosd.tag, Value::TAG_DOUBLE);
    EXPECT_DOUBLE_EQ(cosd.double_val, 0.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT TAND(45)").double_val, 1.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT COTD(45)").double_val, 1.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT ASIND(0.5)").double_val, 30.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT ACOSD(-0.5)").double_val, 120.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT ATAND(1)").double_val, 45.0);
    EXPECT_DOUBLE_EQ(eval_select_pg("SELECT ATAN2D(1,1)").double_val, 45.0);
    EXPECT_EQ(str(eval_select_pg("SELECT TO_HEX(255)")), "ff");
    EXPECT_EQ(str(eval_select_pg("SELECT LEFT('ébcd', -2)")), "éb");
    EXPECT_EQ(str(eval_select_pg("SELECT RIGHT('éabcd', -2)")), "bcd");
    EXPECT_EQ(str(eval_select_pg("SELECT ENCODE(DECODE('ff00','hex'),'base64')")), "/wA=");
    EXPECT_EQ(str(eval_select_pg("SELECT ENCODE(DECODE('/wA=','base64'),'hex')")), "ff00");
    EXPECT_EQ(str(eval_select_pg("SELECT ENCODE(DECODE('abc','escape'),'escape')")), "abc");
    EXPECT_TRUE(eval_select_pg("SELECT DECODE('ff0','hex')").is_null());
    EXPECT_EQ(eval_select_pg("SELECT GET_BYTE(DECODE('f1','hex'),0)").int_val, 241);
    EXPECT_EQ(eval_select_pg("SELECT GET_BIT(DECODE('01','hex'),0)").int_val, 1);
    EXPECT_EQ(str(eval_select_pg("SELECT ENCODE(SET_BIT(DECODE('00','hex'),7,1),'hex')")), "80");
    EXPECT_EQ(str(eval_select_pg("SELECT ENCODE(SET_BYTE(DECODE('00','hex'),0,42),'hex')")), "2a");
    EXPECT_EQ(eval_select_pg("SELECT BIT_COUNT(DECODE('ff0f','hex'))").int_val, 12);
    EXPECT_TRUE(eval_select_pg("SELECT GET_BYTE(DECODE('ff','hex'),1)").is_null());
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY_APPEND(ARRAY[1,2],3))").int_val, 3);
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_POSITION(ARRAY_PREPEND(3,ARRAY[1,2]),3)").int_val, 1);
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY_CAT(ARRAY[1,2],ARRAY[3,4]))").int_val, 4);
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY_REMOVE(ARRAY[1,NULL,2,NULL],NULL))").int_val, 2);
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_POSITION(ARRAY_REPLACE(ARRAY[1,2,3],2,5),5)").int_val, 2);
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY_POSITIONS(ARRAY[1,2,1],1))").int_val, 2);
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(TRIM_ARRAY(ARRAY[1,2,3],2))").int_val, 1);
    EXPECT_TRUE(eval_select_pg("SELECT TRIM_ARRAY(ARRAY[1],2)").is_null());
    EXPECT_EQ(eval_select_pg("SELECT MAKE_DATE(2024,2,29)").date_val, datetime_parse::days_since_epoch(2024,2,29));
    EXPECT_TRUE(eval_select_pg("SELECT MAKE_DATE(2023,2,29)").is_null());
    EXPECT_EQ(eval_select_pg("SELECT MAKE_TIME(1,2,3.5)").time_val, 3723500000LL);
}

TEST_F(EvalIntegrationTest, ReviewCorrections) {
    for (const char* q : {"SELECT NOW(3)", "SELECT CURRENT_TIMESTAMP(3)"}) {
        auto value = eval_select_mysql(q);
        ASSERT_EQ(value.tag, Value::TAG_DATETIME) << q;
        EXPECT_EQ(value.datetime_val % 1000, 0);
    }
    for (const char* q : {"SELECT CURRENT_TIME(3)", "SELECT CURTIME(3)"}) {
        auto value = eval_select_mysql(q);
        ASSERT_EQ(value.tag, Value::TAG_TIME) << q;
        EXPECT_EQ(value.time_val % 1000, 0);
    }
    auto pg_now = eval_select_pg("SELECT CURRENT_TIMESTAMP(3)");
    ASSERT_EQ(pg_now.tag, Value::TAG_DATETIME);
    EXPECT_EQ(pg_now.datetime_val % 1000, 0);
    auto pg_time = eval_select_pg("SELECT CURRENT_TIME(3)");
    ASSERT_EQ(pg_time.tag, Value::TAG_TIME);
    EXPECT_EQ(pg_time.time_val % 1000, 0);
    EXPECT_EQ(eval_select_pg("SELECT CURRENT_TIMESTAMP(7)").tag, Value::TAG_DATETIME);
    EXPECT_TRUE(eval_select_mysql("SELECT NOW(7)").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT NOW(1,2)").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT DATE('2026-02-30')").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT WEEKDAY('garbage')").is_null());
    EXPECT_TRUE(eval_select_mysql("SELECT DAYOFYEAR('2024-02-29x')").is_null());
    EXPECT_EQ(eval_select_mysql("SELECT DATE('2024-02-29 12:30:45.123456')").date_val,
              datetime_parse::days_since_epoch(2024,2,29));
    EXPECT_EQ(str(eval_select_mysql("SELECT HEX(LEFT(UNHEX('ff8041'),2))")), "FF80");
    EXPECT_EQ(str(eval_select_mysql("SELECT HEX(RIGHT(UNHEX('ff8041'),2))")), "8041");
    for (const auto& test : std::vector<std::pair<const char*,double>>{
             {"SELECT TRUNC(1.16,2)",1.16}, {"SELECT TRUNC(0.29,2)",0.29},
             {"SELECT TRUNC(-1.169,2)",-1.16}, {"SELECT TRUNC(123.4,-1)",120},
             {"SELECT TRUNC(1.29e-3,4)",0.0012}}) {
        const auto value = eval_select_pg(test.first);
        ASSERT_EQ(value.tag, Value::TAG_DOUBLE) << test.first;
        EXPECT_DOUBLE_EQ(value.double_val, test.second);
    }
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY[[1,2],[3,4]])").int_val, 4);
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_NDIMS(ARRAY[[1,2],[3,4]])").int_val, 2);
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_LENGTH(ARRAY[[1,2],[3,4]],2)").int_val, 2);
    EXPECT_TRUE(eval_select_pg("SELECT CARDINALITY(ARRAY[[1,2],[[3],[4]]])").is_null());
    EXPECT_TRUE(eval_select_pg("SELECT ARRAY_NDIMS(ARRAY[[[1],[2]],[3,4]])").is_null());
    EXPECT_TRUE(eval_select_pg("SELECT CARDINALITY(ARRAY[[1],[2,3]])").is_null());
    Value decimal_args[] = {value_decimal({"12345678901234567890.129", 24}), value_int(2)};
    const auto* trunc = pg_funcs.lookup("TRUNC", 5);
    ASSERT_NE(trunc, nullptr);
    auto truncated = trunc->impl(decimal_args, 2, pg_parser.arena());
    ASSERT_EQ(truncated.tag, Value::TAG_DECIMAL);
    EXPECT_EQ(std::string(truncated.str_val.ptr, truncated.str_val.len), "12345678901234567890.12");
    EXPECT_EQ(eval_select_pg("SELECT ARRAY_POSITION(ARRAY[1,2],1.0)").int_val, 1);
    EXPECT_EQ(eval_select_pg("SELECT CARDINALITY(ARRAY_REMOVE(ARRAY[1,2],1.0))").int_val, 1);
    for (size_t length : {55, 56, 57, 58, 114}) {
        const std::string input(length, 'a');
        const std::string mysql_query = "SELECT TO_BASE64('" + input + "')";
        const std::string pg_query = "SELECT ENCODE(DECODE('" + input + "','escape'),'base64')";
        const auto mysql_encoded = str(eval_select_mysql(mysql_query.c_str()));
        const auto pg_encoded = str(eval_select_pg(pg_query.c_str()));
        ASSERT_FALSE(mysql_encoded.empty());
        EXPECT_EQ(pg_encoded, mysql_encoded + (length % 57 == 0 ? "\n" : ""));
    }
}

TEST_F(EvalIntegrationTest, ExactNumericArrayEquality) {
    const auto* position = pg_funcs.lookup("ARRAY_POSITION", 14);
    const auto* remove = pg_funcs.lookup("ARRAY_REMOVE", 12);
    ASSERT_NE(position, nullptr);
    ASSERT_NE(remove, nullptr);
    auto decimal = [](const char* text) { return value_decimal({text, static_cast<uint32_t>(strlen(text))}); };
    Value element = value_int(9007199254740993LL);
    CompoundValueData data{1, &element, nullptr};
    Value array{};
    array.tag = Value::TAG_ARRAY;
    array.compound_val = &data;
    Value args[] = {array, decimal("9007199254740992")};
    EXPECT_TRUE(position->impl(args, 2, pg_parser.arena()).is_null());
    auto result = remove->impl(args, 2, pg_parser.arena());
    ASSERT_EQ(result.tag, Value::TAG_ARRAY);
    EXPECT_EQ(result.compound_val->count, 1u);
    element = decimal("9007199254740993.00");
    EXPECT_TRUE(position->impl(args, 2, pg_parser.arena()).is_null());
    args[1] = decimal("9007199254740993");
    result = position->impl(args, 2, pg_parser.arena());
    ASSERT_EQ(result.tag, Value::TAG_INT64);
    EXPECT_EQ(result.int_val, 1);
    element = value_int(1);
    args[1] = decimal("+0.00100e3");
    result = position->impl(args, 2, pg_parser.arena());
    ASSERT_EQ(result.tag, Value::TAG_INT64);
    EXPECT_EQ(result.int_val, 1);
    element = value_uint(UINT64_MAX);
    args[1] = decimal("18446744073709551614");
    EXPECT_TRUE(position->impl(args, 2, pg_parser.arena()).is_null());
    args[1] = decimal("18446744073709551615.0");
    EXPECT_EQ(position->impl(args, 2, pg_parser.arena()).tag, Value::TAG_INT64);
}
