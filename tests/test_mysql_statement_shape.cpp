#include <gtest/gtest.h>
#include "sql_parser/emitter.h"
#include "sql_parser/mysql_statement_shape.h"
#include "sql_parser/parser.h"

#include <algorithm>
#include <cstring>
#include <tuple>
#include <vector>

using namespace sql_parser;

namespace {

std::string markers(std::string text) {
    std::replace(text.begin(), text.end(), '?', '\0');
    return text;
}

TEST(MySQLStatementShape, KeepsEveryValueAndDistinguishesLiteralClasses) {
    constexpr std::string_view sql =
        "insert into `T` values(-12, .5, 6e-2, _utf8mb4'a''b', N'c', X'ff', b'01', ?, NULL, TRUE, DEFAULT)";
    const auto shape = scan_mysql_statement_shape(sql, {}, 30);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    EXPECT_EQ(shape.identity.substr(1), markers("insert into `T` values(?, ?, ?, _utf8mb4?, N?, ?, ?, ?, NULL, TRUE, DEFAULT)"));
    const std::string_view spellings[] = {"-12", ".5", "6e-2", "'a''b'", "'c'", "X'ff'", "b'01'", "?"};
    const MySQLSlotClass classes[] = {MySQLSlotClass::integer, MySQLSlotClass::decimal,
        MySQLSlotClass::floating, MySQLSlotClass::string, MySQLSlotClass::string,
        MySQLSlotClass::hex, MySQLSlotClass::bit, MySQLSlotClass::parameter};
    ASSERT_EQ(shape.slots.size(), std::size(spellings));
    for (size_t i = 0; i < shape.slots.size(); ++i) {
        EXPECT_EQ(sql.substr(shape.slots[i].offset, shape.slots[i].length), spellings[i]);
        EXPECT_EQ(shape.slots[i].value_class, classes[i]);
    }
}

TEST(MySQLStatementShape, IdentitySharesLiteralAndParameterSlotsButKeepsArity) {
    const auto literals = scan_mysql_statement_shape("SELECT id FROM t WHERE id IN (1, 200)", {}, 5);
    const auto parameters = scan_mysql_statement_shape("SELECT id FROM t WHERE id IN (?, ?)", {}, 5);
    const auto shorter = scan_mysql_statement_shape("SELECT id FROM t WHERE id IN (?)", {}, 5);
    ASSERT_EQ(literals.status, MySQLShapeStatus::ok);
    ASSERT_EQ(parameters.status, MySQLShapeStatus::ok);
    ASSERT_EQ(shorter.status, MySQLShapeStatus::ok);
    EXPECT_EQ(literals.identity, parameters.identity);
    EXPECT_NE(literals.identity, shorter.identity);
}

TEST(MySQLStatementShape, UsesTheCallersCapacity) {
    const std::string list = "SELECT id FROM t WHERE id IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)";
    auto shape = scan_mysql_statement_shape(list, {}, 17);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    ASSERT_EQ(shape.slots.size(), 17u);
    EXPECT_EQ(list.substr(shape.slots.back().offset, shape.slots.back().length), "17");
    shape = scan_mysql_statement_shape(list, {}, 16);
    EXPECT_EQ(shape.status, MySQLShapeStatus::slot_limit);
    EXPECT_TRUE(shape.identity.empty());
    EXPECT_TRUE(shape.slots.empty());
    EXPECT_EQ(scan_mysql_statement_shape("SELECT id FROM t", {}, 0).status, MySQLShapeStatus::ok);
    EXPECT_EQ(scan_mysql_statement_shape("SELECT 1", {}, 0).status, MySQLShapeStatus::slot_limit);
}

TEST(MySQLStatementShape, TakesQuoteAndEscapeModePerCall) {
    const auto string = scan_mysql_statement_shape(R"(SELECT "a""b", 42)", {}, 4);
    const auto ident = scan_mysql_statement_shape(R"(SELECT "a""b", 42)", {true, true}, 4);
    ASSERT_EQ(string.status, MySQLShapeStatus::ok);
    ASSERT_EQ(ident.status, MySQLShapeStatus::ok);
    EXPECT_EQ(string.slots.size(), 2u);
    EXPECT_EQ(ident.slots.size(), 1u);
    EXPECT_EQ(ident.identity.substr(1), markers(R"(SELECT "a""b", ?)"));

    constexpr std::string_view trailing_slash = R"(SELECT 'a\', 42)";
    EXPECT_EQ(scan_mysql_statement_shape(trailing_slash, {}, 4).status, MySQLShapeStatus::lexical_error);
    const auto no_escapes = scan_mysql_statement_shape(trailing_slash, {false, false}, 4);
    ASSERT_EQ(no_escapes.status, MySQLShapeStatus::ok);
    EXPECT_EQ(no_escapes.slots.size(), 2u);

    const auto default_mode = scan_mysql_statement_shape("SELECT 4", {}, 4);
    const auto modified_mode = scan_mysql_statement_shape("SELECT 4", {false, false}, 4);
    EXPECT_NE(default_mode.identity, modified_mode.identity);
}

TEST(MySQLStatementShape, KeepsOrdinaryCommentsAndRejectsExecutableCommentsAndBatches) {
    const auto comment = scan_mysql_statement_shape("SELECT /* 88 ? */ id FROM t WHERE n = 2; -- 7\n", {}, 4);
    ASSERT_EQ(comment.status, MySQLShapeStatus::ok);
    ASSERT_EQ(comment.slots.size(), 1u);
    EXPECT_TRUE(comment.comments);
    EXPECT_EQ(comment.identity.substr(1), std::string("SELECT /* 88 ? */ id FROM t WHERE n = ") + '\0' + "; -- 7\n");
    EXPECT_EQ(scan_mysql_statement_shape("SELECT id /*! WHERE n = ? */", {}, 4).status,
              MySQLShapeStatus::executable_comment);
    EXPECT_EQ(scan_mysql_statement_shape("SELECT /* note /*! */ 1", {}, 4).status,
              MySQLShapeStatus::executable_comment);
    EXPECT_EQ(scan_mysql_statement_shape("SELECT 1; SELECT 2", {}, 4).status,
              MySQLShapeStatus::multiple_statements);
    EXPECT_EQ(scan_mysql_statement_shape("SELECT 1; /* open", {}, 4).status,
              MySQLShapeStatus::lexical_error);
}

TEST(MySQLStatementShape, DeclinesAmbiguousNumericIdentifiers) {
    for (const auto* sql : {"SELECT 123abc FROM t", "SELECT t.12col FROM t", "SELECT t .12 FROM t",
                           "SELECT db.select.123 FROM db.select", "SELECT.12",
                           "SELECT 0x123part FROM t", "SELECT 0XAB FROM t", "SELECT 0B11 FROM t"}) {
        const auto shape = scan_mysql_statement_shape(sql, {}, 10);
        EXPECT_EQ(shape.status, MySQLShapeStatus::lexical_error) << sql;
        EXPECT_TRUE(shape.identity.empty());
    }
}

TEST(MySQLStatementShape, AnsiQuotedVariableNameDoesNotEscapeItsClosingQuote) {
    constexpr std::string_view sql = R"(SELECT @"a\", 3)";
    const auto shape = scan_mysql_statement_shape(sql, {true, true}, 4);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    ASSERT_EQ(shape.slots.size(), 1u);
    EXPECT_EQ(sql.substr(shape.slots.front().offset, shape.slots.front().length), "3");

    Parser<Dialect::MySQL> parser;
    parser.set_mysql_ansi_quotes(true);
    const auto parsed = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(parsed.ok() && parsed.full_input && parsed.ast);
    EXPECT_TRUE(parsed.has_user_variables);
    const std::string batch = std::string(sql) + "; SELECT 2";
    const auto parsed_batch = parser.parse_all(batch.data(), batch.size());
    EXPECT_EQ(parsed_batch.statements.size(), 2u);
    EXPECT_TRUE(parsed_batch.ok());
}

TEST(MySQLStatementShape, ParsedStatementUsesTheSameQuoteMode) {
    constexpr std::string_view sql = R"(SELECT "a;b", "c\", 3 FROM t)";
    Parser<Dialect::MySQL> parser;
    parser.set_mysql_ansi_quotes(true);
    const auto parsed = parser.parse(sql.data(), sql.size());
    ASSERT_TRUE(parsed.ok() && parsed.full_input && parsed.ast);
    ASSERT_NE(parsed.ast->first_child, nullptr);
    ASSERT_EQ(parsed.ast->first_child->type, NodeType::NODE_SELECT_ITEM_LIST);
    ASSERT_NE(parsed.ast->first_child->first_child, nullptr);
    ASSERT_NE(parsed.ast->first_child->first_child->first_child, nullptr);
    EXPECT_EQ(parsed.ast->first_child->first_child->first_child->type, NodeType::NODE_COLUMN_REF);
    const auto shape = scan_mysql_statement_shape(sql, {true, true}, 4);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    ASSERT_EQ(shape.slots.size(), 1u);
    EXPECT_EQ(sql.substr(shape.slots.front().offset, shape.slots.front().length), "3");

    const auto batch = std::string(sql) + "; SELECT 2";
    const auto parsed_batch = parser.parse_all(batch.data(), batch.size());
    ASSERT_EQ(parsed_batch.statements.size(), 2u);
    for (const auto& stmt : parsed_batch.statements)
        EXPECT_EQ(stmt.result.status, ParseResult::OK);
}

TEST(MySQLStatementShape, ParsedStatementProvidesSourceSlotsAndParameterOrdinals) {
    constexpr std::string_view sql = "SELECT ?, 'it''s ?', id FROM t WHERE id = ?";
    Parser<Dialect::MySQL> parser;
    const auto statement = parse_mysql_statement(parser, sql, {8, 24});
    ASSERT_TRUE(statement.parsed.ok() && statement.parsed.full_input && statement.parsed.ast);
    ASSERT_EQ(statement.shape.slots.size(), 3u);
    EXPECT_EQ(statement.shape.parameter_count, 2u);
    EXPECT_EQ(statement.shape.slots[0].parameter, 1u);
    EXPECT_EQ(statement.shape.slots[1].parameter, 0u);
    EXPECT_EQ(statement.shape.slots[2].parameter, 2u);
    EXPECT_EQ(sql.substr(statement.shape.slots[1].offset, statement.shape.slots[1].length), "'it''s ?'");
}

TEST(MySQLStatementShape, ParsesExplicitLikeEscapeWithBothOperatorForms) {
    for (const auto* sql : {"SELECT id FROM t WHERE name LIKE CONCAT('%', ?, '%') ESCAPE '&' AND id = ?",
                           "SELECT id FROM t WHERE name NOT LIKE ? ESCAPE ? AND id = ?"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser;
        const auto statement = parse_mysql_statement(parser, sql, {8, 48});
        ASSERT_TRUE(statement.parsed.ok() && statement.parsed.full_input && statement.parsed.ast);
        EXPECT_EQ(statement.shape.parameter_count,
                  static_cast<uint32_t>(std::count(sql, sql + std::strlen(sql), '?')));
        Arena arena;
        Emitter<Dialect::MySQL> emitter(arena);
        emitter.emit(statement.parsed.ast);
        const auto emitted = emitter.result();
        EXPECT_EQ(std::string(emitted.ptr, emitted.len), sql);
    }
}

TEST(MySQLStatementShape, ExplicitLikeEscapeRequiresSimpleOperands) {
    for (const auto* sql : {"SELECT id FROM t WHERE name LIKE ? + 1 ESCAPE '?'",
                           "SELECT id FROM t WHERE name NOT LIKE ? ESCAPE '?' + 1",
                           "SELECT id FROM t WHERE name LIKE ? ESCAPE '?' & 1",
                           "SELECT id FROM t WHERE name LIKE ? ESCAPE '?' NOT LIKE '1'",
                           "SELECT id FROM t WHERE name LIKE ? ESCAPE '?' BETWEEN 0 AND 1",
                           "SELECT id FROM t WHERE id = 2 LIKE '0' ESCAPE '!'",
                           "SELECT id FROM t WHERE id LIKE '1' NOT LIKE '1' ESCAPE '!'"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser;
        const auto statement = parse_mysql_statement(parser, sql, {8, 48});
        EXPECT_FALSE(statement.parsed.ok() && statement.parsed.full_input);
    }
    for (const auto* sql : {"SELECT id FROM t WHERE name LIKE ('a' + 1) ESCAPE ('!' + 0)",
                           "SELECT id FROM t WHERE name LIKE ? ESCAPE _utf8mb4'!' COLLATE utf8mb4_bin",
                           "SELECT id FROM t WHERE (id = 2) LIKE '0' ESCAPE '!'",
                           "SELECT id FROM t WHERE name LIKE ? ESCAPE '!' IS TRUE"}) {
        SCOPED_TRACE(sql);
        Parser<Dialect::MySQL> parser;
        const auto statement = parse_mysql_statement(parser, sql, {8, 48});
        EXPECT_TRUE(statement.parsed.ok() && statement.parsed.full_input);
    }
}

TEST(MySQLStatementShape, ParseStopsAtTheTokenBudget) {
    Parser<Dialect::MySQL> parser;
    constexpr auto sql = "SELECT id FROM t WHERE id = 1";
    const auto limited = parse_mysql_statement(parser, sql, {8, 7});
    EXPECT_EQ(limited.shape.status, MySQLShapeStatus::token_limit);
    EXPECT_EQ(limited.parsed.ast, nullptr);
    const auto exact = parse_mysql_statement(parser, sql, {8, 8, false});
    ASSERT_TRUE(exact.parsed.ok() && exact.parsed.full_input && exact.parsed.ast);
    ASSERT_EQ(exact.shape.slots.size(), 1u);
    EXPECT_TRUE(exact.shape.identity.empty());
}

// The text each slot covers, in order.
std::vector<std::string_view> slot_texts(std::string_view sql, const MySQLStatementShape& shape) {
    std::vector<std::string_view> texts;
    for (const auto& slot : shape.slots) texts.push_back(sql.substr(slot.offset, slot.length));
    return texts;
}

using Texts = std::vector<std::string_view>;

TEST(MySQLStatementShape, FoldsAUnaryMinusIntoTheNumericSlot) {
    const auto positive = scan_mysql_statement_shape("UPDATE t SET v=1 WHERE id=5", {}, 4);
    constexpr std::string_view sql = "UPDATE t SET v=1 WHERE id=-5";
    const auto negative = scan_mysql_statement_shape(sql, {}, 4);
    ASSERT_EQ(positive.status, MySQLShapeStatus::ok);
    ASSERT_EQ(negative.status, MySQLShapeStatus::ok);
    EXPECT_EQ(negative.identity, positive.identity);
    EXPECT_EQ(negative.identity.substr(1), markers("UPDATE t SET v=? WHERE id=?"));
    EXPECT_EQ(slot_texts(sql, negative), (Texts{"1", "-5"}));
    EXPECT_EQ(negative.slots.back().value_class, MySQLSlotClass::integer);
    EXPECT_EQ(negative.slots.back().parameter, 0u);
}

TEST(MySQLStatementShape, FoldsAMinusInEveryUnaryContext) {
    // Each statement has one slot, `-5`, and the identity of the same text with `5`.
    for (const std::string prefix : {
            "", "SELECT ", "SELECT (", "SELECT 1,", "SELECT 1=", "SELECT 1<>", "SELECT 1!=",
            "SELECT 1<=>", "SELECT 1<", "SELECT 1>", "SELECT 1<=", "SELECT 1>=", "SET @a:=",
            "SELECT 1+", "SELECT 1*", "SELECT 1/", "SELECT 1%", "SELECT 1&", "SELECT 1|", "SELECT 1^",
            "SELECT 1<<", "SELECT 1>>", "SELECT ~", "SELECT !", "SELECT 1||", "SELECT 1&&",
            "SELECT DISTINCT ", "SELECT ALL ", "SELECT a FROM t WHERE ", "SELECT a FROM t HAVING ",
            "SELECT a FROM t JOIN u ON ", "SELECT a FROM t ORDER BY ", "SELECT 1 AND ", "SELECT 1 OR ",
            "SELECT 1 XOR ", "SELECT NOT ", "SELECT 1 BETWEEN ", "SELECT 1 LIKE ", "SELECT 1 REGEXP ",
            "SELECT 1 IN (", "SELECT 1 DIV ", "SELECT 1 MOD ", "SELECT NOW() + INTERVAL ",
            "SELECT CASE ", "SELECT CASE WHEN ", "SELECT CASE WHEN 1 THEN ", "SELECT CASE WHEN 1 THEN 2 ELSE ",
            "select a from t where "}) {
        const std::string suffix = std::string(" + 0") +
            std::string(std::count(prefix.begin(), prefix.end(), '(') - std::count(prefix.begin(), prefix.end(), ')'), ')');
        const std::string sql = prefix + "-5" + suffix;
        const auto negative = scan_mysql_statement_shape(sql, {}, 4);
        const auto positive = scan_mysql_statement_shape(prefix + "5" + suffix, {}, 4);
        ASSERT_EQ(negative.status, MySQLShapeStatus::ok) << sql;
        ASSERT_EQ(positive.status, MySQLShapeStatus::ok) << sql;
        EXPECT_EQ(negative.identity, positive.identity) << sql;
        ASSERT_FALSE(negative.slots.empty()) << sql;
        const auto& slot = negative.slots[negative.slots.size() - 2];
        EXPECT_EQ(std::string_view(sql).substr(slot.offset, slot.length), "-5") << sql;
        EXPECT_EQ(slot.offset, prefix.size()) << sql;
    }
}

TEST(MySQLStatementShape, KeepsABinaryMinusOutsideTheSlot) {
    for (const auto& [sql, identity, texts] : std::vector<std::tuple<std::string_view, std::string, Texts>>{
            {"SELECT 10-1", "SELECT ?-?", {"10", "1"}},
            {"SELECT 10 - 1", "SELECT ? - ?", {"10", "1"}},
            {"SELECT a-1 FROM t", "SELECT a-? FROM t", {"1"}},
            {"SELECT t.a-1 FROM t", "SELECT t.a-? FROM t", {"1"}},
            {"SELECT `a`-1 FROM t", "SELECT `a`-? FROM t", {"1"}},
            {"SELECT (1)-1", "SELECT (?)-?", {"1", "1"}},
            {"SELECT f(2)-1", "SELECT f(?)-?", {"2", "1"}},
            {"SELECT ?-1", "SELECT ?-?", {"?", "1"}},
            {"SELECT 'a'-1", "SELECT ?-?", {"'a'", "1"}},
            {"SELECT X'01'-1", "SELECT ?-?", {"X'01'", "1"}},
            {"SELECT @a-1", "SELECT @a-?", {"1"}},
            {"SELECT @@sql_mode-1", "SELECT @@sql_mode-?", {"1"}},
            {"SELECT NULL-1", "SELECT NULL-?", {"1"}},
            {"SELECT TRUE-1", "SELECT TRUE-?", {"1"}},
            {"SELECT CASE WHEN 1 THEN 2 END-1", "SELECT CASE WHEN ? THEN ? END-?", {"1", "2", "1"}},
            {"SELECT t.select-1 FROM t", "SELECT t.select-? FROM t", {"1"}},
            {"SELECT t.where -1 FROM t", "SELECT t.where -? FROM t", {"1"}},
            {"SELECT 1.5-1", "SELECT ?-?", {"1.5", "1"}},
            {"SELECT 1e2-1", "SELECT ?-?", {"1e2", "1"}}}) {
        const auto shape = scan_mysql_statement_shape(sql, {}, 4);
        ASSERT_EQ(shape.status, MySQLShapeStatus::ok) << sql;
        EXPECT_EQ(shape.identity.substr(1), markers(identity)) << sql;
        EXPECT_EQ(slot_texts(sql, shape), texts) << sql;
    }
}

TEST(MySQLStatementShape, DoesNotFoldAMinusThatIsNotPartOfALiteral) {
    for (const auto& [sql, identity, texts] : std::vector<std::tuple<std::string_view, std::string, Texts>>{
            // A minus applied to a negation.
            {"SELECT a FROM t WHERE id=- -5", "SELECT a FROM t WHERE id=- -?", {"5"}},
            {"SELECT a FROM t WHERE id=--5", "SELECT a FROM t WHERE id=--?", {"5"}},
            {"SELECT 1--5", "SELECT ?--?", {"1", "5"}},
            {"SELECT 1 - -5", "SELECT ? - -?", {"1", "5"}},
            // Separated from the digits.
            {"SELECT a FROM t WHERE id=- 5", "SELECT a FROM t WHERE id=- ?", {"5"}},
            {"SELECT a FROM t WHERE id=-/* c */5", "SELECT a FROM t WHERE id=-/* c */?", {"5"}},
            // Applied to an expression, a parameter or a non-numeric literal.
            {"SELECT a FROM t WHERE id=-(5)", "SELECT a FROM t WHERE id=-(?)", {"5"}},
            {"SELECT a FROM t WHERE id=-?", "SELECT a FROM t WHERE id=-?", {"?"}},
            {"SELECT a FROM t WHERE id=-'5'", "SELECT a FROM t WHERE id=-?", {"'5'"}},
            {"SELECT a FROM t WHERE id=-X'05'", "SELECT a FROM t WHERE id=-?", {"X'05'"}},
            {"SELECT a FROM t WHERE id=-0x05", "SELECT a FROM t WHERE id=-?", {"0x05"}},
            {"SELECT a FROM t WHERE id=-b'101'", "SELECT a FROM t WHERE id=-?", {"b'101'"}},
            {"SELECT a FROM t WHERE id=-a", "SELECT a FROM t WHERE id=-a", {}}}) {
        const auto shape = scan_mysql_statement_shape(sql, {}, 4);
        ASSERT_EQ(shape.status, MySQLShapeStatus::ok) << sql;
        EXPECT_EQ(shape.identity.substr(1), markers(identity)) << sql;
        EXPECT_EQ(slot_texts(sql, shape), texts) << sql;
    }
    // Followed by whitespace, two dashes start a comment.
    constexpr std::string_view comment = "SELECT a FROM t WHERE id=-- 5\n7";
    const auto shape = scan_mysql_statement_shape(comment, {}, 4);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    EXPECT_TRUE(shape.comments);
    EXPECT_EQ(slot_texts(comment, shape), (Texts{"7"}));
}

TEST(MySQLStatementShape, FoldsTheSignOfZeroDecimalsExponentsAndExtremes) {
    for (const auto& [sql, text, value_class] : std::vector<std::tuple<std::string_view, std::string_view, MySQLSlotClass>>{
            {"SELECT a FROM t WHERE id=-0", "-0", MySQLSlotClass::integer},
            {"SELECT a FROM t WHERE id=-00", "-00", MySQLSlotClass::integer},
            {"SELECT a FROM t WHERE id=-9223372036854775808", "-9223372036854775808", MySQLSlotClass::integer},
            {"SELECT a FROM t WHERE id=-9223372036854775809", "-9223372036854775809", MySQLSlotClass::integer},
            {"SELECT a FROM t WHERE id=-18446744073709551616", "-18446744073709551616", MySQLSlotClass::integer},
            {"SELECT a FROM t WHERE id=-1.25", "-1.25", MySQLSlotClass::decimal},
            {"SELECT a FROM t WHERE id=-.5", "-.5", MySQLSlotClass::decimal},
            {"SELECT a FROM t WHERE id=-5.", "-5.", MySQLSlotClass::decimal},
            {"SELECT a FROM t WHERE id=-1e3", "-1e3", MySQLSlotClass::floating},
            {"SELECT a FROM t WHERE id=-1.5E-3", "-1.5E-3", MySQLSlotClass::floating}}) {
        const auto shape = scan_mysql_statement_shape(sql, {}, 4);
        ASSERT_EQ(shape.status, MySQLShapeStatus::ok) << sql;
        EXPECT_EQ(shape.identity.substr(1), markers("SELECT a FROM t WHERE id=?")) << sql;
        ASSERT_EQ(shape.slots.size(), 1u) << sql;
        EXPECT_EQ(slot_texts(sql, shape).front(), text) << sql;
        EXPECT_EQ(shape.slots.front().value_class, value_class) << sql;
    }
}

TEST(MySQLStatementShape, ParsedStatementKeepsTheUnaryMinusInItsTree) {
    // The tree still applies the minus to the literal; only the slot spans both.
    constexpr std::string_view sql = "SELECT id FROM t WHERE id = -5";
    Parser<Dialect::MySQL> parser;
    const auto statement = parse_mysql_statement(parser, sql, {8, 24});
    ASSERT_TRUE(statement.parsed.ok() && statement.parsed.full_input && statement.parsed.ast);
    ASSERT_EQ(statement.shape.slots.size(), 1u);
    EXPECT_EQ(sql.substr(statement.shape.slots[0].offset, statement.shape.slots[0].length), "-5");
    EXPECT_EQ(statement.shape.identity.substr(1), markers("SELECT id FROM t WHERE id = ?"));
}

}
