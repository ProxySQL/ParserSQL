#include <gtest/gtest.h>
#include "sql_parser/mysql_string_literal.h"

using namespace sql_parser;
using namespace std::string_literals;

TEST(MySQLStringLiteralTest, DecodesEscapesToExactBytes) {
    EXPECT_EQ(decode_mysql_string_literal(R"sql('\0\b\n\r\t\Z\'\"\\\q\%\_')sql", {}),
              "\0\b\n\r\t\x1a'\"\\q\\%\\_"s);
    EXPECT_EQ(decode_mysql_string_literal("''", {}), ""s);
}

TEST(MySQLStringLiteralTest, UsesTheSuppliedLexicalMode) {
    EXPECT_EQ(decode_mysql_string_literal(R"sql('a''b\n\')sql", {false, false}), "a'b\\n\\"s);
    EXPECT_EQ(decode_mysql_string_literal(R"sql("a""b\n")sql", {}), "a\"b\n"s);
    EXPECT_EQ(decode_mysql_string_literal(R"sql("a""b\n")sql", {false, false}), "a\"b\\n"s);
    EXPECT_FALSE(decode_mysql_string_literal(R"sql("a""b\n")sql", {true, true}));
    EXPECT_FALSE(decode_mysql_string_literal(R"sql("a""b\n")sql", {false, true}));
    EXPECT_EQ(decode_mysql_string_literal(R"sql('a''b\n')sql", {true, true}), "a'b\n"s);
}

TEST(MySQLStringLiteralTest, RequiresExactlyOneQuotedToken) {
    for (const std::string_view token : {"", "'", "'a\"", "'a' 'b'", "'a'junk'", "'a\\'",
                                         "'a''", "`a`", "_utf8mb4'a'", "N'a'"}) {
        EXPECT_FALSE(decode_mysql_string_literal(token, {})) << token;
    }
}

TEST(MySQLStringLiteralTest, DecodesIntroducedStringSlotsWithoutCharsetConversion) {
    constexpr std::string_view sql = R"sql(SELECT _Utf8MB4'é\0', N'é', _binary'é')sql";
    const auto shape = scan_mysql_statement_shape(sql, {}, 3);
    ASSERT_EQ(shape.status, MySQLShapeStatus::ok);
    EXPECT_EQ(shape.identity.substr(1), "SELECT _Utf8MB4\0, N\0, _binary\0"s);
    ASSERT_EQ(shape.slots.size(), 3u);
    const std::string expected[] = {"é\0"s, "é", "é"};
    for (size_t i = 0; i < shape.slots.size(); ++i) {
        const auto& slot = shape.slots[i];
        ASSERT_EQ(slot.value_class, MySQLSlotClass::string);
        EXPECT_EQ(decode_mysql_string_literal(sql.substr(slot.offset, slot.length), {}), expected[i]);
    }
}

// The count-only walk callers use to size a string slot without decoding it:
// the bytes the literal denotes, under either backslash mode, and no count for
// a non-ASCII byte or a malformed body.
TEST(MySQLStringLiteralTest, AsciiByteCountRequiresAscii) {
    const auto count = [](std::string_view raw, bool backslash_escapes) {
        return detail::decode_mysql_string_body<true>(raw, '\'', backslash_escapes, [](char) {});
    };
    constexpr std::string_view raw = R"sql(a''b\0\%\_)sql";
    EXPECT_EQ(count(raw, true), 8u);
    EXPECT_FALSE(count("\\", true));
    EXPECT_FALSE(count("\xc3\xa9", true));
    EXPECT_FALSE(count("\\\xc3\xa9", true));
    EXPECT_EQ(count(raw, false), 9u);
    EXPECT_EQ(count("\\", false), 1u);
}
