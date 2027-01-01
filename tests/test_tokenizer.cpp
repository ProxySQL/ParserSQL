#include <gtest/gtest.h>
#include "sql_parser/tokenizer.h"
#include <vector>

using namespace sql_parser;

// ========== MySQL Tokenizer Tests ==========

class MySQLTokenizerTest : public ::testing::Test {
protected:
    Tokenizer<Dialect::MySQL> tok;
};

TEST_F(MySQLTokenizerTest, SimpleSelect) {
    const char* sql = "SELECT * FROM users;";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_SELECT);

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_ASTERISK);

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_FROM);

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_IDENTIFIER);
    EXPECT_EQ(t.text.len, 5u);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "users");

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_SEMICOLON);

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_EOF);
}

TEST_F(MySQLTokenizerTest, CaseInsensitiveKeywords) {
    const char* sql = "select FROM";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(MySQLTokenizerTest, BacktickIdentifier) {
    const char* sql = "`my table`";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_IDENTIFIER);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "my table");
}

TEST_F(MySQLTokenizerTest, SingleQuotedString) {
    const char* sql = "'hello world'";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_STRING);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "hello world");
}

TEST_F(MySQLTokenizerTest, IntegerLiteral) {
    const char* sql = "42";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_INTEGER);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "42");
}

TEST_F(MySQLTokenizerTest, FloatLiteral) {
    const char* sql = "3.14";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_FLOAT);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "3.14");
}

TEST_F(MySQLTokenizerTest, ComparisonOperators) {
    const char* sql = "= != < > <= >=";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_EQUAL);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_NOT_EQUAL);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_LESS);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_GREATER);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_LESS_EQUAL);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_GREATER_EQUAL);
}

TEST_F(MySQLTokenizerTest, DiamondNotEqual) {
    const char* sql = "<>";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_NOT_EQUAL);
}

TEST_F(MySQLTokenizerTest, AtVariables) {
    const char* sql = "@myvar @@global_var";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_USER_VARIABLE);
    EXPECT_EQ(std::string(t.source.ptr, t.source.len), "@myvar");

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_DOUBLE_AT);

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_IDENTIFIER);
}

TEST_F(MySQLTokenizerTest, LosslessLiteralTokens) {
    struct LiteralCase {
        const char* sql;
        TokenType type;
        const char* text;
    };
    const LiteralCase cases[] = {
        {"1", TokenType::TK_INTEGER, "1"},
        {"1.25", TokenType::TK_FLOAT, "1.25"},
        {".25", TokenType::TK_FLOAT, ".25"},
        {"1.", TokenType::TK_FLOAT, "1."},
        {"1e3", TokenType::TK_FLOAT, "1e3"},
        {"1.2E-3", TokenType::TK_FLOAT, "1.2E-3"},
        {"0xCAFE", TokenType::TK_HEX_LITERAL, "0xCAFE"},
        {"X'CAFE'", TokenType::TK_HEX_LITERAL, "X'CAFE'"},
        {"0b101", TokenType::TK_BIT_LITERAL, "0b101"},
        {"B'101'", TokenType::TK_BIT_LITERAL, "B'101'"},
        {"'a''b'", TokenType::TK_STRING, "a''b"},
        {"\"a\\\"b\"", TokenType::TK_STRING, "a\\\"b"},
        {"NULL", TokenType::TK_NULL, "NULL"},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.sql);
        tok.reset(tc.sql, strlen(tc.sql));
        Token t = tok.next_token();
        EXPECT_EQ(t.type, tc.type);
        EXPECT_EQ(std::string(t.text.ptr, t.text.len), tc.text);
        EXPECT_EQ(std::string(t.source.ptr, t.source.len), tc.sql);
        EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
    }
}

TEST_F(MySQLTokenizerTest, UserVariableIsOneLosslessToken) {
    const char* cases[] = {
        "@plain", "@with.dot", "@with$dollar", "@'quoted-name'",
        "@\"quoted-name\"", "@`quoted-name`", "@'a''b'", "@`a``b`",
        "@'back\\\\slash'",
    };

    for (const char* sql : cases) {
        SCOPED_TRACE(sql);
        tok.reset(sql, strlen(sql));
        Token t = tok.next_token();
        EXPECT_EQ(t.type, TokenType::TK_USER_VARIABLE);
        EXPECT_EQ(std::string(t.source.ptr, t.source.len), sql);
        EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
    }

    tok.reset("@@session.sql_mode", strlen("@@session.sql_mode"));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_DOUBLE_AT);
}

TEST_F(MySQLTokenizerTest, MalformedLosslessTokensAreErrors) {
    const char* cases[] = {
        "0x", "0xGG", "0xCAFG", "0b", "0b2", "0b102",
        "X'", "X'GG'", "X'CAFE", "B'", "B'2'", "B'101",
        "1e", "1e+", "1.2E-", "'unterminated", "\"unterminated",
        "@'unterminated", "@\"unterminated", "@`unterminated",
    };

    for (const char* sql : cases) {
        SCOPED_TRACE(sql);
        tok.reset(sql, strlen(sql));
        EXPECT_EQ(tok.next_token().type, TokenType::TK_ERROR);
        EXPECT_TRUE(tok.has_error());
    }
}

TEST_F(MySQLTokenizerTest, DoubleDashRequiresFollowingWhitespaceOrControl) {
    const char* sql = "SELECT 1--@x";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_INTEGER);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_MINUS);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_MINUS);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_USER_VARIABLE);
    EXPECT_TRUE(tok.has_user_variables());

    sql = "SELECT 1-- @x\n";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_INTEGER);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
    EXPECT_FALSE(tok.has_user_variables());

    const char control_sql[] = "SELECT 1--\x7f@x\n";
    tok.reset(control_sql, sizeof(control_sql) - 1);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_INTEGER);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
    EXPECT_FALSE(tok.has_user_variables());
}

TEST_F(MySQLTokenizerTest, UnterminatedBlockCommentIsAnError) {
    const char* sql = "SELECT @x /* unterminated";
    tok.reset(sql, strlen(sql));
    while (tok.next_token().type != TokenType::TK_EOF) {}
    EXPECT_TRUE(tok.has_error());
}

TEST_F(MySQLTokenizerTest, MariaDBExecutableCommentsExposeUserVariables) {
    const char* cases[] = {
        "/*M!100100 SET @x=1 */",
        "/*M! SET @x=1 */",
    };
    for (const char* sql : cases) {
        SCOPED_TRACE(sql);
        tok.reset(sql, strlen(sql));
        while (tok.next_token().type != TokenType::TK_EOF) {}
        EXPECT_TRUE(tok.has_user_variables());
    }
}

TEST_F(MySQLTokenizerTest, Placeholder) {
    const char* sql = "?";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_QUESTION);
}

TEST_F(MySQLTokenizerTest, ColonEqual) {
    const char* sql = ":=";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_COLON_EQUAL);
}

TEST_F(MySQLTokenizerTest, LineComment) {
    const char* sql = "SELECT -- this is a comment\nFROM";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(MySQLTokenizerTest, HashComment) {
    const char* sql = "SELECT # comment\nFROM";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(MySQLTokenizerTest, BlockComment) {
    const char* sql = "SELECT /* comment */ FROM";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(MySQLTokenizerTest, PeekDoesNotConsume) {
    const char* sql = "SELECT FROM";
    tok.reset(sql, strlen(sql));

    Token peeked = tok.peek();
    EXPECT_EQ(peeked.type, TokenType::TK_SELECT);

    Token consumed = tok.next_token();
    EXPECT_EQ(consumed.type, TokenType::TK_SELECT);

    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(MySQLTokenizerTest, EmptyInput) {
    tok.reset("", 0);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
}

TEST_F(MySQLTokenizerTest, WhitespaceOnly) {
    const char* sql = "   \t\n\r  ";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
}

TEST_F(MySQLTokenizerTest, QualifiedIdentifier) {
    const char* sql = "myschema.orders";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_IDENTIFIER); // myschema
    EXPECT_EQ(tok.next_token().type, TokenType::TK_DOT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_IDENTIFIER); // orders
}

// ========== PostgreSQL Tokenizer Tests ==========

class PgSQLTokenizerTest : public ::testing::Test {
protected:
    Tokenizer<Dialect::PostgreSQL> tok;
};

TEST_F(PgSQLTokenizerTest, DoubleQuotedIdentifier) {
    const char* sql = "\"my table\"";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_IDENTIFIER);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "my table");
}

TEST_F(PgSQLTokenizerTest, DollarQuotedString) {
    const char* sql = "$$hello world$$";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_STRING);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "hello world");
}

TEST_F(PgSQLTokenizerTest, DoubleColonCast) {
    const char* sql = "::";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_DOUBLE_COLON);
}

TEST_F(PgSQLTokenizerTest, PositionalParam) {
    const char* sql = "$1 $23";
    tok.reset(sql, strlen(sql));

    Token t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_DOLLAR_NUM);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "$1");

    t = tok.next_token();
    EXPECT_EQ(t.type, TokenType::TK_DOLLAR_NUM);
    EXPECT_EQ(std::string(t.text.ptr, t.text.len), "$23");
}

TEST_F(PgSQLTokenizerTest, NestedBlockComment) {
    const char* sql = "SELECT /* outer /* inner */ still comment */ FROM";
    tok.reset(sql, strlen(sql));

    EXPECT_EQ(tok.next_token().type, TokenType::TK_SELECT);
    EXPECT_EQ(tok.next_token().type, TokenType::TK_FROM);
}

TEST_F(PgSQLTokenizerTest, NoHashComment) {
    // PostgreSQL treats # as an operator, not a comment.
    const char* sql = "#";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.next_token().type, TokenType::TK_PG_OPERATOR);
}

// A quoted user-variable name follows the string rules of its delimiter:
// '...' and "..." take backslash escapes only in the default escape mode,
// `...` never does (it is an identifier). MySQL 8.4 reads @'a\' as the
// variable a\ under NO_BACKSLASH_ESCAPES, and @`a\` as a\ in both modes.
TEST(MySQLTokenizerEscapeMode, QuotedUserVariableNamesFollowTheDelimiterRules) {
    struct Case { const char* sql; bool escapes; TokenType type; const char* text; };
    const Case cases[] = {
        {R"(@'a\')", true, TokenType::TK_ERROR, nullptr},
        {R"(@"a\")", true, TokenType::TK_ERROR, nullptr},
        {R"(@`a\`)", true, TokenType::TK_USER_VARIABLE, R"(a\)"},
        {R"(@'a\')", false, TokenType::TK_USER_VARIABLE, R"(a\)"},
        {R"(@"a\")", false, TokenType::TK_USER_VARIABLE, R"(a\)"},
        {R"(@`a\`)", false, TokenType::TK_USER_VARIABLE, R"(a\)"},
        {R"(@'a\'b')", true, TokenType::TK_USER_VARIABLE, R"(a\'b)"},
        {R"(@"a\"b")", true, TokenType::TK_USER_VARIABLE, R"(a\"b)"},
        {"@'a''b'", false, TokenType::TK_USER_VARIABLE, "a''b"},
        {"@`a``b`", true, TokenType::TK_USER_VARIABLE, "a``b"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(std::string(c.sql) + (c.escapes ? " escapes" : " no escapes"));
        Tokenizer<Dialect::MySQL> tok;
        tok.set_mysql_backslash_escapes(c.escapes);
        tok.reset(c.sql, strlen(c.sql));
        const Token t = tok.next_token();
        EXPECT_EQ(t.type, c.type);
        if (c.text) {
            EXPECT_EQ(std::string(t.text.ptr, t.text.len), c.text);
            EXPECT_EQ(std::string(t.source.ptr, t.source.len), c.sql);
            EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
        }
    }
}

// The mode survives reset(): it is a property of the tokenizer, not of one input.
TEST(MySQLTokenizerEscapeMode, ModeSurvivesReset) {
    Tokenizer<Dialect::MySQL> tok;
    tok.set_mysql_backslash_escapes(false);
    const char* sql = R"('a\')";
    for (int i = 0; i < 2; ++i) {
        tok.reset(sql, strlen(sql));
        EXPECT_EQ(tok.next_token().type, TokenType::TK_STRING);
        EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
    }
    EXPECT_FALSE(tok.mysql_backslash_escapes());
}

// ProxySQL #6630: UTF-8 identifiers must be single tokens, including when
// adjacent ASCII bytes spell a SQL operation.
template <Dialect D>
static void check_utf8_identifiers() {
    for (const char* sql : {"café", "日本語", "éDROP", "starté", "a😀z"}) {
        Tokenizer<D> lexer;
        lexer.reset(sql, strlen(sql));
        Token token = lexer.next_token();
        EXPECT_EQ(token.type, TokenType::TK_IDENTIFIER) << sql;
        EXPECT_EQ(std::string(token.text.ptr, token.text.len), sql);
        EXPECT_EQ(lexer.next_token().type, TokenType::TK_EOF);
        EXPECT_FALSE(lexer.has_error());
    }
    for (const char* sql : {"\x80", "\xc0\xaf", "\xed\xa0\x80", "\xf4\x90\x80\x80", "a\xe2\x82"}) {
        Tokenizer<D> lexer;
        lexer.reset(sql, strlen(sql));
        EXPECT_EQ(lexer.next_token().type, TokenType::TK_ERROR);
        EXPECT_TRUE(lexer.has_error());
    }
}
TEST_F(MySQLTokenizerTest, Utf8Identifiers) { check_utf8_identifiers<Dialect::MySQL>(); }
TEST_F(PgSQLTokenizerTest, Utf8Identifiers) { check_utf8_identifiers<Dialect::PostgreSQL>(); }

TEST_F(MySQLTokenizerTest, ExecutableCommentProvenanceAndReset) {
    for (const std::string sql : {"/*!40101 SELECT 1 */ SELECT 1", "SELECT 1 /*M! + 1 */"}) {
        tok.reset(sql.data(), sql.size());
        while (tok.next_token().type != TokenType::TK_EOF) {}
        EXPECT_TRUE(tok.has_executable_comments()) << sql;
    }
    for (const std::string sql : {"SELECT '/*! x */', `/*M! x */`", "SELECT 1 /* ordinary */"}) {
        tok.reset(sql.data(), sql.size());
        while (tok.next_token().type != TokenType::TK_EOF) {}
        EXPECT_FALSE(tok.has_executable_comments()) << sql;
    }
    Tokenizer<Dialect::PostgreSQL> pg;
    const std::string sql = "SELECT 1 /* outer /*! nested */ end */";
    pg.reset(sql.data(), sql.size());
    while (pg.next_token().type != TokenType::TK_EOF) {}
    EXPECT_FALSE(pg.has_executable_comments());
}

TEST_F(MySQLTokenizerTest, ConsumedEndAndCommentTracking) {
    const char* sql = "  1 /*c*/ + 2";
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.consumed_token_end(), sql);
    tok.peek();
    EXPECT_EQ(tok.consumed_token_end(), sql);
    tok.skip();
    EXPECT_EQ(tok.consumed_token_end(), sql + 3);
    tok.peek();
    EXPECT_EQ(tok.consumed_token_end(), sql + 3);
    EXPECT_TRUE(tok.has_comments());
    tok.next_token();
    EXPECT_EQ(tok.consumed_token_end(), strstr(sql, "+") + 1);
    tok.reset(sql, strlen(sql));
    EXPECT_EQ(tok.consumed_token_end(), sql);
    EXPECT_FALSE(tok.has_comments());
}

TEST(TokenizerVectorizedStrings, LongQuotedStringsKeepDialectEscapeSemantics) {
    for (size_t len : {15u, 16u, 31u, 32u, 47u, 48u, 49u, 63u, 64u, 65u, 128u}) {
        std::string prefix(len, 'x');
        std::string tail(80, 'y');
        std::string content = prefix + "''" + tail;
        std::string query = "'" + content + "'";
        // Supply exactly the input bytes, with no trailing terminator.
        std::vector<char> input(query.begin(), query.end());
        Tokenizer<Dialect::MySQL> mysql;
        Tokenizer<Dialect::PostgreSQL> pg;
        auto check = [](auto& tok, const std::vector<char>& bytes, const std::string& expected) {
            tok.reset(bytes.data(), bytes.size());
            const Token token = tok.next_token();
            EXPECT_EQ(token.type, TokenType::TK_STRING);
            EXPECT_EQ(std::string(token.text.ptr, token.text.len), expected);
            EXPECT_EQ(token.source.len, bytes.size());
            EXPECT_EQ(tok.next_token().type, TokenType::TK_EOF);
        };
        check(mysql, input, content);
        check(pg, input, content);

        content = prefix + "\\'" + tail;
        query = "'" + content + "'";
        input.assign(query.begin(), query.end());
        check(mysql, input, content);
        query = "E'" + content + "'";
        input.assign(query.begin(), query.end());
        check(pg, input, content);

        content = prefix + "\\" + tail;
        query = "'" + content + "'";
        input.assign(query.begin(), query.end());
        mysql.set_mysql_backslash_escapes(false);
        check(mysql, input, content);
        check(pg, input, content);
        content = prefix + "\"\"" + tail;
        query = "\"" + content + "\"";
        input.assign(query.begin(), query.end());
        check(mysql, input, content);

        query = "'" + prefix + tail;
        input.assign(query.begin(), query.end());
        pg.reset(input.data(), input.size());
        EXPECT_EQ(pg.next_token().type, TokenType::TK_ERROR);
    }
}

TEST(TokenizerVectorizedStrings, QuotedScanStopsAtEveryVectorLane) {
    for (char delimiter : {'\'', '"', '`'}) {
        for (char special : {delimiter, '\\'}) {
            for (size_t offset = 0; offset < 96; ++offset) {
                std::vector<char> input(96, '\xC3');
                input[offset] = special;
                EXPECT_EQ(detail::skip_quoted_bytes(input.data(), input.data() + input.size(), delimiter),
                          input.data() + offset);
            }
        }
        const std::vector<char> input(95, '\xC3');
        EXPECT_EQ(detail::skip_quoted_bytes(input.data(), input.data() + input.size(), delimiter),
                  input.data() + input.size());
    }
}
