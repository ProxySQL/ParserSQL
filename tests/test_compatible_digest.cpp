#include <gtest/gtest.h>
#include "sql_parser/compatible_digest.h"
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

using namespace sql_parser;

namespace {
using OwnedText = std::unique_ptr<char, decltype(&std::free)>;

template <Dialect D>
void check_digest(const std::string& sql, const char* expected,
                  const char* expected_comment = nullptr,
                  const CompatibleDigestOptions& opts = {}) {
    using Digester = CompatibleDigest<D>;
    // The byte beyond the supplied length is not part of the query.
    const std::string backing = sql + 'i';
    for (bool allocate : {false, true}) {
        std::vector<char> buffer(Digester::buffer_size(sql.size(), opts), '\x7f');
        char* first_comment = nullptr;
        char* result = Digester::compute(backing.data(), sql.size(), &first_comment,
                                         allocate ? nullptr : buffer.data(), opts);
        OwnedText owned_comment(first_comment, &std::free);
        OwnedText owned_result(allocate ? result : nullptr, &std::free);
        ASSERT_NE(result, nullptr);
        if (!allocate) { EXPECT_EQ(result, buffer.data()); }
        EXPECT_STREQ(result, expected) << sql;
        EXPECT_STREQ(first_comment, expected_comment) << sql;
    }
}
} // namespace

TEST(CompatibleDigest, SharedNormalization) {
    for (const auto& test : std::vector<std::pair<std::string, const char*>>{
             {"SELECT 1", "SELECT ?"},
             {" SELECT\t a, b FROM t ; ", "SELECT a,b FROM t"},
             {"SELECT 1; SELECT 2;", "SELECT ?; SELECT ?"},
             {"SELECT * FROM t WHERE id IN (1,2,3,4,5)", "SELECT * FROM t WHERE id IN (?,?,?,...)"},
             {"SELECT 'it''s'", "SELECT ?"},
             {"", ""}}) {
        check_digest<Dialect::MySQL>(test.first, test.second);
        check_digest<Dialect::PostgreSQL>(test.first, test.second);
    }
}

TEST(CompatibleDigest, DialectSpecificNormalization) {
    check_digest<Dialect::MySQL>("SELECT `Col` FROM `T` WHERE a = 0x1F", "SELECT `Col` FROM `T` WHERE a = ?");
    check_digest<Dialect::MySQL>("SAVEPOINT my_name", "SAVEPOINT ?");
    check_digest<Dialect::PostgreSQL>("SELECT $$a 'b'$$, a::varchar(10), \"Col\" FROM \"T\"", "SELECT ?,a,\"Col\" FROM \"T\"");
    check_digest<Dialect::PostgreSQL>("SELECT TRUE, FALSE, ARRAY[1,2,3]", "SELECT ?,?,?");
}

TEST(CompatibleDigest, OptionsAndComments) {
    check_digest<Dialect::MySQL>("/* hint */ SELECT 1", "SELECT ?", " hint ");
    check_digest<Dialect::PostgreSQL>("/* hint */ SELECT 1", "SELECT ?", " hint ");
    CompatibleDigestOptions opts;
    opts.lowercase = true;
    opts.replace_null = true;
    opts.replace_number = true;
    opts.grouping_limit = 0;
    check_digest<Dialect::MySQL>("SELECT NULL, C12 FROM T1", "select ?,c? from t?", nullptr, opts);
    check_digest<Dialect::PostgreSQL>("SELECT NULL, C12 FROM T1", "select ?,c? from t?", nullptr, opts);
    opts.keep_comment = true;
    check_digest<Dialect::PostgreSQL>("/**//**/SELECT 1", "/**/ /**/ select ?", "", opts);
}

TEST(CompatibleDigest, LongSpansAndBoundedInput) {
    const std::string identifier(100, 'A');
    const std::string number(96, '9');
    const std::string literal = std::string(80, 'x') + "''" + std::string(90, 'y');
    const std::string sql = "SELECT " + identifier + ", '" + literal + "', " + number;
    const std::string expected = "select " + std::string(100, 'a') + ",?,?";
    CompatibleDigestOptions opts;
    opts.lowercase = true;
    check_digest<Dialect::MySQL>(sql, expected.c_str(), nullptr, opts);
    check_digest<Dialect::PostgreSQL>(sql, expected.c_str(), nullptr, opts);
    check_digest<Dialect::PostgreSQL>("SELECT a::", "SELECT a::");

    char query[] = {'S','E','L','E','C','T',' ','1'};
    char digest[sizeof(query) + 1];
    char* comment = nullptr;
    ASSERT_EQ(CompatibleDigest<Dialect::MySQL>::compute(query, sizeof(query), &comment, digest, opts), digest);
    EXPECT_STREQ(digest, "select ?");
    EXPECT_EQ(comment, nullptr);
    ASSERT_EQ(CompatibleDigest<Dialect::PostgreSQL>::compute(query, sizeof(query), &comment, digest, opts), digest);
    EXPECT_STREQ(digest, "select ?");
    EXPECT_EQ(comment, nullptr);
}

TEST(CompatibleDigest, UnterminatedMySQLCommentAndInvalidOptions) {
    check_digest<Dialect::MySQL>("/* unfinished", "", " unfinished");
    CompatibleDigestOptions opts;
    opts.grouping_limit = -1;
    char* comment = nullptr;
    EXPECT_EQ(CompatibleDigest<Dialect::MySQL>::buffer_size(8, opts), 0u);
    EXPECT_EQ(CompatibleDigest<Dialect::MySQL>::compute("SELECT 1", 8, &comment, nullptr, opts), nullptr);
    EXPECT_EQ(comment, nullptr);
}

TEST(CompatibleDigest, ShortDecimalSpansAndNondecimalFallback) {
    for (size_t length = 1; length <= 70; ++length) {
        SCOPED_TRACE(length);
        const std::string number(length, '9');
        const std::string sql = "SELECT c FROM t WHERE id=" + number;
        check_digest<Dialect::MySQL>(sql, "SELECT c FROM t WHERE id=?");
        check_digest<Dialect::PostgreSQL>(sql, "SELECT c FROM t WHERE id=?");
    }
    check_digest<Dialect::MySQL>("SELECT 12.5, 1e-3, 0xFF", "SELECT ?,?,?");
    check_digest<Dialect::PostgreSQL>("SELECT 12.5, 1e-3, 0xFF", "SELECT ?,?,?");
}

TEST(CompatibleDigest, VectorWordAndNumericBoundaries) {
    CompatibleDigestOptions opts;
    opts.lowercase = true;
    for (size_t length = 16; length < 80; ++length) {
        SCOPED_TRACE(length);
        const std::string word = std::string(length, 'A') + "Z09_X";
        const std::string normalized = std::string(length, 'a') + "z09_x";
        const std::string number(length, '9');
        const std::string sql = "SELECT " + word + "," + number + "e-3," + number + ".5," + number;
        const std::string expected = "select " + normalized + ",?,?,?";
        check_digest<Dialect::MySQL>(sql, expected.c_str(), nullptr, opts);
        check_digest<Dialect::PostgreSQL>(sql, expected.c_str(), nullptr, opts);
    }
    for (size_t length = 500; length < 550; ++length) {
        SCOPED_TRACE(length);
        const std::string sql = "SELECT " + std::string(length, 'A') + "Z09_X FROM T";
        const std::string expected = "select " + std::string(length, 'a') + "z09_x from t";
        check_digest<Dialect::MySQL>(sql, expected.c_str(), nullptr, opts);
        check_digest<Dialect::PostgreSQL>(sql, expected.c_str(), nullptr, opts);
    }
}

TEST(CompatibleDigest, SeparatorsAfterRemovedTokens) {
    check_digest<Dialect::MySQL>("SELECT a# comment\n FROM t", "SELECT a FROM t");
    check_digest<Dialect::MySQL>("SELECT a-- comment\n FROM t", "SELECT a FROM t");
    check_digest<Dialect::PostgreSQL>("SELECT a-- comment\n FROM t", "SELECT a FROM t");
    check_digest<Dialect::PostgreSQL>("SELECT $$x $$ FROM t", "SELECT ? FROM t");
    check_digest<Dialect::PostgreSQL>("SELECT $$$$ FROM t", "SELECT ? FROM t");
}

namespace {
template <Dialect D>
void check_full_digest(const std::string& sql, CompatibleDigestOptions opts, bool fits = false) {
    char* legacy_comment = nullptr;
    auto reference = opts;
    reference.max_query_length = static_cast<int>(sql.size());
    OwnedText expected(CompatibleDigest<D>::compute(sql.data(), sql.size(), &legacy_comment, nullptr, reference), &std::free);
    OwnedText expected_comment(legacy_comment, &std::free);
    ASSERT_NE(expected, nullptr);
    for (size_t capacity : {size_t(0), size_t(1024), size_t(4096)}) {
        std::vector<char> buffer(capacity, '\x7f');
        char* comment = nullptr;
        char* actual = CompatibleDigest<D>::compute_full(sql.data(), sql.size(), &comment,
            capacity ? buffer.data() : nullptr, capacity, opts);
        OwnedText owned(actual == buffer.data() ? nullptr : actual, &std::free);
        OwnedText owned_comment(comment, &std::free);
        ASSERT_NE(actual, nullptr);
        EXPECT_STREQ(expected.get(), actual) << "capacity=" << capacity << " SQL bytes=" << sql.size();
        EXPECT_STREQ(expected_comment.get(), comment);
        if (fits && capacity >= 1024 && !opts.keep_comment) EXPECT_EQ(actual, buffer.data());
    }
}
}

TEST(CompatibleDigest, FullDigestGrowsAndGroupsBeforeExpansion) {
    std::string list = "SELECT id FROM t WHERE id IN (";
    std::string rows = "INSERT INTO t VALUES ";
    for (int i = 0; i < 50000; ++i) {
        list += "1,";
        rows += "(1,2,3,4,5),";
    }
    list += "2) AND f()";
    rows += "(1,2,3,4,5) ON DUPLICATE KEY UPDATE x=2";
    CompatibleDigestOptions opts;
    opts.max_query_length = 32;
    check_full_digest<Dialect::MySQL>(list, opts, true);
    check_full_digest<Dialect::PostgreSQL>(list, opts, true);
    check_full_digest<Dialect::MySQL>(rows, opts, true);
    check_full_digest<Dialect::PostgreSQL>(rows, opts, true);
    const auto long_identifier = "SELECT " + std::string(200000, 'a') + " FROM t";
    check_full_digest<Dialect::MySQL>(long_identifier, opts);
    check_full_digest<Dialect::PostgreSQL>(long_identifier, opts);
}

TEST(CompatibleDigest, FullDigestPreservesLexicalStateAcrossBoundaries) {
    CompatibleDigestOptions opts;
    opts.max_query_length = 16;
    for (bool comments : {false, true}) {
        opts.keep_comment = comments;
        for (bool lowercase : {false, true}) {
            opts.lowercase = lowercase;
            const std::string prefix = "SELECT " + std::string(1012, 'A');
            const std::string query = prefix + ", '" + std::string(3500, 'x') + "', " + std::string(5000, '9') +
                " /*" + std::string(900, 'c') + "*/ FROM t WHERE id IN (1, 2, 3, 4, 5)";
            check_full_digest<Dialect::MySQL>(query, opts);
            check_full_digest<Dialect::PostgreSQL>(query, opts);
            check_full_digest<Dialect::PostgreSQL>("SELECT \"" + std::string(5000, 'A') + "\" FROM t", opts);
        }
    }
}

TEST(CompatibleDigest, FullDigestPreservesRepeatedBlockComments) {
    CompatibleDigestOptions opts;
    opts.keep_comment = true;
    for (int count : {3, 100, 200, 300, 1000}) {
        std::string sql = "DELETE FROM t WHERE ";
        std::string expected = sql;
        for (int i = 0; i < count; ++i) {
            sql += "/*x*/1 OR ";
            expected += "/*x*/ ? OR ";
        }
        sql += "1";
        expected += "?";
        for (size_t capacity : {size_t(0), size_t(128), size_t(1024), size_t(4096)}) {
            std::vector<char> buffer(capacity, '\x7f');
            for (auto dialect : {Dialect::MySQL, Dialect::PostgreSQL}) {
                char* comment = nullptr;
                char* result = dialect == Dialect::MySQL
                    ? CompatibleDigest<Dialect::MySQL>::compute_full(sql.data(), sql.size(), &comment, buffer.data(), capacity, opts)
                    : CompatibleDigest<Dialect::PostgreSQL>::compute_full(sql.data(), sql.size(), &comment, buffer.data(), capacity, opts);
                OwnedText owned(result == buffer.data() ? nullptr : result, &std::free);
                OwnedText owned_comment(comment, &std::free);
                ASSERT_NE(result, nullptr);
                EXPECT_STREQ(expected.c_str(), result) << "count=" << count << " capacity=" << capacity;
                EXPECT_STREQ("x", comment);
            }
        }
    }
}
