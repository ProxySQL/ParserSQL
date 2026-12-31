#include <gtest/gtest.h>
#include "sql_parser/classification_cache.h"
#include "sql_parser/exact_digest_cache.h"
#include "sql_parser/compatible_digest.h"
#include <cstdlib>
#include <stdexcept>
#include <string>

using namespace sql_parser;

namespace {
struct ConstantHash {
    uint64_t operator()(const char*, size_t) const { return 7; }
};

struct ExactArgs {
    char buf[128];
    char* digest_text = nullptr;
    char* first_comment = nullptr;
    uint64_t digest = 0;
};
} // namespace

TEST(ClassificationCache, FieldsContextsCollisionsAndEviction) {
    ClassificationCache<3, ConstantHash> cache;
    cache.configure(4, 256);
    unsigned calls = 0;
    auto get = [&](unsigned field, const char* text, uint32_t context, unsigned value) {
        return cache.get_text(field, text, context, [&] { ++calls; return value; });
    };
    EXPECT_EQ(get(0, "SELECT A", 0, 1), 1u);
    EXPECT_EQ(get(1, "SELECT A", 0, 2), 2u);
    EXPECT_EQ(get(0, "SELECT B", 0, 3), 3u);
    EXPECT_EQ(get(0, "SELECT A", 0, 99), 1u);
    EXPECT_EQ(get(1, "SELECT A", 0, 99), 2u);
    EXPECT_EQ(get(0, "SELECT A", 1, 4), 4u);
    EXPECT_EQ(calls, 4u);
    for (unsigned i = 0; i < 10; ++i) EXPECT_EQ(get(0, "SELECT A", 1, 99), 4u);
    EXPECT_EQ(get(0, "SELECT C", 0, 5), 5u);
    EXPECT_EQ(get(0, "SELECT D", 0, 6), 6u);
    EXPECT_EQ(get(0, "SELECT E", 0, 7), 7u);
    EXPECT_EQ(get(0, "SELECT A", 1, 99), 4u);
    EXPECT_EQ(get(0, "SELECT B", 0, 8), 8u);
    const std::string long_key(200, 'a');
    EXPECT_EQ(get(0, long_key.c_str(), 0, 9), 9u);
    EXPECT_EQ(get(0, long_key.c_str(), 0, 99), 9u);
    cache.configure(0, 256);
    EXPECT_EQ(cache.get(0, "SELECT A", 8, 1, [] { return 10u; }), 10u);
    EXPECT_EQ(cache.get(0, "SELECT A", 8, 1, [] { return 11u; }), 11u);
}

TEST(ClassificationCache, HandlesTruncatedHashesAndRuntimeFieldBounds) {
    ClassificationCache<2, ConstantHash> cache;
    cache.configure(2, 20);
    const std::string text = "SELECT A";
    EXPECT_EQ(cache.get_digest(0, text.c_str(), 123, 6, 0, [] { return 1u; }), 1u);
    EXPECT_EQ(cache.get_text(0, text.c_str(), 0, [] { return 2u; }), 1u);
    EXPECT_EQ(cache.get_text(2, text.c_str(), 0, [] { return 3u; }), 3u);
    EXPECT_EQ(cache.get_text(2, text.c_str(), 0, [] { return 4u; }), 4u);
    EXPECT_EQ(cache.get_text(0, text.c_str(), 0, [] { return 5u; }), 1u);
}

TEST(ExactDigestCache, AdmissionOptionsAndCommentOwnership) {
    ExactDigestCache<bool, 128> cache;
    unsigned calls = 0;
    auto get = [&](const std::string& query, bool lower) {
        ExactArgs result;
        CompatibleDigestOptions opts;
        opts.lowercase = lower;
        cache.get(&result, query.data(), query.size(), [&] { return lower; }, [&] {
            ++calls;
            result.digest_text = CompatibleDigest<Dialect::MySQL>::compute(
                query.data(), query.size(), &result.first_comment, result.buf, opts);
            result.digest = lower ? 10 : 20;
        });
        EXPECT_NE(result.digest_text, nullptr);
        EXPECT_EQ(result.digest, lower ? 10u : 20u);
        std::string digest(result.digest_text);
        std::free(result.first_comment);
        return digest;
    };
    for (unsigned i = 0; i < 3; ++i) EXPECT_EQ(get("SELECT 1", false), "SELECT ?");
    EXPECT_EQ(calls, 2u);
    EXPECT_EQ(get("SELECT 1", true), "select ?");
    EXPECT_EQ(get("SELECT 1", true), "select ?");
    EXPECT_EQ(calls, 3u);
    for (unsigned i = 0; i < 3; ++i) EXPECT_EQ(get("/* hint */ SELECT 1", false), "SELECT ?");
    EXPECT_EQ(calls, 6u);
    cache.configure(0);
    EXPECT_EQ(get("SELECT 1", true), "select ?");
    EXPECT_EQ(get("SELECT 1", true), "select ?");
    EXPECT_EQ(calls, 8u);
}

TEST(ExactDigestCache, ChecksEntireTextOnFingerprintCollision) {
    ExactDigestCache<unsigned, 128, 1> cache;
    auto get = [&](const std::string& query, uint64_t hash) {
        ExactArgs result;
        cache.get(&result, query.data(), query.size(), [] { return 0u; }, [&] {
            std::strcpy(result.buf, query.c_str());
            result.digest_text = result.buf;
            result.digest = hash;
        });
        EXPECT_STREQ(result.digest_text, query.c_str());
        EXPECT_EQ(result.digest, hash);
    };
    for (unsigned i = 0; i < 3; ++i) get("SELECT * FROM aaa WHERE x=1", 1);
    get("SELECT * FROM bbb WHERE x=1", 2);
    get("SELECT * FROM aaa WHERE x=1", 1);
}

TEST(ExactDigestCache, InvalidatesFailedReplacement) {
    ExactDigestCache<bool, 128> cache;
    unsigned calls = 0;
    auto get = [&](bool lower, bool throw_during_store = false) {
        ExactArgs result;
        bool computed = false;
        const char query[] = "SELECT 1";
        cache.get(&result, query, sizeof(query) - 1, [&] {
            if (computed && throw_during_store) {
                throw std::runtime_error("context unavailable");
            }
            return lower;
        }, [&] {
            computed = true;
            ++calls;
            std::strcpy(result.buf, lower ? "select ?" : "SELECT ?");
            result.digest_text = result.buf;
            result.digest = lower ? 10 : 20;
        });
        EXPECT_EQ(result.digest, lower ? 10u : 20u);
        EXPECT_STREQ(result.digest_text, lower ? "select ?" : "SELECT ?");
    };
    get(false);
    get(false);
    get(false);
    EXPECT_EQ(calls, 2u);
    EXPECT_THROW(get(true, true), std::runtime_error);
    get(false);
    get(false);
    EXPECT_EQ(calls, 4u);
}
