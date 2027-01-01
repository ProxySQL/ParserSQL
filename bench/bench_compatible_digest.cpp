// Standalone comparison of the SIMD and scalar compatible-digest paths.
#include "sql_parser/compatible_digest.h"
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

using namespace sql_parser;

namespace {
using Clock = std::chrono::steady_clock;

std::vector<std::string> make_queries(const std::string& workload) {
    std::mt19937 rng(42);
    std::vector<std::string> queries;
    for (size_t i = 0; i < 8192; ++i) {
        std::string value;
        const size_t length = 32 + rng() % 2017;
        const char* alphabet = workload == "decimal" ? "0123456789" :
            workload == "identifier" ? "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_0123456789" :
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 ";
        const size_t alphabet_size = std::char_traits<char>::length(alphabet);
        if (workload == "short") {
            queries.emplace_back("SELECT " + std::to_string(rng() % 10000));
            continue;
        }
        value.reserve(length);
        for (size_t j = 0; j < length; ++j) value += alphabet[rng() % alphabet_size];
        if (workload == "literal") queries.emplace_back("SELECT '" + value + "'");
        else if (workload == "identifier") queries.emplace_back("SELECT A" + value + " FROM t");
        else queries.emplace_back("SELECT 9" + value);
    }
    std::shuffle(queries.begin(), queries.end(), rng);
    return queries;
}

template <Dialect D>
void run(const char* dialect, const std::string& workload, const std::vector<std::string>& queries) {
    CompatibleDigestOptions opts;
    opts.lowercase = workload == "identifier";
    std::vector<char> buffer(4096);
    auto run_batch = [&] {
        for (const auto& query : queries) {
            char* comment = nullptr;
            char* digest = CompatibleDigest<D>::compute_full(query.data(), query.size(), &comment,
                buffer.data(), buffer.size(), opts);
            if (!digest) std::exit(1);
            if (digest != buffer.data()) std::free(digest);
            std::free(comment);
        }
    };
    run_batch();
    const auto start = Clock::now();
    size_t repetitions = 0;
    double seconds;
    do {
        run_batch();
        ++repetitions;
        seconds = std::chrono::duration<double>(Clock::now() - start).count();
    } while (seconds < 0.5);
    std::cout << dialect << ',' << workload << ',' << std::fixed << std::setprecision(1)
              << queries.size() * repetitions / seconds << '\n';
}
} // namespace

int main() {
    std::cout << "dialect,workload,queries_per_second\n";
    for (const std::string workload : {"short", "literal", "decimal", "identifier"}) {
        const auto queries = make_queries(workload);
        run<Dialect::MySQL>("MySQL", workload, queries);
        run<Dialect::PostgreSQL>("PostgreSQL", workload, queries);
    }
}
