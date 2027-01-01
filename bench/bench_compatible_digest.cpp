// Standalone comparison of the SIMD and scalar compatible-digest paths.
#include "sql_parser/compatible_digest.h"
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

using namespace sql_parser;

namespace {
using Clock = std::chrono::steady_clock;

double thread_cpu_seconds() {
    timespec ts;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) {
        std::cerr << "Cannot read thread CPU time\n";
        std::exit(1);
    }
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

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

std::vector<std::string> load_corpus(const char* path) {
    std::ifstream input(path);
    std::vector<std::string> queries;
    std::string hex;
    while (std::getline(input, hex)) {
        if (hex.size() % 2 || hex.find_first_not_of("0123456789abcdef") != std::string::npos) {
            std::cerr << "Invalid corpus input in " << path << '\n';
            std::exit(1);
        }
        std::string query;
        query.reserve(hex.size() / 2);
        for (size_t i = 0; i < hex.size(); i += 2) {
            const auto nibble = [](char ch) { return ch <= '9' ? ch - '0' : ch - 'a' + 10; };
            query += static_cast<char>(16 * nibble(hex[i]) + nibble(hex[i + 1]));
        }
        queries.push_back(std::move(query));
    }
    if (!input.eof() || queries.empty()) {
        std::cerr << "Cannot read corpus " << path << '\n';
        std::exit(1);
    }
    std::mt19937 rng(42);
    std::shuffle(queries.begin(), queries.end(), rng);
    return queries;
}

template <Dialect D>
void run(const char* dialect, const std::string& workload, const std::vector<std::string>& queries,
         bool lowercase = false, double duration = 0.5) {
    CompatibleDigestOptions opts;
    opts.lowercase = lowercase;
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
    const double cpu_start = thread_cpu_seconds();
    const auto start = Clock::now();
    size_t repetitions = 0;
    double seconds;
    do {
        run_batch();
        ++repetitions;
        seconds = std::chrono::duration<double>(Clock::now() - start).count();
    } while (seconds < duration);
    const double cpu_seconds = thread_cpu_seconds() - cpu_start;
    size_t input_bytes = 0;
    for (const auto& query : queries) input_bytes += query.size();
    std::cout << dialect << ',' << workload << ',' << std::fixed << std::setprecision(1)
              << queries.size() * repetitions / seconds << ',' << queries.size() * repetitions / cpu_seconds
              << ',' << queries.size() << ',' << input_bytes << '\n';
}
} // namespace

int main(int argc, char** argv) {
    std::cout << "dialect,workload,queries_per_second,queries_per_cpu_second,corpus_queries,corpus_bytes\n";
    if (argc == 5 && std::string(argv[1]) == "profile") {
        const std::string dialect = argv[2];
        const std::string mode = argv[4];
        if ((dialect != "mysql" && dialect != "pgsql") || (mode != "lowercase" && mode != "original")) {
            std::cerr << "Invalid profile dialect or case mode\n";
            return 1;
        }
        const auto queries = load_corpus(argv[3]);
        const bool lowercase = mode == "lowercase";
        const char* workload = lowercase ? "corpus_lowercase" : "corpus";
        if (dialect == "mysql") run<Dialect::MySQL>("MySQL", workload, queries, lowercase, 15.0);
        else run<Dialect::PostgreSQL>("PostgreSQL", workload, queries, lowercase, 15.0);
        return 0;
    }
    if (argc == 3) {
        const auto mysql = load_corpus(argv[1]);
        const auto pgsql = load_corpus(argv[2]);
        for (bool lowercase : {false, true}) {
            const char* workload = lowercase ? "corpus_lowercase" : "corpus";
            run<Dialect::MySQL>("MySQL", workload, mysql, lowercase, 2.0);
            run<Dialect::PostgreSQL>("PostgreSQL", workload, pgsql, lowercase, 2.0);
        }
        return 0;
    }
    if (argc != 1) {
        std::cerr << "Usage: " << argv[0] << " [mysql.hex pgsql.hex]\n"
                  << "       " << argv[0] << " profile mysql|pgsql corpus.hex lowercase|original\n";
        return 1;
    }
    for (const std::string workload : {"short", "literal", "decimal", "identifier"}) {
        const auto queries = make_queries(workload);
        run<Dialect::MySQL>("MySQL", workload, queries, workload == "identifier");
        run<Dialect::PostgreSQL>("PostgreSQL", workload, queries, workload == "identifier");
    }
}
