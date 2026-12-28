// Engine limits: evaluation, planning and execution never depend on how full
// an arena is, never return an empty result or NULL for an error, and stay
// within a worker's stack for every statement the parser accepts.
#include <gtest/gtest.h>
#include "sql_engine/session.h"
#include "sql_engine/local_txn.h"
#include "sql_engine/mutable_data_source.h"
#include "sql_engine/in_memory_catalog.h"
#include "sql_engine/plan_builder.h"
#include "sql_engine/optimizer.h"
#include "sql_parser/emitter.h"
#include "sql_engine/operators/set_op_op.h"
#include "sql_engine/thread_pool.h"

#include <pthread.h>

#include <algorithm>
#include <cstring>
#include <chrono>
#include <functional>
#include <thread>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using namespace sql_engine;
using namespace sql_parser;

namespace {

std::string separated(const std::string& separator, const std::string& item, size_t n) {
    std::string out = item;
    for (size_t i = 1; i < n; ++i) { out += separator; out += item; }
    return out;
}

std::string nest(const std::string& open, const std::string& core, const std::string& close, size_t n) {
    std::string out;
    for (size_t i = 0; i < n; ++i) out += open;
    out += core;
    for (size_t i = 0; i < n; ++i) out += close;
    return out;
}

void on_small_stack(const std::function<void()>& fn) {
    struct Job { const std::function<void()>* fn; std::exception_ptr error; };
    Job job{&fn, nullptr};
    pthread_attr_t attr;
    ASSERT_EQ(pthread_attr_init(&attr), 0);
#if defined(__SANITIZE_ADDRESS__)
    const size_t stack = 8 * 512 * 1024;
#else
    const size_t stack = 512 * 1024;
#endif
    ASSERT_EQ(pthread_attr_setstacksize(&attr, stack), 0);
    pthread_t thread;
    ASSERT_EQ(pthread_create(&thread, &attr, [](void* p) -> void* {
        auto* j = static_cast<Job*>(p);
        try { (*j->fn)(); } catch (...) { j->error = std::current_exception(); }
        return nullptr;
    }, &job), 0);
    pthread_attr_destroy(&attr);
    ASSERT_EQ(pthread_join(thread, nullptr), 0);
    if (job.error) std::rethrow_exception(job.error);
}

// A table `a (x int)` with rows x = 1 .. rows.
class EngineSafety : public ::testing::Test {
protected:
    Arena data{65536, 64u << 20};
    InMemoryCatalog catalog;
    std::unique_ptr<InMemoryMutableDataSource> source;
    std::unique_ptr<LocalTransactionManager> txn;
    std::unique_ptr<Session<Dialect::MySQL>> session;

    void make(size_t rows) {
        catalog.add_table("", "a", {{"x", SqlType::make_int(), true}});
        const TableInfo* table = catalog.get_table(StringRef{"a", 1});
        std::vector<Row> initial;
        for (size_t i = 1; i <= rows; ++i) {
            Row r = make_row(data, 1);
            r.set(0, value_int(static_cast<int64_t>(i)));
            initial.push_back(r);
        }
        source = std::make_unique<InMemoryMutableDataSource>(table, data, std::move(initial));
        txn = std::make_unique<LocalTransactionManager>(data);
        txn->register_source("a", source.get());
        session = std::make_unique<Session<Dialect::MySQL>>(catalog, *txn);
        session->add_mutable_data_source("a", source.get());
    }

    int64_t count(const std::string& sql) {
        ResultSet rs = session->execute_query(sql.c_str());
        EXPECT_EQ(rs.row_count(), 1u) << sql.substr(0, 80);
        return rs.row_count() ? rs.rows[0].get(0).int_val : -1;
    }
};

} // namespace

// A chain longer than the evaluator's inline spine, evaluated for every one
// of 20,000 rows: the query arena fills, and no row may be lost to it.
TEST_F(EngineSafety, LongChainsEvaluateForEveryRow) {
    make(20000);
    EXPECT_EQ(count("SELECT count(*) FROM a WHERE x" + separated("", " + 0", 40) + " >= 0"), 20000);
    EXPECT_EQ(count("SELECT count(*) FROM a WHERE x" + separated("", " - 0", 200) + " > 19990"), 10);
}

// More than kMaxLeftDeepRun EXCEPTs make one node over all operands: the
// plan folds them left to right.
TEST_F(EngineSafety, LongExceptChainsFoldLeftToRight) {
    make(20);
    std::string sql = "SELECT x FROM a";
    for (int i = 1; i <= 17; ++i) sql += " EXCEPT SELECT x FROM a WHERE x = " + std::to_string(i);
    ResultSet rs = session->execute_query(sql.c_str());
    ASSERT_EQ(rs.row_count(), 3u);
    std::vector<int64_t> values;
    for (const auto& row : rs.rows) values.push_back(row.get(0).int_val);
    std::sort(values.begin(), values.end());
    EXPECT_EQ(values, (std::vector<int64_t>{18, 19, 20}));
}

// A statement the engine cannot run is an error, not an empty result.
TEST_F(EngineSafety, UnrunnableStatementsAreErrors) {
    make(3);
    EXPECT_THROW(session->execute_query("SELECT FROM WHERE"), std::runtime_error);
    EXPECT_THROW(session->execute_query("SELECT x FROM a FOR UPDATE OF a"), std::runtime_error);
}

// Out-of-range integer arithmetic is the server's error, not NULL and not a
// wrapped value; a chain is evaluated as written.
TEST_F(EngineSafety, IntegerOverflowIsAnError) {
    make(1);
    try {
        session->execute_query(("SELECT 9223372036854775807 + 1 + -1" + separated("", " + 0", 30) + " FROM a").c_str());
        ADD_FAILURE() << "no error";
    } catch (const std::runtime_error& e) {
        EXPECT_STREQ(e.what(), "BIGINT value is out of range");
    }
    ResultSet rs = session->execute_query(("SELECT 9223372036854775807 + (1 + -1)" + separated("", " + 0", 30) + " FROM a").c_str());
    ASSERT_EQ(rs.row_count(), 1u);
    EXPECT_EQ(rs.rows[0].get(0).int_val, INT64_MAX);
    EXPECT_THROW(session->execute_query("SELECT x * 4611686018427387904 * 2 FROM a"), std::runtime_error);
}

// A statement that fails while it runs leaves no implicit transaction open
// and keeps none of its changes.
TEST_F(EngineSafety, FailedStatementRollsBackItsImplicitTransaction) {
    make(3);
    EXPECT_THROW(session->execute_statement("UPDATE a SET x = x * 4611686018427387904 * 2"), std::runtime_error);
    EXPECT_FALSE(session->in_transaction());
    EXPECT_EQ(count("SELECT COUNT(*) FROM a WHERE x IN (1, 2, 3)"), 3);
    const DmlResult ok = session->execute_statement("UPDATE a SET x = x + 10");
    EXPECT_TRUE(ok.success) << ok.error_message;
    EXPECT_FALSE(session->in_transaction());
    EXPECT_EQ(count("SELECT COUNT(*) FROM a WHERE x IN (11, 12, 13)"), 3);
}

// Folding `1 + NULL` leaves a NULL literal that emits as NULL, never as an
// empty operand (`x = `).
TEST_F(EngineSafety, FoldedNullEmitsAsNull) {
    make(1);
    const char* sql = "SELECT x FROM a WHERE x = 1 + NULL";
    Parser<Dialect::MySQL> parser;
    auto result = parser.parse(sql, std::strlen(sql));
    ASSERT_TRUE(result.ok());
    PlanBuilder<Dialect::MySQL> builder(catalog, parser.arena());
    PlanNode* plan = builder.build(result.ast);
    ASSERT_NE(plan, nullptr);
    FunctionRegistry<Dialect::MySQL> functions;
    functions.register_builtins();
    Optimizer<Dialect::MySQL> optimizer(catalog, functions);
    plan = optimizer.optimize(plan, parser.arena());
    const PlanNode* filter = plan;
    while (filter && filter->type != PlanNodeType::FILTER) filter = filter->left;
    ASSERT_NE(filter, nullptr);
    Arena out;
    Emitter<Dialect::MySQL> emitter(out);
    emitter.emit(filter->filter.expr);
    EXPECT_EQ(std::string(emitter.result().ptr, emitter.result().len), "x = NULL");
}

// Statements nested beyond the engine's limit are refused with an error on a
// worker-sized stack; at the limit they run there.
TEST_F(EngineSafety, DeepStatementsAreRefusedNotCrashed) {
    make(3);
    const std::vector<std::string> too_deep = {
        "SELECT x FROM a WHERE " + nest("(", "x = 1", ")", 100),
        "SELECT x" + separated("", " IS NULL", 200) + " FROM a",
        "SELECT x FROM a WHERE x BETWEEN " + nest("(1 BETWEEN ", "1", " AND 1)", 70) + " AND 3",
        "SELECT " + nest("coalesce(", "x", ")", 100) + " FROM a",
        // alternating operators stay left-deep, one plan level a link
        "SELECT x FROM a" + [] { std::string s; for (int i = 0; i < 2000; ++i) s += i % 2 ? " UNION SELECT x FROM a" : " UNION ALL SELECT x FROM a"; return s; }(),
        "SELECT 1 FROM a AS t0" + separated("", " JOIN a AS t ON 1", 2000),
    };
    for (const auto& sql : too_deep) {
        SCOPED_TRACE(sql.substr(0, 60));
        bool refused = false;
        on_small_stack([&] {
            try { session->execute_query(sql.c_str()); } catch (const std::runtime_error&) { refused = true; }
        });
        EXPECT_TRUE(refused);
    }
    const std::vector<std::string> at_the_limit = {
        "SELECT x FROM a WHERE " + nest("(", "x = 1", ")", 55),
        "SELECT x" + separated("", " IS NULL", 55) + " FROM a",
        "SELECT " + nest("coalesce(", "x", ")", 55) + " FROM a",
        "SELECT x FROM a" + separated("", " UNION ALL SELECT x FROM a", 1000),
        "SELECT x" + separated("", " + x", 2000) + " FROM a",
    };
    for (const auto& sql : at_the_limit) {
        SCOPED_TRACE(sql.substr(0, 60));
        on_small_stack([&] { (void)session->execute_query(sql.c_str()); });
    }
}

// x IN (SELECT ... WHERE x IN (SELECT ...)) plans and runs.
TEST_F(EngineSafety, NestedInSubqueries) {
    make(5);
    ResultSet rs;
    on_small_stack([&] {
        rs = session->execute_query("SELECT x FROM a WHERE x IN (SELECT x FROM a WHERE x IN (SELECT x FROM a WHERE x > 3))");
    });
    EXPECT_EQ(rs.row_count(), 2u);
}

// However small the arena, planning and executing either work or fail with an
// error: never a null pointer followed.
TEST_F(EngineSafety, ArenaExhaustionIsAnError) {
    make(3);
    const char* queries[] = {
        "SELECT x FROM a UNION SELECT x FROM a EXCEPT SELECT x FROM a WHERE x = 1",
        "SELECT a.x FROM a JOIN a AS b ON a.x = b.x WHERE a.x > 1 ORDER BY a.x LIMIT 2",
        "SELECT x FROM a WHERE x IN (SELECT x FROM a WHERE x IN (SELECT x FROM a))",
        "SELECT count(*), max(x) FROM a GROUP BY x HAVING count(*) > 0",
    };
    for (const char* sql : queries) {
        for (size_t bytes = 256; bytes <= 64 * 1024; bytes += 256) {
            ParserConfig config;
            config.arena_block_size = config.arena_max_size = bytes;
            Parser<Dialect::MySQL> parser(config);
            auto result = parser.parse(sql, std::strlen(sql));
            if (!result.ok()) continue;
            try {
                PlanBuilder<Dialect::MySQL> builder(catalog, parser.arena());
                PlanNode* plan = builder.build(result.ast);
                if (!plan) continue;
                FunctionRegistry<Dialect::MySQL> functions;
                functions.register_builtins();
                PlanExecutor<Dialect::MySQL> executor(functions, catalog, parser.arena());
                executor.add_mutable_data_source("a", source.get());
                (void)executor.execute(plan);
            } catch (const std::exception&) {
                // refused cleanly
            }
        }
    }
}

// MySQL joins up to 61 tables; with every clause on top the plan still runs
// (as deep as the engine plans), giving what the same query over 2 tables
// gives.
TEST_F(EngineSafety, SixtyOneTableJoinWithEveryClause) {
    make(3);
    const auto query = [](int tables) {
        std::string sql = "SELECT DISTINCT t0.x FROM a AS t0";
        for (int i = 1; i < tables; ++i)
            sql += " JOIN a AS t" + std::to_string(i) + " ON t" + std::to_string(i) + ".x = t0.x";
        return sql + " WHERE t0.x > 0 GROUP BY t0.x HAVING t0.x > 0 ORDER BY t0.x LIMIT 2";
    };
    ResultSet two = session->execute_query(query(2).c_str());
    ResultSet sixty_one;
    on_small_stack([&] { sixty_one = session->execute_query(query(61).c_str()); });
    EXPECT_EQ(sixty_one.row_count(), two.row_count());
    EXPECT_THROW(session->execute_query(query(200).c_str()), std::runtime_error);
}

namespace {
// An operator whose open() fails at once, and one whose open() is slow and
// then writes to itself: a parallel open must not return (and let the slow
// one be destroyed) before both are done.
struct FailingOpen : Operator {
    void open() override { throw std::runtime_error("open failed"); }
    bool next(Row&) override { return false; }
    void close() override {}
};
struct SlowOpen : Operator {
    int opened = 0;
    void open() override {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        opened = 1;
    }
    bool next(Row&) override { return false; }
    void close() override {}
};
} // namespace

TEST(EngineParallelOpen, AFailingBranchWaitsForTheOther) {
    ThreadPool pool(2);
    for (bool use_pool : {true, false}) {
        auto failing = std::make_unique<FailingOpen>();
        auto slow = std::make_unique<SlowOpen>();
        {
            SetOpOperator op(failing.get(), slow.get(), SET_OP_UNION, true, true, use_pool ? &pool : nullptr);
            EXPECT_THROW(op.open(), std::runtime_error);
        }
        EXPECT_EQ(slow->opened, 1);  // finished before open() rethrew
    }
}
