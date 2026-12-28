#include "sql_parser/arena.h"

#include <gtest/gtest.h>

#include <limits>

using sql_parser::Arena;

TEST(ArenaBudget, InitialBlockRespectsSmallerBudget) {
    Arena arena(64, 16);
    ASSERT_NE(arena.allocate(16), nullptr);
    EXPECT_EQ(arena.allocate(8), nullptr);
    EXPECT_EQ(arena.bytes_used(), 16u);

    arena.reset();
    EXPECT_EQ(arena.bytes_used(), 0u);
    EXPECT_EQ(arena.allocate(24), nullptr);
    ASSERT_NE(arena.allocate(16), nullptr);
    EXPECT_EQ(arena.allocate(8), nullptr);
}

TEST(ArenaBudget, ZeroBudgetRemainsEmptyAfterReset) {
    Arena arena(64, 0);
    EXPECT_EQ(arena.allocate(1), nullptr);
    EXPECT_EQ(arena.bytes_used(), 0u);
    arena.reset();
    arena.reset();
    EXPECT_EQ(arena.allocate(1), nullptr);
    EXPECT_EQ(arena.bytes_used(), 0u);
}

TEST(ArenaBudget, ZeroBlockSizeCanAllocateWithinBudgetAndReset) {
    Arena arena(0, 16);
    ASSERT_NE(arena.allocate(8), nullptr);
    ASSERT_NE(arena.allocate(8), nullptr);
    EXPECT_EQ(arena.allocate(1), nullptr);
    EXPECT_EQ(arena.bytes_used(), 16u);
    arena.reset();
    EXPECT_EQ(arena.bytes_used(), 0u);
    ASSERT_NE(arena.allocate(8), nullptr);
    ASSERT_NE(arena.allocate(8), nullptr);
    EXPECT_EQ(arena.allocate(1), nullptr);
}

TEST(ArenaBudget, ZeroBlockSizeAndBudgetCanReset) {
    Arena arena(0, 0);
    EXPECT_EQ(arena.allocate(1), nullptr);
    arena.reset();
    EXPECT_EQ(arena.allocate(1), nullptr);
    EXPECT_EQ(arena.bytes_used(), 0u);
}

TEST(ArenaBudget, RejectsAlignmentOverflowWithoutConsumingBudget) {
    Arena arena(16, 32);
    EXPECT_EQ(arena.allocate(std::numeric_limits<size_t>::max()), nullptr);
    EXPECT_EQ(arena.bytes_used(), 0u);
    ASSERT_NE(arena.allocate(16), nullptr);
    ASSERT_NE(arena.allocate(16), nullptr);
    EXPECT_EQ(arena.allocate(1), nullptr);
}

TEST(ArenaBudget, RejectsUsedSizeOverflowAndPreservesExistingAllocation) {
    Arena arena(16, std::numeric_limits<size_t>::max());
    auto* first = static_cast<unsigned char*>(arena.allocate(8));
    ASSERT_NE(first, nullptr);
    first[0] = 42;

    EXPECT_EQ(arena.allocate(std::numeric_limits<size_t>::max() - 7), nullptr);
    EXPECT_EQ(arena.bytes_used(), 8u);
    EXPECT_EQ(first[0], 42);
    ASSERT_NE(arena.allocate(8), nullptr);
    EXPECT_EQ(arena.bytes_used(), 16u);
}

TEST(ArenaBudget, RejectsBlockHeaderOverflowWithoutConsumingBudget) {
    Arena arena(16, std::numeric_limits<size_t>::max());
    EXPECT_EQ(arena.allocate(std::numeric_limits<size_t>::max() - 7), nullptr);
    EXPECT_EQ(arena.bytes_used(), 0u);
    ASSERT_NE(arena.allocate(16), nullptr);
    EXPECT_EQ(arena.bytes_used(), 16u);
}

TEST(ArenaBudget, RejectsInitialBlockHeaderOverflow) {
    const size_t largest = std::numeric_limits<size_t>::max();
    EXPECT_THROW({ Arena arena(largest, largest); }, std::bad_alloc);
}
