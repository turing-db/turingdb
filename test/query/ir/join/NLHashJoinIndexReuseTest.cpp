#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>


#include "NLHashJoinIndex.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t ROW_COUNT = 10000;

void indexDistinctKeys(NLHashJoinIndex& index) {
    index.addRows(ROW_COUNT);

    for (size_t row = 0; row < ROW_COUNT; row++) {
        index.openGroup(row, row * 0x9E3779B97F4A7C15ull);
    }
}

}

TEST(NLHashJoinIndexReuseTest, rebuildsInTheArraysItKeptAcrossAClear) {
    NLHashJoinIndex index;
    indexDistinctKeys(index);
    index.clear();

    const AllocationCounter allocations;
    indexDistinctKeys(index);

    EXPECT_EQ(allocations.getCount(), 0u);
    EXPECT_EQ(index.getRowCount(), ROW_COUNT);

    for (size_t row = 0; row < ROW_COUNT; row++) {
        const uint64_t hash = row * 0x9E3779B97F4A7C15ull;

        size_t group = index.getFirstGroup(hash);
        while (group != NLHashJoinIndex::noRow && group != row) {
            group = index.getNextGroup(group);
        }

        ASSERT_EQ(group, row);
    }
}
