#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <utility>
#include <vector>

#include "buffers/ChunkFreeRuns.h"
#include "buffers/ChunkPages.h"
#include "TuringException.h"

using namespace db;

namespace {

constexpr size_t UNIT_BYTES = 4096;
constexpr size_t SPACE_BYTES = 64 * 1024 * 1024;

}

// The index never reads the runs it holds, so they lie in address space reserved and never touched
class ChunkFreeRunsTest : public testing::Test {
protected:
    char* _space {nullptr};

    void SetUp() override {
        _space = static_cast<char*>(ChunkPages::reserve(SPACE_BYTES));
    }

    void TearDown() override {
        ChunkPages::release(_space, SPACE_BYTES);
    }

    char* at(size_t units) const { return _space + units * UNIT_BYTES; }
};

TEST_F(ChunkFreeRunsTest, mergesARunWithTheFreeRunsItTouches) {
    ChunkFreeRuns runs;
    runs.insert(at(0), ChunkFreeRun {4 * UNIT_BYTES, 0});
    runs.insert(at(8), ChunkFreeRun {4 * UNIT_BYTES, 0});
    runs.insert(at(4), ChunkFreeRun {4 * UNIT_BYTES, 0});
    EXPECT_EQ(runs.getBytes(), 12 * UNIT_BYTES);

    char* begin = nullptr;
    ChunkFreeRun run;
    ASSERT_TRUE(runs.takeFirstFit(12 * UNIT_BYTES, begin, run));
    EXPECT_EQ(begin, at(0));
    EXPECT_EQ(run._bytes, 12 * UNIT_BYTES);
    EXPECT_EQ(runs.getBytes(), 0u);
}

TEST_F(ChunkFreeRunsTest, takesTheLowestRunThatHoldsTheRequest) {
    ChunkFreeRuns runs;
    runs.insert(at(100), ChunkFreeRun {16 * UNIT_BYTES, 0});
    runs.insert(at(300), ChunkFreeRun {64 * UNIT_BYTES, 0});
    runs.insert(at(700), ChunkFreeRun {32 * UNIT_BYTES, 0});

    char* begin = nullptr;
    ChunkFreeRun run;
    ASSERT_TRUE(runs.takeFirstFit(20 * UNIT_BYTES, begin, run));
    EXPECT_EQ(begin, at(300));

    ASSERT_TRUE(runs.takeFirstFit(16 * UNIT_BYTES, begin, run));
    EXPECT_EQ(begin, at(100));

    EXPECT_FALSE(runs.takeFirstFit(33 * UNIT_BYTES, begin, run));
}

// 16 and 17 units fall in one bin, so the first run of that bin may be too short for 17
TEST_F(ChunkFreeRunsTest, looksPastAShortRunOfTheRequestsBin) {
    ChunkFreeRuns runs;
    runs.insert(at(100), ChunkFreeRun {16 * UNIT_BYTES, 0});
    runs.insert(at(200), ChunkFreeRun {17 * UNIT_BYTES, 0});
    runs.insert(at(300), ChunkFreeRun {40 * UNIT_BYTES, 0});

    char* begin = nullptr;
    ChunkFreeRun run;
    ASSERT_TRUE(runs.takeFirstFit(17 * UNIT_BYTES, begin, run));
    EXPECT_EQ(begin, at(200));

    runs.insert(at(10), ChunkFreeRun {40 * UNIT_BYTES, 0});
    runs.insert(at(200), ChunkFreeRun {17 * UNIT_BYTES, 0});
    ASSERT_TRUE(runs.takeFirstFit(17 * UNIT_BYTES, begin, run));
    EXPECT_EQ(begin, at(10));
}

TEST_F(ChunkFreeRunsTest, keepsTheEarliestFreeTimeOfAMergedRun) {
    ChunkFreeRuns runs;
    runs.insert(at(0), ChunkFreeRun {UNIT_BYTES, 5});
    runs.insert(at(1), ChunkFreeRun {UNIT_BYTES, 3});
    runs.insert(at(10), ChunkFreeRun {UNIT_BYTES, 4});

    std::vector<std::pair<char*, ChunkFreeRun>> taken;
    runs.takeFreedBy(3, taken);
    ASSERT_EQ(taken.size(), 1u);
    EXPECT_EQ(taken[0].first, at(0));
    EXPECT_EQ(taken[0].second._bytes, 2 * UNIT_BYTES);
    EXPECT_EQ(taken[0].second._freedMilliseconds, 3u);
    EXPECT_EQ(runs.getBytes(), UNIT_BYTES);
}

TEST_F(ChunkFreeRunsTest, takesTheRunsWithinARange) {
    ChunkFreeRuns runs;
    runs.insert(at(0), ChunkFreeRun {UNIT_BYTES, 0});
    runs.insert(at(4), ChunkFreeRun {UNIT_BYTES, 0});
    runs.insert(at(8), ChunkFreeRun {UNIT_BYTES, 0});

    std::vector<std::pair<char*, ChunkFreeRun>> taken;
    runs.takeWithin(at(1), at(8), taken);
    ASSERT_EQ(taken.size(), 1u);
    EXPECT_EQ(taken[0].first, at(4));
    EXPECT_EQ(runs.getBytes(), 2 * UNIT_BYTES);
}

TEST_F(ChunkFreeRunsTest, refusesARunThatOverlapsAFreeRun) {
    ChunkFreeRuns runs;
    runs.insert(at(4), ChunkFreeRun {4 * UNIT_BYTES, 0});

    EXPECT_THROW(runs.insert(at(6), ChunkFreeRun {4 * UNIT_BYTES, 0}), TuringException);
    EXPECT_THROW(runs.insert(at(2), ChunkFreeRun {4 * UNIT_BYTES, 0}), TuringException);
    EXPECT_EQ(runs.getBytes(), 4 * UNIT_BYTES);
}
