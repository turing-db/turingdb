#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class CollectedListsPerStepMemoryTest : public CallV3Test {
};

// 200,000 groups of 5 values: the values, their groups and positions, the group table and
// the lists of one step, 41 MB
TEST_F(CollectedListsPerStepMemoryTest, keepsTheListsOfOneStepAtATime) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS i RETURN i % 200000 AS g, size(collect(i)) AS n", sink);

    EXPECT_EQ(sink.getRowCount(), 200000u);
    EXPECT_LT(sink.getGrowthSinceStart(), 47 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
