#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class CollectGroupsMemoryTest : public CallV3Test {
};

// A million groups of one value each: the group table, the keys, the values with their groups
// and positions, and the lists emitted, 88 MB
TEST_F(CollectGroupsMemoryTest, collectsOneValuePerGroup) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS i RETURN i, collect(i)", sink);

    EXPECT_EQ(sink.getRowCount(), 1000000u);
    EXPECT_LT(sink.getGrowthSinceStart(), 103 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
