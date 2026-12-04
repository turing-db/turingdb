#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class GroupedExtremeMemoryTest : public CallV3Test {
};

// Every row raises its group's maximum: a step's texts and four kept copies, 12 MB
TEST_F(GroupedExtremeMemoryTest, copiesAGroupsExtremeOncePerChunk) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS x "
             "WITH x % 4 AS g, 'a text of one hundred characters that every row of the chunk holds, xxxxxxxxxxxxxxxxxxxxxxxxx' "
             "+ toString(1000000 + x) AS s "
             "RETURN g, size(max(s)) AS n",
             sink);

    EXPECT_EQ(sink.getRowCount(), 4u);
    EXPECT_LT(sink.getGrowthSinceStart(), 18 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
