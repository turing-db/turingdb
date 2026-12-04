#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class CollectSubqueryMemoryTest : public CallV3Test {
};

// A million values staged in one step: one cell each, its view in row order and in the list,
// 40 MB
TEST_F(CollectSubqueryMemoryTest, stagesEachValueOnce) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000) AS k "
             "RETURN k, size(COLLECT { UNWIND range(1, 1000) AS j RETURN j }) AS n",
             sink);

    EXPECT_EQ(sink.getRowCount(), 1000u);
    EXPECT_LT(sink.getGrowthSinceStart(), 65 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
