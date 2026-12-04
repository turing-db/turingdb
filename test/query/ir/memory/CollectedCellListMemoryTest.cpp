#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class CollectedCellListMemoryTest : public CallV3Test {
};

// A million type-erased cells, half integers and half strings: the cells and their texts in
// the store, the groups and the views of the lists, 50 MB
TEST_F(CollectedCellListMemoryTest, emitsAListOfCellsOverTheCellsTheStoreHolds) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS i "
             "RETURN i % 10 AS g, size(collect(CASE WHEN i % 2 = 0 THEN i ELSE toString(i) END)) AS n",
             sink);

    EXPECT_EQ(sink.getRowCount(), 10u);
    EXPECT_LT(sink.getGrowthSinceStart(), 57 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
