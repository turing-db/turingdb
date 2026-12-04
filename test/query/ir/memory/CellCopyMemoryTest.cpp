#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

// Half the cells hold an integer, 9 bytes, and half a boolean, 2 bytes. An op that keeps a
// cell copies those bytes and nothing more: 4,000,000 cells take 21 MB of the store.
class CellCopyMemoryTest : public CallV3Test {
};

// A row of the sort holds 8 bytes of i, an 8-byte view of its cell and 8 bytes of permutation
// beside the cell: 113 MB
TEST_F(CellCopyMemoryTest, sortsTaggedCells) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 4000000) AS i WITH i, CASE WHEN i % 2 = 0 THEN i ELSE true END AS v RETURN v ORDER BY i", sink);

    EXPECT_EQ(sink.getRowCount(), 4000000u);
    EXPECT_LT(sink.getGrowthSinceStart(), 130 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}

// A collected cell has an 8-byte view and an 8-byte position, and is written again, with its
// view, into the list the collect emits: 133 MB
TEST_F(CellCopyMemoryTest, collectsTaggedCells) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 4000000) AS i WITH CASE WHEN i % 2 = 0 THEN i ELSE true END AS v RETURN size(collect(v))", sink);

    EXPECT_EQ(sink.getRowCount(), 1u);
    EXPECT_LT(sink.getGrowthSinceStart(), 152 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
