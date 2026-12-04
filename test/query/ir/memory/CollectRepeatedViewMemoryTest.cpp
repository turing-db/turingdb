#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class CollectRepeatedViewMemoryTest : public CallV3Test {
};

// A million rows holding the same text: the views, their groups and positions, 57 MB
TEST_F(CollectRepeatedViewMemoryTest, collectsOneTextEveryRowRepeats) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS i "
             "WITH i, 'a text of one hundred characters, repeated in every row of the chunk that holds it, xxxxxxxxxxxxx' AS text "
             "RETURN i % 10 AS g, size(collect(text)) AS n",
             sink);

    EXPECT_EQ(sink.getRowCount(), 10u);
    EXPECT_LT(sink.getGrowthSinceStart(), 70 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
