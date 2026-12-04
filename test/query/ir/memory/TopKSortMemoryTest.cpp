#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class TopKSortMemoryTest : public CallV3Test {
};

// A step's texts and the copies of the rows each trim keeps, 11 MB
TEST_F(TopKSortMemoryTest, keepsTheValuesOfTheRowsItKeeps) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS x "
             "RETURN 'a text of one hundred characters that every row of the sort holds, xxxxxxxxxxxxxxxxxxxxxxxxxxxxx' "
             "+ toString(x) AS s ORDER BY s DESC LIMIT 10",
             sink);

    EXPECT_EQ(sink.getRowCount(), 10u);
    EXPECT_LT(sink.getGrowthSinceStart(), 30 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
