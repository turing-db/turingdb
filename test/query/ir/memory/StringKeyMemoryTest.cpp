#include <gtest/gtest.h>

#include <stddef.h>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

class StringKeyMemoryTest : public CallV3Test {
};

// A million groups, each keyed by a string of about 105 characters held once, in the hash
// table, which the group table views: 196 MB
TEST_F(StringKeyMemoryTest, keepsAStringKeyOnce) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 1000000) AS x "
             "WITH 'a text of one hundred characters that keys a group of its own, xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx' "
             "+ toString(x) AS s, count(*) AS c "
             "RETURN count(s) AS groups",
             sink);

    EXPECT_EQ(sink.getRowCount(), 1u);
    EXPECT_LT(sink.getGrowthSinceStart(), 230 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
