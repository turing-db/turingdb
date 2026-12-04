#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "CallV3Test.h"
#include "HeapSamplingSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEGABYTE = 1024 * 1024;

}

// Each value is built in a step buffer and copied into the collect's store. A value of more
// than half a 4,096-byte chunk takes a chunk of its own when chunks keep that size.
class BufferChunkMemoryTest : public CallV3Test {
};

// 10,000 strings of 3,004 characters, twice: 57 MB
TEST_F(BufferChunkMemoryTest, collectsStringsLongerThanHalfAChunk) {
    const std::string text(3000, 'x');

    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 10000) AS i WITH '" + text + "' + toString(i) AS s RETURN size(collect(s))", sink);

    EXPECT_EQ(sink.getRowCount(), 1u);
    EXPECT_LT(sink.getGrowthSinceStart(), 68 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}

// 10,000 lists of 300 integers, 2,700 bytes of cells and 2,400 bytes of views, twice: 97 MB
TEST_F(BufferChunkMemoryTest, collectsListsLongerThanHalfAChunk) {
    HeapSamplingSink sink;
    runQuery("UNWIND range(1, 10000) AS i WITH range(i, i + 299) AS l RETURN size(collect(l))", sink);

    EXPECT_EQ(sink.getRowCount(), 1u);
    EXPECT_LT(sink.getGrowthSinceStart(), 112 * MEGABYTE) << "grew by " << sink.getGrowthSinceStart() / MEGABYTE << " MB";
}
