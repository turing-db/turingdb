#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include "buffers/ChunkCache.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

constexpr size_t CHUNK_ROWS = 65536;

size_t getBlocksOut() {
    ChunkCacheStatistics statistics;
    ChunkCache::getGlobal().getStatistics(statistics);

    return statistics._blocksOut;
}

}

// A column of 64 KiB or more takes its buffer from the chunk cache, and the next column of the
// same size on the thread takes the same run back
class ColumnChunkCacheTest : public testing::Test {
protected:
    void SetUp() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so columns use operator new";
        }
    }
};

TEST_F(ColumnChunkCacheTest, takesAChunkSizedBufferFromTheCache) {
    const size_t blocksBefore = getBlocksOut();
    const uint64_t* freed = nullptr;

    {
        ColumnVector<uint64_t> column(CHUNK_ROWS);
        freed = column.data();
        EXPECT_EQ(getBlocksOut(), blocksBefore + 1);
    }

    EXPECT_EQ(getBlocksOut(), blocksBefore);

    ColumnVector<uint64_t> next(CHUNK_ROWS);
    EXPECT_EQ(ChunkCache::getRange(next.data()), ChunkCache::getRange(freed));
}

TEST_F(ColumnChunkCacheTest, takesTheValuesOfANullableColumnFromTheCache) {
    const size_t blocksBefore = getBlocksOut();

    ColumnOptVector<double> column;
    column.reserve(CHUNK_ROWS);
    EXPECT_EQ(getBlocksOut(), blocksBefore + 1);
}

TEST_F(ColumnChunkCacheTest, leavesASmallBufferToOperatorNew) {
    const size_t blocksBefore = getBlocksOut();

    ColumnVector<uint64_t> column(16);
    EXPECT_EQ(getBlocksOut(), blocksBefore);
}
