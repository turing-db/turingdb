#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include "buffers/BufferChunk.h"
#include "buffers/ChunkCache.h"
#include "buffers/RawBuffer.h"

using namespace db;

namespace {

constexpr size_t HEADER_BYTES = sizeof(BufferChunk<uint64_t>);
constexpr size_t RESERVED_VALUES = 16384;

size_t getReservedBlockBytes() {
    return ChunkCache::getClassBytes(ChunkCache::getClassIndex(HEADER_BYTES + RESERVED_VALUES * sizeof(uint64_t)));
}

size_t getBytesOut() {
    ChunkCacheStatistics statistics;
    ChunkCache::getGlobal().getStatistics(statistics);

    return statistics._bytesOut;
}

}

// A chunk of 64 KiB or more is a block of the chunk cache, and its capacity takes all of it
class BufferChunkCacheTest : public testing::Test {
protected:
    void SetUp() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so chunks use operator new";
        }
    }
};

TEST_F(BufferChunkCacheTest, takesALargeChunkFromTheCacheAndGivesItBack) {
    const size_t bytesBefore = getBytesOut();
    const size_t blockBytes = getReservedBlockBytes();

    {
        RawBuffer<uint64_t> buffer;
        buffer.reserveContiguous(RESERVED_VALUES);
        EXPECT_EQ(getBytesOut(), bytesBefore + blockBytes);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}

TEST_F(BufferChunkCacheTest, fitsTheCapacityOfAChunkToItsBlock) {
    const size_t blockBytes = getReservedBlockBytes();
    const size_t fittedValues = (blockBytes - HEADER_BYTES) / sizeof(uint64_t);
    ASSERT_GT(fittedValues, RESERVED_VALUES);

    BufferChunk<uint64_t>* const chunk = BufferChunk<uint64_t>::create(RESERVED_VALUES);
    EXPECT_TRUE(chunk->canFit(fittedValues));
    EXPECT_FALSE(chunk->canFit(fittedValues + 1));

    BufferChunk<uint64_t>::destroy(chunk);
}

// A grown chunk fills a block of at most 1 MiB, so clear() keeps it as it kept a chunk of
// 1 MiB before its capacity was fitted
TEST_F(BufferChunkCacheTest, keepsTheGrownChunksWhenCleared) {
    const size_t bytesBefore = getBytesOut();

    RawBuffer<uint64_t> buffer;
    for (size_t step = 0; step < 1024; step++) {
        buffer.reserveContiguous(1024);
        buffer.commit(1024);
    }

    const size_t heldBytes = getBytesOut() - bytesBefore;
    ASSERT_GT(heldBytes, 0u);

    buffer.clear();
    EXPECT_EQ(getBytesOut() - bytesBefore, heldBytes);
}
