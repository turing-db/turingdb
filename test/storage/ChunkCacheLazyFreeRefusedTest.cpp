#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <sys/mman.h>

#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t GIBIBYTE = 1024 * 1024 * 1024;

}

// MADV_FREE is not everywhere: Linux has it from 4.5 on, and for private anonymous memory
// alone. A shared mapping is a range every Linux refuses it on, which stands here for a
// system that refuses it on the cache's own extents.
TEST(ChunkCacheLazyFreeRefusedTest, purgesAnIdleExtentTheKernelWillNotFreeLazily) {
#if !defined(__linux__)
    GTEST_SKIP() << "the refusal of MADV_FREE on a shared mapping is Linux's";
#endif

    void* const shared = mmap(nullptr, ChunkCache::EXTENT_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    ASSERT_NE(shared, MAP_FAILED);
    char* const extent = static_cast<char*>(shared);

    ChunkCache cache(0, GIBIBYTE);
    cache.giveExtent(extent, true, 0);

    cache.decay(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._poolReturnedBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._lazyFreeCount, 0u);
    EXPECT_EQ(statistics._purgeCount, 1u);

    bool resident = true;
    uint64_t freedMilliseconds = 1;
    EXPECT_EQ(cache.takeExtent(resident, freedMilliseconds), extent);
    EXPECT_FALSE(resident);
    EXPECT_EQ(munmap(shared, ChunkCache::EXTENT_BYTES), 0);
}
