#include <gtest/gtest.h>

#include <stddef.h>
#include <sys/mman.h>

#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t SMALLEST_CLASS_BYTES = 64 * 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;

}

// MADV_FREE is not everywhere: Linux has it from 4.5 on, and for private anonymous memory
// alone. A shared mapping is a range every Linux refuses it on, which stands here for a
// system that refuses it on the cache's own blocks.
TEST(ChunkCacheLazyFreeRefusedTest, purgesAnIdleBlockTheKernelWillNotFreeLazily) {
#if !defined(__linux__)
    GTEST_SKIP() << "the refusal of MADV_FREE on a shared mapping is Linux's";
#endif

    void* const block = mmap(nullptr, SMALLEST_CLASS_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(block, MAP_FAILED);

    ChunkCache cache(SMALLEST_CLASS_BYTES, 16 * MEBIBYTE);
    cache.giveBlock(ChunkFreeBlock {block, 0}, 0);

    cache.decayPool(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._poolLazyBytes, 0u);
    EXPECT_EQ(statistics._lazyFreeCount, 0u);
    EXPECT_EQ(statistics._poolPurgedBytes, SMALLEST_CLASS_BYTES);

    EXPECT_EQ(cache.takeBlock(0), block);
    EXPECT_EQ(munmap(block, SMALLEST_CLASS_BYTES), 0);
}
