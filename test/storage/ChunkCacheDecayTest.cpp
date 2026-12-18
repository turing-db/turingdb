#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <vector>

#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t SMALLEST_CLASS_BYTES = 64 * 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;

void freeBlocks(ChunkThreadCache& thread, size_t count) {
    std::vector<void*> blocks;
    for (size_t block = 0; block < count; block++) {
        blocks.push_back(thread.allocate(0));
    }

    for (void* const block : blocks) {
        thread.deallocate(block, 0);
    }
}

}

// A block left unused for the decay time is the kernel's to take, whether its thread's cache or
// the pool held it, and the next query finds it where it was until the kernel needs the memory
TEST(ChunkCacheDecayTest, keepsWhatThePoolWasGivenWithinTheDecayTime) {
    ChunkCache cache(SMALLEST_CLASS_BYTES, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);
    freeBlocks(thread, 4);

    cache.decayPool(ChunkCache::DECAY_MILLISECONDS - 1);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 3 * SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._poolLazyBytes, 0u);
}

TEST(ChunkCacheDecayTest, letsTheKernelTakeWhatThePoolKeptPastTheDecayTime) {
    ChunkCache cache(SMALLEST_CLASS_BYTES, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);
    freeBlocks(thread, 4);

    cache.decayPool(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._poolLazyBytes, 3 * SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._lazyFreeCount, 3u);
    EXPECT_EQ(statistics._poolPurgedBytes, 0u);

    std::vector<void*> blocks;
    for (size_t block = 0; block < 4; block++) {
        blocks.push_back(thread.allocate(0));
        memset(blocks.back(), 0x5a, SMALLEST_CLASS_BYTES);
    }

    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolLazyBytes, 0u);
    EXPECT_EQ(statistics._carvedBytes, 4 * SMALLEST_CLASS_BYTES);

    for (void* const block : blocks) {
        thread.deallocate(block, 0);
    }
}

TEST(ChunkCacheDecayTest, handsTheBlocksAThreadKeptPastTheDecayTimeToThePool) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);
    freeBlocks(thread, 4);

    thread.decay(ChunkCache::DECAY_MILLISECONDS - 1);
    EXPECT_EQ(thread.getFreeBytes(), 4 * SMALLEST_CLASS_BYTES);

    thread.decay(ChunkCache::DECAY_MILLISECONDS);
    EXPECT_EQ(thread.getFreeBytes(), 0u);

    cache.decayPool(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._poolLazyBytes, 4 * SMALLEST_CLASS_BYTES);
}

TEST(ChunkCacheDecayTest, freesTheIdleBlocksOfTheCallingThreadLazilyOnATick) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so no block is kept";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    ChunkCacheStatistics before;
    cache.getStatistics(before);

    void* const block = ChunkCache::allocate(SMALLEST_CLASS_BYTES);
    ChunkCache::deallocate(block, SMALLEST_CLASS_BYTES);

    ChunkCache::decayIdleBlocks(cache.getNowMilliseconds() + ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics after;
    cache.getStatistics(after);
    EXPECT_EQ(after._poolLazyBytes, before._poolLazyBytes + SMALLEST_CLASS_BYTES);
}
