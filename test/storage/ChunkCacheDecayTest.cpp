#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <vector>

#include "buffers/ChunkArena.h"
#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t SMALLEST_BLOCK_BYTES = ChunkCache::MIN_BLOCK_BYTES;
constexpr size_t GIBIBYTE = 1024 * 1024 * 1024;

void allocateBlocks(ChunkArena* arena, size_t count, std::vector<void*>& blocks) {
    for (size_t block = 0; block < count; block++) {
        blocks.push_back(arena->allocate(SMALLEST_BLOCK_BYTES));
    }
}

void freeBlocks(ChunkArena* arena, const std::vector<void*>& blocks) {
    for (void* const block : blocks) {
        arena->deallocate(block, SMALLEST_BLOCK_BYTES);
    }
}

}

// Free memory left unused for the decay time is the kernel's to take, whether an arena or the
// pool holds it, and the next query finds it where it was until the kernel needs the memory
TEST(ChunkCacheDecayTest, keepsWhatAnArenaFreedWithinTheDecayTime) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();
    std::vector<void*> blocks;
    allocateBlocks(arena, 4, blocks);
    freeBlocks(arena, blocks);

    cache.decay(ChunkCache::DECAY_MILLISECONDS - 1);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._arenaResidentBytes, 4 * ChunkCache::getRunBytes(SMALLEST_BLOCK_BYTES));
    EXPECT_EQ(statistics._lazyFreeCount, 0u);
}

TEST(ChunkCacheDecayTest, letsTheKernelTakeWhatAnArenaKeptPastTheDecayTime) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();
    std::vector<void*> blocks;
    allocateBlocks(arena, 4, blocks);
    freeBlocks(arena, blocks);

    cache.decay(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._arenaResidentBytes, 0u);
    EXPECT_EQ(statistics._arenaReturnedBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._lazyFreeCount, 1u);
    EXPECT_EQ(statistics._purgeCount, 0u);

    std::vector<void*> again;
    allocateBlocks(arena, 4, again);
    for (size_t index = 0; index < again.size(); index++) {
        EXPECT_EQ(ChunkCache::getRange(again[index]), ChunkCache::getRange(blocks[index]));
        memset(again[index], 0x5a, SMALLEST_BLOCK_BYTES);
    }

    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._mappedBytes, ChunkCache::EXTENT_BYTES);

    freeBlocks(arena, again);
}

// The block freed first sets the time of the run it merges into, so later frees beside it never
// keep it resident past its own decay time
TEST(ChunkCacheDecayTest, decaysAMergedRunFromItsEarliestFree) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();
    std::vector<void*> blocks;
    allocateBlocks(arena, 2, blocks);

    arena->deallocate(blocks[0], SMALLEST_BLOCK_BYTES);
    cache.advanceTime(ChunkCache::DECAY_MILLISECONDS / 2);
    arena->deallocate(blocks[1], SMALLEST_BLOCK_BYTES);

    cache.decay(ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._arenaResidentBytes, 0u);
    EXPECT_EQ(statistics._lazyFreeCount, 1u);
}

TEST(ChunkCacheDecayTest, takesResidentRunsBeforeReturnedOnes) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();
    std::vector<void*> blocks;
    allocateBlocks(arena, 3, blocks);

    arena->deallocate(blocks[0], SMALLEST_BLOCK_BYTES);
    cache.decay(ChunkCache::DECAY_MILLISECONDS);
    cache.advanceTime(ChunkCache::DECAY_MILLISECONDS);
    arena->deallocate(blocks[1], SMALLEST_BLOCK_BYTES);

    void* const again = arena->allocate(SMALLEST_BLOCK_BYTES);
    EXPECT_EQ(ChunkCache::getRange(again), ChunkCache::getRange(blocks[1]));

    arena->deallocate(again, SMALLEST_BLOCK_BYTES);
    arena->deallocate(blocks[2], SMALLEST_BLOCK_BYTES);
}

TEST(ChunkCacheDecayTest, letsTheKernelTakeThePoolsExtentsPastTheDecayTime) {
    ChunkCache cache(0, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();
    std::vector<void*> blocks;
    allocateBlocks(arena, 4, blocks);
    freeBlocks(arena, blocks);

    cache.decay(ChunkCache::DECAY_MILLISECONDS - 1);

    ChunkCacheStatistics statistics;
    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._lazyFreeCount, 0u);

    cache.decay(ChunkCache::DECAY_MILLISECONDS);

    cache.getStatistics(statistics);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._poolReturnedBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._lazyFreeCount, 1u);
}

TEST(ChunkCacheDecayTest, freesTheIdleRunsOfTheArenasLazilyOnATick) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so no block is kept";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    void* const block = ChunkCache::allocate(SMALLEST_BLOCK_BYTES);

    ChunkCacheStatistics held;
    cache.getStatistics(held);

    ChunkCache::deallocate(block, SMALLEST_BLOCK_BYTES);
    ChunkCache::decayIdleBlocks(cache.getNowMilliseconds() + ChunkCache::DECAY_MILLISECONDS);

    ChunkCacheStatistics after;
    cache.getStatistics(after);
    EXPECT_GT(after._lazyFreeCount, held._lazyFreeCount);
    EXPECT_EQ(after._arenaResidentBytes, 0u);
}
