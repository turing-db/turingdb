#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <algorithm>
#include <set>
#include <utility>
#include <vector>

#include "buffers/ChunkArena.h"
#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t KIBIBYTE = 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;
constexpr size_t SMALLEST_BLOCK_BYTES = 64 * KIBIBYTE;
constexpr size_t CACHE_LINE_BYTES = 64;
constexpr size_t SMALL_PAGE_BYTES = 4 * KIBIBYTE;

size_t getOffsetInSmallPage(const void* block) {
    return reinterpret_cast<uintptr_t>(block) % SMALL_PAGE_BYTES;
}

}

class ChunkCacheBlockOffsetTest : public testing::Test {
protected:
    static void getStatistics(const ChunkCache& cache, ChunkCacheStatistics& statistics) {
        cache.getStatistics(statistics);
    }
};

TEST_F(ChunkCacheBlockOffsetTest, startsTheBlocksOfASizeAtEveryCacheLineOfAPage) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, 64 * MEBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    const size_t blockCount = SMALL_PAGE_BYTES / CACHE_LINE_BYTES;
    std::vector<void*> blocks;
    std::set<size_t> offsets;
    for (size_t index = 0; index < blockCount; index++) {
        void* const block = arena->allocate(SMALLEST_BLOCK_BYTES);
        blocks.push_back(block);
        offsets.insert(getOffsetInSmallPage(block));
        EXPECT_EQ(getOffsetInSmallPage(block) % CACHE_LINE_BYTES, 0u);
    }

    EXPECT_EQ(offsets.size(), blockCount);

    for (void* block : blocks) {
        arena->deallocate(block, SMALLEST_BLOCK_BYTES);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, keepsTheBlocksOfEverySizeApart) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, 64 * MEBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    const size_t sizes[] = {
        SMALLEST_BLOCK_BYTES,
        SMALLEST_BLOCK_BYTES + 1,
        96 * KIBIBYTE,
        SMALLEST_BLOCK_BYTES + SMALL_PAGE_BYTES - 1,
        256 * KIBIBYTE + 100,
        MEBIBYTE,
        3 * MEBIBYTE + 5,
    };

    std::vector<std::pair<unsigned char*, size_t>> blocks;
    for (size_t round = 0; round < 2; round++) {
        for (const size_t bytes : sizes) {
            blocks.emplace_back(static_cast<unsigned char*>(arena->allocate(bytes)), bytes);
        }
    }

    for (size_t index = 0; index < blocks.size(); index++) {
        const auto& [block, bytes] = blocks[index];
        memset(block, static_cast<int>(index + 1), bytes);
    }

    for (size_t index = 0; index < blocks.size(); index++) {
        const auto& [block, bytes] = blocks[index];
        EXPECT_EQ(block[0], index + 1);
        EXPECT_EQ(block[bytes - 1], index + 1);
    }

    std::vector<std::pair<unsigned char*, size_t>> byAddress = blocks;
    std::sort(byAddress.begin(), byAddress.end());
    for (size_t index = 1; index < byAddress.size(); index++) {
        const auto& [previous, previousBytes] = byAddress[index - 1];
        EXPECT_LE(previous + previousBytes, byAddress[index].first);
    }

    for (const auto& [block, bytes] : blocks) {
        arena->deallocate(block, bytes);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, givesBackEveryPageOfAPurgedBlock) {
    ChunkCache cache(0, 0);
    ChunkArena* const arena = cache.takeArena();

    const size_t blockCount = 4;
    std::vector<void*> blocks;
    for (size_t index = 0; index < blockCount; index++) {
        void* const block = arena->allocate(SMALLEST_BLOCK_BYTES);
        memset(block, 0x5a, SMALLEST_BLOCK_BYTES);
        blocks.push_back(block);
    }

    for (void* block : blocks) {
        arena->deallocate(block, SMALLEST_BLOCK_BYTES);
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._purgeCount, 1u);
    EXPECT_EQ(statistics._poolReturnedBytes, ChunkCache::getExtentRunBytes());

    std::vector<void*> purged;
    for (size_t index = 0; index < blockCount; index++) {
        purged.push_back(arena->allocate(SMALLEST_BLOCK_BYTES));
    }

    for (void* block : purged) {
        const unsigned char* const bytes = static_cast<const unsigned char*>(block);
        for (size_t offset = 0; offset < SMALLEST_BLOCK_BYTES; offset += SMALL_PAGE_BYTES) {
            ASSERT_EQ(bytes[offset], 0) << offset;
        }

        ASSERT_EQ(bytes[SMALLEST_BLOCK_BYTES - 1], 0);
    }

    for (void* block : purged) {
        arena->deallocate(block, SMALLEST_BLOCK_BYTES);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, startsLargeBlocksAtDifferentCacheLines) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, 16 * MEBIBYTE);

    const size_t bytes = ChunkCache::MAX_BLOCK_BYTES + 1;
    const size_t blockCount = 8;
    std::vector<unsigned char*> blocks;
    std::set<size_t> offsets;
    for (size_t index = 0; index < blockCount; index++) {
        unsigned char* const block = static_cast<unsigned char*>(cache.allocateLarge(bytes));
        block[0] = 1;
        block[bytes - 1] = 1;
        blocks.push_back(block);
        offsets.insert(getOffsetInSmallPage(block));
        EXPECT_EQ(getOffsetInSmallPage(block) % CACHE_LINE_BYTES, 0u);
    }

    EXPECT_EQ(offsets.size(), blockCount);

    for (unsigned char* block : blocks) {
        cache.deallocateLarge(block, bytes);
    }
}
