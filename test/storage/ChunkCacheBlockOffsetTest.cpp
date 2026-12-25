#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <algorithm>
#include <set>
#include <utility>
#include <vector>

#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t KIBIBYTE = 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;
constexpr size_t SMALLEST_CLASS_BYTES = 64 * KIBIBYTE;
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

TEST_F(ChunkCacheBlockOffsetTest, startsTheBlocksOfAClassAtEveryCacheLineOfAPage) {
    ChunkCache cache(64 * MEBIBYTE, 64 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    const size_t blockCount = SMALL_PAGE_BYTES / CACHE_LINE_BYTES;
    std::vector<void*> blocks;
    std::set<size_t> offsets;
    for (size_t index = 0; index < blockCount; index++) {
        void* const block = thread.allocate(0);
        blocks.push_back(block);
        offsets.insert(getOffsetInSmallPage(block));
        EXPECT_EQ(getOffsetInSmallPage(block) % CACHE_LINE_BYTES, 0u);
    }

    EXPECT_EQ(offsets.size(), blockCount);

    for (void* block : blocks) {
        thread.deallocate(block, 0);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, keepsTheBlocksOfEveryClassApart) {
    ChunkCache cache(64 * MEBIBYTE, 64 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    const size_t classCount = 10;
    std::vector<std::pair<unsigned char*, size_t>> blocks;
    for (size_t round = 0; round < 2; round++) {
        for (size_t classIndex = 0; classIndex < classCount; classIndex++) {
            blocks.emplace_back(static_cast<unsigned char*>(thread.allocate(classIndex)), classIndex);
        }
    }

    for (size_t index = 0; index < blocks.size(); index++) {
        const auto& [block, classIndex] = blocks[index];
        memset(block, static_cast<int>(index + 1), ChunkCache::getClassBytes(classIndex));
    }

    for (size_t index = 0; index < blocks.size(); index++) {
        const auto& [block, classIndex] = blocks[index];
        const size_t classBytes = ChunkCache::getClassBytes(classIndex);
        EXPECT_EQ(block[0], index + 1);
        EXPECT_EQ(block[classBytes - 1], index + 1);
    }

    std::vector<std::pair<unsigned char*, size_t>> byAddress = blocks;
    std::sort(byAddress.begin(), byAddress.end());
    for (size_t index = 1; index < byAddress.size(); index++) {
        const auto& [previous, previousClass] = byAddress[index - 1];
        EXPECT_LE(previous + ChunkCache::getClassBytes(previousClass), byAddress[index].first);
    }

    for (const auto& [block, classIndex] : blocks) {
        thread.deallocate(block, classIndex);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, givesBackEveryPageOfAPurgedBlock) {
    ChunkCache cache(0, 0);
    ChunkThreadCache thread(&cache);

    const size_t blockCount = 4;
    std::vector<void*> blocks;
    for (size_t index = 0; index < blockCount; index++) {
        void* const block = thread.allocate(0);
        memset(block, 0x5a, SMALLEST_CLASS_BYTES);
        blocks.push_back(block);
    }

    for (void* block : blocks) {
        thread.deallocate(block, 0);
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._purgeCount, blockCount);

    std::vector<void*> purged;
    for (size_t index = 0; index < blockCount; index++) {
        purged.push_back(thread.allocate(0));
    }

    for (void* block : purged) {
        const unsigned char* const bytes = static_cast<const unsigned char*>(block);
        for (size_t offset = 0; offset < SMALLEST_CLASS_BYTES; offset += SMALL_PAGE_BYTES) {
            ASSERT_EQ(bytes[offset], 0) << offset;
        }

        ASSERT_EQ(bytes[SMALLEST_CLASS_BYTES - 1], 0);
    }

    for (void* block : purged) {
        thread.deallocate(block, 0);
    }
}

TEST_F(ChunkCacheBlockOffsetTest, startsLargeBlocksAtDifferentCacheLines) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);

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
