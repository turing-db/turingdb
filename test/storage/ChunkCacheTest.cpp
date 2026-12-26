#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <algorithm>
#include <mutex>
#include <random>
#include <thread>
#include <utility>
#include <vector>

#include "AddressSanitizer.h"

#if defined(TURING_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

#include "buffers/ChunkArena.h"
#include "buffers/ChunkCache.h"
#include "buffers/ChunkPages.h"

using namespace db;

namespace {

constexpr size_t KIBIBYTE = 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;
constexpr size_t GIBIBYTE = 1024 * MEBIBYTE;
constexpr size_t SMALLEST_BLOCK_BYTES = ChunkCache::MIN_BLOCK_BYTES;

// A block freed past its thread's arena: the thread_local holding it is made before the
// thread's arena, so it is destroyed after it
class LateHolder {
public:
    ~LateHolder() {
        if (_block) {
            ChunkCache::deallocate(_block, SMALLEST_BLOCK_BYTES);
        }
    }

    void hold(void* block) { _block = block; }

private:
    void* _block {nullptr};
};

thread_local LateHolder lateHolder;

void freeBlock(void* block, size_t bytes) {
    ChunkArena::getOwner(block)->deallocate(block, bytes);
}

size_t getBlockBytes(size_t bytes) {
    return ChunkCache::getRunBytes(bytes) - ChunkCache::getUnitBytes();
}

void writeSignature(void* block, size_t bytes) {
    const uint64_t signature = reinterpret_cast<uintptr_t>(block) ^ bytes;
    memcpy(block, &signature, sizeof(signature));
    memcpy(static_cast<char*>(block) + bytes - sizeof(signature), &signature, sizeof(signature));
}

bool readsSignature(const void* block, size_t bytes) {
    const uint64_t signature = reinterpret_cast<uintptr_t>(block) ^ bytes;
    uint64_t first = 0;
    uint64_t last = 0;
    memcpy(&first, block, sizeof(first));
    memcpy(&last, static_cast<const char*>(block) + bytes - sizeof(last), sizeof(last));

    return first == signature && last == signature;
}

}

// Blocks are runs of whole units in the extents of a thread's arena. A request takes the free
// run at the lowest address that holds it, and a freed run merges with its free neighbours. An
// extent no block uses goes to the pool past the thread cap, and the pool gives back the pages
// of what is past its own cap.
class ChunkCacheTest : public testing::Test {
protected:
    static void getStatistics(const ChunkCache& cache, ChunkCacheStatistics& statistics) {
        cache.getStatistics(statistics);
    }
};

TEST_F(ChunkCacheTest, roundsARequestUpToWholeUnits) {
    const size_t unitBytes = ChunkCache::getUnitBytes();
    EXPECT_EQ(unitBytes, std::min(ChunkPages::getPageSize(), 32 * KIBIBYTE));
    EXPECT_EQ(ChunkCache::getRunBytes(SMALLEST_BLOCK_BYTES), SMALLEST_BLOCK_BYTES + unitBytes);
    EXPECT_EQ(ChunkCache::getRunBytes(SMALLEST_BLOCK_BYTES + 1), SMALLEST_BLOCK_BYTES + 2 * unitBytes);

    if (!ChunkCache::bypasses()) {
        EXPECT_EQ(ChunkCache::getBlockBytes(SMALLEST_BLOCK_BYTES), SMALLEST_BLOCK_BYTES);
        EXPECT_EQ(ChunkCache::getBlockBytes(SMALLEST_BLOCK_BYTES + 1), SMALLEST_BLOCK_BYTES + unitBytes);
        EXPECT_EQ(ChunkCache::getBlockBytes(ChunkCache::MAX_BLOCK_BYTES), ChunkCache::MAX_BLOCK_BYTES);
    }

    EXPECT_EQ(ChunkCache::getBlockBytes(SMALLEST_BLOCK_BYTES - 1), SMALLEST_BLOCK_BYTES - 1);
    EXPECT_EQ(ChunkCache::getBlockBytes(ChunkCache::MAX_BLOCK_BYTES + 1), ChunkCache::MAX_BLOCK_BYTES + 1);
}

TEST_F(ChunkCacheTest, takesTheLowestFreeRunThatHoldsARequest) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    void* const first = arena->allocate(SMALLEST_BLOCK_BYTES);
    void* const second = arena->allocate(SMALLEST_BLOCK_BYTES);
    void* const third = arena->allocate(SMALLEST_BLOCK_BYTES);
    arena->deallocate(first, SMALLEST_BLOCK_BYTES);
    arena->deallocate(second, SMALLEST_BLOCK_BYTES);

    void* const wide = arena->allocate(2 * SMALLEST_BLOCK_BYTES);
    EXPECT_EQ(ChunkCache::getRange(wide), ChunkCache::getRange(first));

    arena->deallocate(wide, 2 * SMALLEST_BLOCK_BYTES);
    arena->deallocate(third, SMALLEST_BLOCK_BYTES);
}

// A last-in first-out list per size hands the blocks of one round to the next round in reverse,
// so the same requests write other pages each round
TEST_F(ChunkCacheTest, takesTheSamePagesForTheSameRequestsEveryRound) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    const size_t sizes[] = {
        SMALLEST_BLOCK_BYTES,
        3 * SMALLEST_BLOCK_BYTES + 100,
        MEBIBYTE,
        SMALLEST_BLOCK_BYTES,
        5 * MEBIBYTE,
        SMALLEST_BLOCK_BYTES,
    };

    std::vector<char*> firstRanges;
    for (size_t round = 0; round < 4; round++) {
        std::vector<void*> blocks;
        std::vector<char*> ranges;
        for (const size_t bytes : sizes) {
            blocks.push_back(arena->allocate(bytes));
            ranges.push_back(ChunkCache::getRange(blocks.back()));
        }

        for (size_t index = 0; index < blocks.size(); index++) {
            arena->deallocate(blocks[index], sizes[index]);
        }

        if (round == 0) {
            firstRanges = ranges;
        } else {
            EXPECT_EQ(ranges, firstRanges) << "round " << round;
        }
    }
}

// The cache keeps its free runs outside the blocks, so a block comes back as it was freed,
// through its arena and through the pool
TEST_F(ChunkCacheTest, handsBackAKeptBlockUntouched) {
    ChunkCache cache(0, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    unsigned char* const block = static_cast<unsigned char*>(arena->allocate(SMALLEST_BLOCK_BYTES));
    memset(block, 0x3c, SMALLEST_BLOCK_BYTES);
    arena->deallocate(block, SMALLEST_BLOCK_BYTES);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    ASSERT_EQ(statistics._poolResidentBytes, ChunkCache::getExtentRunBytes());

    ChunkArena* const other = cache.takeArena();
    unsigned char* const again = static_cast<unsigned char*>(other->allocate(SMALLEST_BLOCK_BYTES));
    ASSERT_EQ(ChunkCache::getRange(again), ChunkCache::getRange(block));

    unsigned char* const overlapBegin = std::max(block, again);
    unsigned char* const overlapEnd = std::min(block, again) + SMALLEST_BLOCK_BYTES;
    for (unsigned char* byte = overlapBegin; byte < overlapEnd; byte++) {
        ASSERT_EQ(*byte, 0x3c) << byte - again;
    }

    other->deallocate(again, SMALLEST_BLOCK_BYTES);
}

TEST_F(ChunkCacheTest, countsTheBytesOfTheBlocksOut) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    const size_t smallBytes = 96 * KIBIBYTE;
    const size_t largeBytes = 256 * KIBIBYTE + 1;
    void* const small = arena->allocate(smallBytes);
    void* const large = arena->allocate(largeBytes);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._blocksOut, 2u);
    EXPECT_EQ(statistics._bytesOut, getBlockBytes(smallBytes) + getBlockBytes(largeBytes));

    arena->deallocate(small, smallBytes);
    arena->deallocate(large, largeBytes);

    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._blocksOut, 0u);
    EXPECT_EQ(statistics._bytesOut, 0u);
}

TEST_F(ChunkCacheTest, countsTheBlocksTheCallingThreadTakes) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    }

    const size_t before = ChunkCache::getThreadBlockCount();
    void* const small = ChunkCache::allocate(SMALLEST_BLOCK_BYTES - 1);
    void* const carved = ChunkCache::allocate(SMALLEST_BLOCK_BYTES);
    void* const large = ChunkCache::allocate(ChunkCache::MAX_BLOCK_BYTES + 1);
    EXPECT_EQ(ChunkCache::getThreadBlockCount() - before, 2u);

    ChunkCache::deallocate(small, SMALLEST_BLOCK_BYTES - 1);
    ChunkCache::deallocate(carved, SMALLEST_BLOCK_BYTES);
    ChunkCache::deallocate(large, ChunkCache::MAX_BLOCK_BYTES + 1);
}

// Two blocks of the largest size do not fit one extent, so each takes its own
TEST_F(ChunkCacheTest, givesThePoolTheUnusedExtentsPastTheThreadCap) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    std::vector<void*> blocks;
    for (size_t block = 0; block < 3; block++) {
        blocks.push_back(arena->allocate(ChunkCache::MAX_BLOCK_BYTES));
    }

    for (void* const block : blocks) {
        arena->deallocate(block, ChunkCache::MAX_BLOCK_BYTES);
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._mappedBytes, 3 * ChunkCache::EXTENT_BYTES);
    EXPECT_EQ(statistics._poolResidentBytes, 2 * ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._arenaResidentBytes, ChunkCache::getRunBytes(ChunkCache::MAX_BLOCK_BYTES));
    EXPECT_EQ(statistics._arenaResidentBytes + statistics._arenaReturnedBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._blocksOut, 0u);
}

TEST_F(ChunkCacheTest, givesBackThePagesOfWhatIsPastThePoolCap) {
    ChunkCache cache(0, ChunkCache::getExtentRunBytes());
    ChunkArena* const arena = cache.takeArena();

    const size_t bytes = ChunkCache::MAX_BLOCK_BYTES;
    void* const kept = arena->allocate(bytes);
    void* const purged = arena->allocate(bytes);
    memset(kept, 0x5a, bytes);
    memset(purged, 0x5a, bytes);

    arena->deallocate(kept, bytes);
    arena->deallocate(purged, bytes);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._poolResidentBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._poolReturnedBytes, ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._purgeCount, 1u);

    unsigned char* const keptAgain = static_cast<unsigned char*>(arena->allocate(bytes));
    unsigned char* const purgedAgain = static_cast<unsigned char*>(arena->allocate(bytes));
    ASSERT_EQ(ChunkCache::getRange(keptAgain), ChunkCache::getRange(kept));
    ASSERT_EQ(ChunkCache::getRange(purgedAgain), ChunkCache::getRange(purged));

    for (size_t offset = ChunkCache::getUnitBytes(); offset < bytes; offset += ChunkCache::getUnitBytes()) {
        ASSERT_EQ(keptAgain[offset], 0x5a) << offset;
        ASSERT_EQ(purgedAgain[offset], 0) << offset;
    }

    arena->deallocate(keptAgain, bytes);
    arena->deallocate(purgedAgain, bytes);
}

TEST_F(ChunkCacheTest, purgesOnlyThePagesWhollyInsideARange) {
    const size_t pageSize = ChunkPages::getPageSize();
    unsigned char* const pages = static_cast<unsigned char*>(ChunkPages::reserve(4 * pageSize));
    memset(pages, 0x5a, 4 * pageSize);

    ChunkPages::purge(pages + pageSize / 2, 2 * pageSize);

    EXPECT_EQ(pages[pageSize / 2], 0x5a);
    EXPECT_EQ(pages[pageSize], 0);
    EXPECT_EQ(pages[2 * pageSize - 1], 0);
    EXPECT_EQ(pages[2 * pageSize], 0x5a);

    ChunkPages::release(pages, 4 * pageSize);
}

TEST_F(ChunkCacheTest, reservesAnAlignedRange) {
    void* const range = ChunkPages::reserveAligned(ChunkCache::EXTENT_BYTES, ChunkCache::EXTENT_BYTES);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(range) % ChunkCache::EXTENT_BYTES, 0u);

    ChunkPages::release(range, ChunkCache::EXTENT_BYTES);
}

TEST_F(ChunkCacheTest, returnsABlockToTheArenaOfItsExtent) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const owner = cache.takeArena();

    constexpr size_t BLOCK_BYTES = 2 * SMALLEST_BLOCK_BYTES;
    void* const block = owner->allocate(BLOCK_BYTES);
    EXPECT_EQ(ChunkArena::getOwner(block), owner);

    ChunkArena* freeingArena = nullptr;
    std::thread other([&cache, &freeingArena, block] {
        freeingArena = cache.takeArena();
        freeBlock(block, BLOCK_BYTES);
        cache.retireArena(freeingArena);
    });
    other.join();

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_NE(freeingArena, owner);
    EXPECT_EQ(freeingArena->getResidentBytes(), 0u);
    EXPECT_EQ(owner->getResidentBytes(), ChunkCache::getRunBytes(BLOCK_BYTES));
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
    EXPECT_EQ(statistics._blocksOut, 0u);

    void* const again = owner->allocate(BLOCK_BYTES);
    EXPECT_EQ(ChunkCache::getRange(again), ChunkCache::getRange(block));
    owner->deallocate(again, BLOCK_BYTES);
}

TEST_F(ChunkCacheTest, keepsLargeBlocksOutOfTheExtents) {
    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);

    const size_t bytes = ChunkCache::MAX_BLOCK_BYTES + 1;
    void* const block = cache.allocateLarge(bytes);
    memset(block, 1, bytes);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._largeBlocksOut, 1u);
    EXPECT_EQ(statistics._largeBytesOut, bytes);
    EXPECT_EQ(statistics._mappedBytes, 0u);

    cache.deallocateLarge(block, bytes);
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._largeBlocksOut, 0u);
    EXPECT_EQ(statistics._largeBytesOut, 0u);
    EXPECT_EQ(statistics._poolResidentBytes, 0u);
}

TEST_F(ChunkCacheTest, readsTheBypassSetting) {
    EXPECT_TRUE(ChunkCache::readsBypass("off"));
    EXPECT_FALSE(ChunkCache::readsBypass("on"));
    EXPECT_FALSE(ChunkCache::readsBypass(""));
    EXPECT_FALSE(ChunkCache::readsBypass(nullptr));

#if defined(TURING_ADDRESS_SANITIZER)
    EXPECT_TRUE(ChunkCache::bypasses());
#endif
}

#if defined(TURING_ADDRESS_SANITIZER)
TEST_F(ChunkCacheTest, poisonsTheBlocksItKeeps) {
    std::vector<char> probe(64);
    ASAN_POISON_MEMORY_REGION(probe.data(), probe.size());
    const bool poisons = __asan_address_is_poisoned(probe.data());
    ASAN_UNPOISON_MEMORY_REGION(probe.data(), probe.size());
    if (!poisons) {
        GTEST_SKIP() << "ASAN_OPTIONS sets allow_user_poisoning=0; handsBackAKeptBlockUntouched covers the cache's writes";
    }

    ChunkCache cache(ChunkCache::EXTENT_BYTES, GIBIBYTE);
    ChunkArena* const arena = cache.takeArena();

    void* const block = arena->allocate(SMALLEST_BLOCK_BYTES);
    arena->deallocate(block, SMALLEST_BLOCK_BYTES);
    EXPECT_TRUE(__asan_address_is_poisoned(block));

    void* const again = arena->allocate(SMALLEST_BLOCK_BYTES);
    EXPECT_FALSE(__asan_address_is_poisoned(again));
    arena->deallocate(again, SMALLEST_BLOCK_BYTES);
}
#endif

TEST_F(ChunkCacheTest, givesThePoolTheExtentOfABlockFreedAfterItsThreadExited) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    ChunkCacheStatistics held;
    std::thread exiting([&cache, &held] {
        lateHolder.hold(nullptr);
        lateHolder.hold(ChunkCache::allocate(SMALLEST_BLOCK_BYTES));
        getStatistics(cache, held);
    });
    exiting.join();

    ChunkCacheStatistics after;
    getStatistics(cache, after);
    EXPECT_EQ(after._blocksOut, held._blocksOut - 1);
    EXPECT_EQ(after._purgeCount, held._purgeCount);
    EXPECT_GE(after._poolResidentBytes, held._poolResidentBytes + ChunkCache::getExtentRunBytes());
}

// Eight queries of the 9 legs at once hold 11.7 GB of columns, so no constant cap may make the
// free path purge: what a thread frees stays resident, in its arena or the pool
TEST_F(ChunkCacheTest, keepsWhatAQueryFreesResident) {
    constexpr size_t FREED_BYTES = 3 * GIBIBYTE;
    constexpr size_t EXTENT_COUNT = FREED_BYTES / ChunkCache::MAX_BLOCK_BYTES;
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    } else if (ChunkPages::getPhysicalBytes() / 2 < EXTENT_COUNT * ChunkCache::EXTENT_BYTES) {
        GTEST_SKIP() << "half of this machine's memory is under the " << EXTENT_COUNT << " extents the test frees";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    ChunkCacheStatistics held;
    std::thread query([&cache, &held] {
        std::vector<void*> blocks;
        for (size_t block = 0; block < EXTENT_COUNT; block++) {
            blocks.push_back(ChunkCache::allocate(ChunkCache::MAX_BLOCK_BYTES));
        }

        getStatistics(cache, held);

        for (void* const block : blocks) {
            ChunkCache::deallocate(block, ChunkCache::MAX_BLOCK_BYTES);
        }
    });
    query.join();

    ChunkCacheStatistics after;
    getStatistics(cache, after);
    EXPECT_EQ(after._purgeCount, held._purgeCount);
    EXPECT_GE(after._poolResidentBytes, held._poolResidentBytes + FREED_BYTES);
}

// Threads allocate and free blocks of many sizes, each freeing some of the blocks another
// allocated and reading the statistics while the others run, then exit. No two blocks overlap,
// every block is back in the pool, and none is lost or doubled.
TEST_F(ChunkCacheTest, accountsForEveryRunAcrossThreads) {
    constexpr size_t THREAD_COUNT = 8;
    constexpr size_t ROUND_COUNT = 400;

    ChunkCache cache(ChunkCache::EXTENT_BYTES, 4 * GIBIBYTE);
    std::mutex handedMutex;
    std::vector<std::pair<void*, size_t>> handed;

    std::vector<std::thread> threads;
    for (size_t threadIndex = 0; threadIndex < THREAD_COUNT; threadIndex++) {
        threads.emplace_back([&cache, &handedMutex, &handed, threadIndex] {
            ChunkArena* const arena = cache.takeArena();
            std::mt19937 random(static_cast<unsigned>(threadIndex));
            std::vector<std::pair<void*, size_t>> held;

            for (size_t round = 0; round < ROUND_COUNT; round++) {
                const size_t bytes = SMALLEST_BLOCK_BYTES * (1 + random() % 8) + random() % 4096;
                void* const block = arena->allocate(bytes);
                writeSignature(block, bytes);
                held.emplace_back(block, bytes);

                if (round % 3 == 0) {
                    const std::lock_guard<std::mutex> lock(handedMutex);
                    handed.push_back(held.back());
                    held.pop_back();
                } else if (round % 3 == 1) {
                    std::pair<void*, size_t> taken {nullptr, 0};
                    {
                        const std::lock_guard<std::mutex> lock(handedMutex);
                        if (!handed.empty()) {
                            taken = handed.back();
                            handed.pop_back();
                        }
                    }

                    if (taken.first) {
                        EXPECT_TRUE(readsSignature(taken.first, taken.second));
                        freeBlock(taken.first, taken.second);
                    }
                }

                if (held.size() > 16) {
                    EXPECT_TRUE(readsSignature(held.front().first, held.front().second));
                    freeBlock(held.front().first, held.front().second);
                    held.erase(held.begin());
                }

                if (round % 50 == 0) {
                    ChunkCacheStatistics during;
                    getStatistics(cache, during);
                }
            }

            for (const auto& [block, bytes] : held) {
                EXPECT_TRUE(readsSignature(block, bytes));
                freeBlock(block, bytes);
            }

            cache.retireArena(arena);
        });
    }

    for (std::thread& thread : threads) {
        thread.join();
    }

    for (const auto& [block, bytes] : handed) {
        EXPECT_TRUE(readsSignature(block, bytes));
        freeBlock(block, bytes);
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    const size_t extentCount = statistics._mappedBytes / ChunkCache::EXTENT_BYTES;
    const size_t freeBytes = statistics._arenaResidentBytes + statistics._arenaReturnedBytes
                           + statistics._poolResidentBytes + statistics._poolReturnedBytes;
    EXPECT_EQ(statistics._blocksOut, 0u);
    EXPECT_EQ(statistics._bytesOut, 0u);
    EXPECT_EQ(freeBytes, extentCount * ChunkCache::getExtentRunBytes());
    EXPECT_EQ(statistics._poolResidentBytes + statistics._poolReturnedBytes, extentCount * ChunkCache::getExtentRunBytes());
}
