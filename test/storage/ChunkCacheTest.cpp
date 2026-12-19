#include <gtest/gtest.h>

#include <stddef.h>
#include <string.h>

#include <mutex>
#include <random>
#include <thread>
#include <utility>
#include <vector>

#include "AddressSanitizer.h"

#if defined(TURING_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

#include "buffers/ChunkCache.h"
#include "buffers/ChunkPages.h"

using namespace db;

namespace {

constexpr size_t KIBIBYTE = 1024;
constexpr size_t MEBIBYTE = 1024 * 1024;
constexpr size_t SMALLEST_CLASS_BYTES = 64 * KIBIBYTE;

// A block freed past its thread's cache: the thread_local holding it is made before the
// thread's cache, so it is destroyed after it
class LateHolder {
public:
    ~LateHolder() {
        if (_block) {
            ChunkCache::deallocate(_block, SMALLEST_CLASS_BYTES);
        }
    }

    void hold(void* block) { _block = block; }

private:
    void* _block {nullptr};
};

thread_local LateHolder lateHolder;

}

// Blocks come from size classes of 64 KiB times 1, 1.5, 2, 3 ... up to 32 MiB. A thread keeps
// what it frees, most recently freed first, up to its cap; the pool takes what is past it, and
// gives back the pages of what is past its own cap.
class ChunkCacheTest : public testing::Test {
protected:
    static void getStatistics(const ChunkCache& cache, ChunkCacheStatistics& statistics) {
        cache.getStatistics(statistics);
    }
};

TEST_F(ChunkCacheTest, roundsARequestUpToItsClass) {
    EXPECT_EQ(ChunkCache::getClassIndex(1), 0u);
    EXPECT_EQ(ChunkCache::getClassIndex(SMALLEST_CLASS_BYTES), 0u);
    EXPECT_EQ(ChunkCache::getClassIndex(SMALLEST_CLASS_BYTES + 1), 1u);
    EXPECT_EQ(ChunkCache::getClassBytes(1), 96 * KIBIBYTE);
    EXPECT_EQ(ChunkCache::getClassIndex(512 * KIBIBYTE), 6u);
    EXPECT_EQ(ChunkCache::getClassIndex(ChunkCache::MAX_BLOCK_BYTES), ChunkCache::CLASS_COUNT - 1);
    EXPECT_EQ(ChunkCache::getClassBytes(ChunkCache::CLASS_COUNT - 1), ChunkCache::MAX_BLOCK_BYTES);

    for (size_t classIndex = 0; classIndex < ChunkCache::CLASS_COUNT; classIndex++) {
        const size_t classBytes = ChunkCache::getClassBytes(classIndex);
        EXPECT_EQ(ChunkCache::getClassIndex(classBytes), classIndex);
        EXPECT_EQ(classBytes % (16 * KIBIBYTE), 0u);

        if (classIndex + 1 < ChunkCache::CLASS_COUNT) {
            EXPECT_EQ(ChunkCache::getClassIndex(classBytes + 1), classIndex + 1);
        }
    }
}

TEST_F(ChunkCacheTest, handsBackTheBlockFreedLast) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    void* const first = thread.allocate(0);
    void* const second = thread.allocate(0);
    thread.deallocate(first, 0);
    thread.deallocate(second, 0);

    EXPECT_EQ(thread.getFreeBytes(), 2 * SMALLEST_CLASS_BYTES);
    EXPECT_EQ(thread.allocate(0), second);
    EXPECT_EQ(thread.allocate(0), first);
    EXPECT_EQ(thread.getFreeBytes(), 0u);

    thread.deallocate(first, 0);
    thread.deallocate(second, 0);
}

// The cache keeps its free lists outside the blocks, so a kept block comes back as it was freed,
// through the thread's cache and through the pool
TEST_F(ChunkCacheTest, handsBackAKeptBlockUntouched) {
    ChunkCache cache(SMALLEST_CLASS_BYTES, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    void* const kept = thread.allocate(0);
    void* const pooled = thread.allocate(0);
    memset(kept, 0x3c, SMALLEST_CLASS_BYTES);
    memset(pooled, 0xc3, SMALLEST_CLASS_BYTES);
    thread.deallocate(kept, 0);
    thread.deallocate(pooled, 0);

    std::vector<void*> others;
    for (size_t classIndex = 1; classIndex < 6; classIndex++) {
        others.push_back(thread.allocate(classIndex));
    }

    for (size_t classIndex = 1; classIndex < 6; classIndex++) {
        thread.deallocate(others[classIndex - 1], classIndex);
    }

    void* const keptAgain = thread.allocate(0);
    void* const pooledAgain = thread.allocate(0);
    ASSERT_EQ(keptAgain, kept);
    ASSERT_EQ(pooledAgain, pooled);

    const unsigned char* const keptBytes = static_cast<const unsigned char*>(kept);
    const unsigned char* const pooledBytes = static_cast<const unsigned char*>(pooled);
    for (size_t offset = 0; offset < SMALLEST_CLASS_BYTES; offset++) {
        ASSERT_EQ(keptBytes[offset], 0x3c) << offset;
        ASSERT_EQ(pooledBytes[offset], 0xc3) << offset;
    }

    thread.deallocate(kept, 0);
    thread.deallocate(pooled, 0);
}

TEST_F(ChunkCacheTest, countsTheBytesOfTheBlocksOut) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    void* const small = thread.allocate(1);
    void* const large = thread.allocate(3);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._blocksOut, 2u);
    EXPECT_EQ(statistics._bytesOut, ChunkCache::getClassBytes(1) + ChunkCache::getClassBytes(3));

    thread.deallocate(small, 1);
    thread.deallocate(large, 3);

    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._blocksOut, 0u);
    EXPECT_EQ(statistics._bytesOut, 0u);
}

TEST_F(ChunkCacheTest, countsTheBlocksTheCallingThreadTakes) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    }

    const size_t before = ChunkCache::getThreadBlockCount();
    void* const small = ChunkCache::allocate(SMALLEST_CLASS_BYTES - 1);
    void* const classed = ChunkCache::allocate(SMALLEST_CLASS_BYTES);
    void* const large = ChunkCache::allocate(ChunkCache::MAX_BLOCK_BYTES + 1);
    EXPECT_EQ(ChunkCache::getThreadBlockCount() - before, 2u);

    ChunkCache::deallocate(small, SMALLEST_CLASS_BYTES - 1);
    ChunkCache::deallocate(classed, SMALLEST_CLASS_BYTES);
    ChunkCache::deallocate(large, ChunkCache::MAX_BLOCK_BYTES + 1);
}

TEST_F(ChunkCacheTest, givesThePoolWhatIsPastTheThreadCap) {
    ChunkCache cache(2 * SMALLEST_CLASS_BYTES, 16 * MEBIBYTE);
    ChunkThreadCache thread(&cache);

    std::vector<void*> blocks;
    for (size_t block = 0; block < 3; block++) {
        blocks.push_back(thread.allocate(0));
    }

    for (void* const block : blocks) {
        thread.deallocate(block, 0);
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(thread.getFreeBytes(), 2 * SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._poolResidentBytes, SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._blocksOut, 0u);
}

TEST_F(ChunkCacheTest, givesBackThePagesOfWhatIsPastThePoolCap) {
    ChunkCache cache(0, SMALLEST_CLASS_BYTES);
    ChunkThreadCache thread(&cache);

    void* const kept = thread.allocate(0);
    void* const purged = thread.allocate(0);
    memset(kept, 0x5a, SMALLEST_CLASS_BYTES);
    memset(purged, 0x5a, SMALLEST_CLASS_BYTES);

    thread.deallocate(kept, 0);
    thread.deallocate(purged, 0);

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._poolResidentBytes, SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._poolPurgedBytes, SMALLEST_CLASS_BYTES);
    EXPECT_EQ(statistics._purgeCount, 1u);

    EXPECT_EQ(thread.allocate(0), kept);
    EXPECT_EQ(thread.allocate(0), purged);

    const unsigned char* const bytes = static_cast<const unsigned char*>(purged);
    for (size_t offset = 0; offset < SMALLEST_CLASS_BYTES; offset += 4096) {
        ASSERT_EQ(bytes[offset], 0) << offset;
    }

    thread.deallocate(kept, 0);
    thread.deallocate(purged, 0);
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

TEST_F(ChunkCacheTest, keepsABlockInTheCacheOfTheThreadFreeingIt) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);
    ChunkThreadCache owner(&cache);

    void* const block = owner.allocate(2);

    size_t freedThere = 0;
    std::thread other([&cache, block, &freedThere] {
        ChunkThreadCache freeing(&cache);
        freeing.deallocate(block, 2);
        freedThere = freeing.getFreeBytes();
    });
    other.join();

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(freedThere, ChunkCache::getClassBytes(2));
    EXPECT_EQ(owner.getFreeBytes(), 0u);
    EXPECT_EQ(statistics._poolResidentBytes, ChunkCache::getClassBytes(2));
    EXPECT_EQ(statistics._blocksOut, 0u);
    EXPECT_EQ(owner.allocate(2), block);

    owner.deallocate(block, 2);
}

TEST_F(ChunkCacheTest, keepsLargeBlocksOutOfTheClasses) {
    ChunkCache cache(16 * MEBIBYTE, 16 * MEBIBYTE);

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

    ChunkCache cache(16 * MEBIBYTE, SMALLEST_CLASS_BYTES);
    ChunkThreadCache thread(&cache);

    void* const block = thread.allocate(0);
    thread.deallocate(block, 0);
    EXPECT_TRUE(__asan_address_is_poisoned(block));

    void* const again = thread.allocate(0);
    EXPECT_FALSE(__asan_address_is_poisoned(again));
    thread.deallocate(again, 0);
}
#endif

TEST_F(ChunkCacheTest, givesThePoolABlockFreedAfterTheThreadsCache) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    ChunkCacheStatistics before;
    getStatistics(cache, before);

    ChunkCacheStatistics held;
    std::thread exiting([&cache, &held] {
        lateHolder.hold(nullptr);
        lateHolder.hold(ChunkCache::allocate(SMALLEST_CLASS_BYTES));
        getStatistics(cache, held);
    });
    exiting.join();

    ChunkCacheStatistics after;
    getStatistics(cache, after);
    EXPECT_EQ(after._blocksOut, before._blocksOut);
    EXPECT_EQ(after._poolPurgedBytes, before._poolPurgedBytes);
    EXPECT_GE(after._poolResidentBytes, held._poolResidentBytes + SMALLEST_CLASS_BYTES);
}

// Eight queries of the 9 legs at once hold 11.7 GB of columns, so no constant cap may make the
// free path purge: what a thread frees stays resident, in its cache or the pool
TEST_F(ChunkCacheTest, keepsWhatAQueryFreesResident) {
    constexpr size_t FREED_BYTES = 3 * KIBIBYTE * MEBIBYTE;
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the global cache is bypassed here, as under ASan; the plain and TSan builds run this path";
    } else if (ChunkPages::getPhysicalBytes() / 2 < FREED_BYTES) {
        GTEST_SKIP() << "half of this machine's memory is under the " << FREED_BYTES << " bytes the test frees";
    }

    ChunkCache& cache = ChunkCache::getGlobal();
    ChunkCacheStatistics before;
    getStatistics(cache, before);

    ChunkCacheStatistics held;
    std::thread query([&cache, &held] {
        std::vector<void*> blocks;
        for (size_t block = 0; block < FREED_BYTES / ChunkCache::MAX_BLOCK_BYTES; block++) {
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
    EXPECT_EQ(after._poolPurgedBytes, before._poolPurgedBytes);
    EXPECT_GE(after._poolResidentBytes, held._poolResidentBytes + FREED_BYTES);
}

// Threads allocate and free blocks of every class, each freeing some of the blocks another
// allocated and reading the statistics while the others run, then exit. Every block is back
// in the pool, and none is lost or doubled.
TEST_F(ChunkCacheTest, accountsForEveryBlockAcrossThreads) {
    constexpr size_t THREAD_COUNT = 8;
    constexpr size_t ROUND_COUNT = 400;

    ChunkCache cache(4 * MEBIBYTE, 64 * MEBIBYTE);
    std::mutex handedMutex;
    std::vector<std::pair<void*, size_t>> handed;

    std::vector<std::thread> threads;
    for (size_t threadIndex = 0; threadIndex < THREAD_COUNT; threadIndex++) {
        threads.emplace_back([&cache, &handedMutex, &handed, threadIndex] {
            ChunkThreadCache thread(&cache);
            std::mt19937 random(static_cast<unsigned>(threadIndex));
            std::vector<std::pair<void*, size_t>> held;

            for (size_t round = 0; round < ROUND_COUNT; round++) {
                const size_t classIndex = random() % 8;
                void* const block = thread.allocate(classIndex);
                memset(block, static_cast<int>(threadIndex), 64);
                held.emplace_back(block, classIndex);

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
                        thread.deallocate(taken.first, taken.second);
                    }
                }

                if (held.size() > 16) {
                    thread.deallocate(held.front().first, held.front().second);
                    held.erase(held.begin());
                }

                if (round % 50 == 0) {
                    ChunkCacheStatistics during;
                    getStatistics(cache, during);
                }
            }

            for (const auto& [block, classIndex] : held) {
                thread.deallocate(block, classIndex);
            }
        });
    }

    for (std::thread& thread : threads) {
        thread.join();
    }

    {
        ChunkThreadCache main(&cache);
        for (const auto& [block, classIndex] : handed) {
            main.deallocate(block, classIndex);
        }
    }

    ChunkCacheStatistics statistics;
    getStatistics(cache, statistics);
    EXPECT_EQ(statistics._blocksOut, 0u);
    EXPECT_EQ(statistics._bytesOut, 0u);
    EXPECT_EQ(statistics._poolResidentBytes + statistics._poolPurgedBytes, statistics._carvedBytes);
}
