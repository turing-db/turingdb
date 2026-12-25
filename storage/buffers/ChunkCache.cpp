#include "ChunkCache.h"

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <bit>
#include <chrono>
#include <new>

#include "AddressSanitizer.h"

#if defined(TURING_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

#include "ChunkPages.h"

#include "BioAssert.h"

using namespace db;

namespace {

#if defined(TURING_ADDRESS_SANITIZER)
constexpr bool UNDER_ASAN = true;
#else
constexpr bool UNDER_ASAN = false;
#endif

constexpr size_t GLOBAL_THREAD_CAP_BYTES = 64 * 1024 * 1024;
constexpr size_t CACHE_LINE_BYTES = 64;
// Odd, so that blocks placed one after another take every offset before one repeats
constexpr size_t OFFSET_STRIDE = 37;

// Ranges start at multiples of the slack, which every class is a multiple of, and a block
// starts less than a slack into its range
size_t getSlackBytes() {
    static const size_t slackBytes = std::min(ChunkPages::getPageSize(), size_t {32 * 1024});

    return slackBytes;
}

char* findRange(void* block) {
    const uintptr_t address = reinterpret_cast<uintptr_t>(block);

    return reinterpret_cast<char*>(address & ~(getSlackBytes() - 1));
}

void poisonBlock(void* block, size_t bytes) {
#if defined(TURING_ADDRESS_SANITIZER)
    ASAN_POISON_MEMORY_REGION(block, bytes);
#endif
}

void unpoisonBlock(void* block, size_t bytes) {
#if defined(TURING_ADDRESS_SANITIZER)
    ASAN_UNPOISON_MEMORY_REGION(block, bytes);
#endif
}

enum class ThreadCacheState : uint8_t {
    Unborn,
    Alive,
    Dead,
};

// Trivially destructible, so it still reads Dead while the thread's other thread_local
// objects are destroyed after its cache
thread_local ThreadCacheState threadCacheState {ThreadCacheState::Unborn};
thread_local size_t threadBlockCount {0};
thread_local uint64_t threadDecayedMilliseconds {0};

class ThreadCacheHolder {
public:
    ThreadCacheHolder()
        : _cache(&ChunkCache::getGlobal())
    {
        threadCacheState = ThreadCacheState::Alive;
    }

    ~ThreadCacheHolder() {
        threadCacheState = ThreadCacheState::Dead;
    }

    ChunkThreadCache& getCache() { return _cache; }

private:
    ChunkThreadCache _cache;
};

ChunkThreadCache& threadCache() {
    thread_local ThreadCacheHolder holder;

    return holder.getCache();
}

}

ChunkCache::ChunkCache(size_t threadCapBytes, size_t poolCapBytes)
    : _threadCapBytes(threadCapBytes),
    _poolCapBytes(poolCapBytes)
{
}

ChunkCache::~ChunkCache() {
    for (const auto& [begin, bytes] : _extents) {
        ChunkPages::release(begin, bytes);
    }
}

ChunkCache& ChunkCache::getGlobal() {
    // The pool keeps what is freed, as the C library does: running queries can hold more than
    // any constant cap, and purging on the free path makes them fault it back. Half of the
    // machine's memory only stops a runaway.
    static ChunkCache* const cache = new ChunkCache(GLOBAL_THREAD_CAP_BYTES, ChunkPages::getPhysicalBytes() / 2);

    return *cache;
}

bool ChunkCache::readsBypass(const char* setting) {
    return setting && strcmp(setting, "off") == 0;
}

size_t ChunkCache::getBlockBytes(size_t bytes) {
    const bool servedByClasses = bytes >= MIN_BLOCK_BYTES && bytes <= MAX_BLOCK_BYTES && !bypasses();
    if (!servedByClasses) {
        return bytes;
    }

    return getClassBytes(getClassIndex(bytes));
}

size_t ChunkCache::getThreadBlockCount() {
    return threadBlockCount;
}

void ChunkCache::decayIdleBlocks(uint64_t nowMilliseconds) {
    const bool threadTicks = !bypasses() && nowMilliseconds >= threadDecayedMilliseconds + TICK_MILLISECONDS;
    if (!threadTicks) {
        return;
    }

    threadDecayedMilliseconds = nowMilliseconds;

    ChunkCache& cache = getGlobal();
    cache.advanceTime(nowMilliseconds);

    if (threadCacheState == ThreadCacheState::Alive) {
        threadCache().decay(nowMilliseconds);
    }

    uint64_t poolDecayed = cache._poolDecayedMilliseconds.load(std::memory_order_relaxed);
    const bool poolTicks = nowMilliseconds >= poolDecayed + TICK_MILLISECONDS
                        && cache._poolDecayedMilliseconds.compare_exchange_strong(poolDecayed, nowMilliseconds, std::memory_order_relaxed);
    if (poolTicks) {
        cache.decayPool(nowMilliseconds);
    }
}

uint64_t ChunkCache::readClockMilliseconds() {
    const std::chrono::steady_clock::duration sinceEpoch = std::chrono::steady_clock::now().time_since_epoch();

    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(sinceEpoch).count());
}

bool ChunkCache::bypasses() {
    static const bool bypassed = UNDER_ASAN || readsBypass(getenv("TURING_CHUNK_CACHE"));

    return bypassed;
}

void* ChunkCache::allocate(size_t bytes) {
    if (bytes < MIN_BLOCK_BYTES || bypasses()) {
        return ::operator new(bytes);
    }

    threadBlockCount++;
    if (bytes > MAX_BLOCK_BYTES) {
        return getGlobal().allocateLarge(bytes);
    }

    const size_t classIndex = getClassIndex(bytes);
    if (threadCacheState == ThreadCacheState::Dead) {
        ChunkCache& cache = getGlobal();
        cache.countBlockTakenWithoutThreadCache(getClassBytes(classIndex));
        return cache.takeBlock(classIndex);
    }

    return threadCache().allocate(classIndex);
}

void ChunkCache::deallocate(void* block, size_t bytes) {
    if (bytes < MIN_BLOCK_BYTES || bypasses()) {
        ::operator delete(block);
        return;
    } else if (bytes > MAX_BLOCK_BYTES) {
        getGlobal().deallocateLarge(block, bytes);
        return;
    }

    // A thread whose cache is not made, or already destroyed, hands the block to the pool
    const size_t classIndex = getClassIndex(bytes);
    if (threadCacheState != ThreadCacheState::Alive) {
        ChunkCache& cache = getGlobal();
        cache.countBlockGivenWithoutThreadCache(getClassBytes(classIndex));
        cache.giveBlock(ChunkFreeBlock {block, cache.getNowMilliseconds()}, classIndex);
        return;
    }

    threadCache().deallocate(block, classIndex);
}

void* ChunkCache::takeBlock(size_t classIndex) {
    const size_t classBytes = getClassBytes(classIndex);

    const std::lock_guard<std::mutex> lock(_mutex);

    std::vector<ChunkFreeBlock>& resident = _residentBlocks[classIndex];
    std::vector<void*>& lazy = _lazyBlocks[classIndex];
    std::vector<void*>& purged = _purgedBlocks[classIndex];

    void* block = nullptr;
    if (!resident.empty()) {
        block = resident.back()._block;
        resident.pop_back();
        _residentBytes -= classBytes;
    } else if (!lazy.empty()) {
        block = lazy.back();
        lazy.pop_back();
        _lazyBytes -= classBytes;
    } else if (!purged.empty()) {
        block = purged.back();
        purged.pop_back();
        _purgedBytes -= classBytes;
    } else {
        return carveBlock(classBytes);
    }

    unpoisonBlock(block, classBytes);

    return block;
}

void ChunkCache::giveBlock(ChunkFreeBlock freeBlock, size_t classIndex) {
    const size_t classBytes = getClassBytes(classIndex);
    poisonBlock(freeBlock._block, classBytes);

    const std::lock_guard<std::mutex> lock(_mutex);

    if (_residentBytes + classBytes > _poolCapBytes) {
        purgeBlock(freeBlock._block, classIndex);
        return;
    }

    _residentBlocks[classIndex].push_back(freeBlock);
    _residentBytes += classBytes;
}

void ChunkCache::advanceTime(uint64_t nowMilliseconds) {
    _nowMilliseconds.store(nowMilliseconds, std::memory_order_relaxed);
}

void ChunkCache::decayPool(uint64_t nowMilliseconds) {
    const std::lock_guard<std::mutex> lock(_mutex);

    for (size_t classIndex = 0; classIndex < CLASS_COUNT; classIndex++) {
        std::vector<ChunkFreeBlock>& resident = _residentBlocks[classIndex];
        const size_t classBytes = getClassBytes(classIndex);

        size_t kept = 0;
        for (size_t position = 0; position < resident.size(); position++) {
            const ChunkFreeBlock freeBlock = resident[position];
            const bool idle = freeBlock._freedMilliseconds + DECAY_MILLISECONDS <= nowMilliseconds;

            if (idle) {
                const bool freedLazily = ChunkPages::freeLazily(findRange(freeBlock._block), classBytes + getSlackBytes());
                if (freedLazily) {
                    _lazyBlocks[classIndex].push_back(freeBlock._block);
                    _lazyBytes += classBytes;
                    _lazyFreeCount++;
                } else {
                    purgeBlock(freeBlock._block, classIndex);
                }

                _residentBytes -= classBytes;
            } else {
                resident[kept] = freeBlock;
                kept++;
            }
        }

        resident.resize(kept);
    }
}

void* ChunkCache::allocateLarge(size_t bytes) {
    char* const range = static_cast<char*>(ChunkPages::reserve(bytes + getSlackBytes()));
    _largeBlocksOut.fetch_add(1, std::memory_order_relaxed);
    _largeBytesOut.fetch_add(bytes, std::memory_order_relaxed);

    return placeBlock(range);
}

void ChunkCache::deallocateLarge(void* block, size_t bytes) {
    ChunkPages::release(findRange(block), bytes + getSlackBytes());
    _largeBlocksOut.fetch_sub(1, std::memory_order_relaxed);
    _largeBytesOut.fetch_sub(bytes, std::memory_order_relaxed);
}

void ChunkCache::addThreadCache(ChunkThreadCache* threadCache) {
    const std::lock_guard<std::mutex> lock(_mutex);

    _threadCaches.push_back(threadCache);
}

void ChunkCache::removeThreadCache(ChunkThreadCache* threadCache) {
    const std::lock_guard<std::mutex> lock(_mutex);

    _threadCaches.erase(std::ranges::find(_threadCaches, threadCache));
    _blocksTakenWithoutThreadCache += threadCache->getBlocksTaken();
    _blocksGivenWithoutThreadCache += threadCache->getBlocksGiven();
    _bytesTakenWithoutThreadCache += threadCache->getBytesTaken();
    _bytesGivenWithoutThreadCache += threadCache->getBytesGiven();
}

void ChunkCache::countBlockTakenWithoutThreadCache(size_t classBytes) {
    const std::lock_guard<std::mutex> lock(_mutex);

    _blocksTakenWithoutThreadCache++;
    _bytesTakenWithoutThreadCache += classBytes;
}

void ChunkCache::countBlockGivenWithoutThreadCache(size_t classBytes) {
    const std::lock_guard<std::mutex> lock(_mutex);

    _blocksGivenWithoutThreadCache++;
    _bytesGivenWithoutThreadCache += classBytes;
}

void ChunkCache::getStatistics(ChunkCacheStatistics& statistics) const {
    const std::lock_guard<std::mutex> lock(_mutex);

    size_t blocksTaken = _blocksTakenWithoutThreadCache;
    size_t blocksGiven = _blocksGivenWithoutThreadCache;
    size_t bytesTaken = _bytesTakenWithoutThreadCache;
    size_t bytesGiven = _bytesGivenWithoutThreadCache;
    for (const ChunkThreadCache* const threadCache : _threadCaches) {
        blocksTaken += threadCache->getBlocksTaken();
        blocksGiven += threadCache->getBlocksGiven();
        bytesTaken += threadCache->getBytesTaken();
        bytesGiven += threadCache->getBytesGiven();
    }

    statistics._mappedBytes = _mappedBytes;
    statistics._carvedBytes = _carvedBytes;
    statistics._blocksOut = blocksTaken - blocksGiven;
    statistics._bytesOut = bytesTaken - bytesGiven;
    statistics._poolResidentBytes = _residentBytes;
    statistics._poolLazyBytes = _lazyBytes;
    statistics._poolPurgedBytes = _purgedBytes;
    statistics._lazyFreeCount = _lazyFreeCount;
    statistics._purgeCount = _purgeCount;
    statistics._largeBlocksOut = _largeBlocksOut.load(std::memory_order_relaxed);
    statistics._largeBytesOut = _largeBytesOut.load(std::memory_order_relaxed);
}

// The classes are 64 KiB times 1, 1.5, 2, 3, 4, 6 ... up to 32 MiB
size_t ChunkCache::getClassIndex(size_t bytes) {
    if (bytes <= MIN_BLOCK_BYTES) {
        return 0;
    }

    const size_t power = static_cast<size_t>(std::bit_width(bytes - 1));
    const size_t threeQuarters = size_t {3} << (power - 2);

    if (bytes <= threeQuarters) {
        return 2 * power - 33;
    }

    return 2 * power - 32;
}

size_t ChunkCache::getClassBytes(size_t classIndex) {
    bioassert(classIndex < CLASS_COUNT, "ChunkCache::getClassBytes: no class {}", classIndex);

    const size_t power = 16 + classIndex / 2;
    if (classIndex % 2 == 0) {
        return size_t {1} << power;
    }

    return size_t {3} << (power - 1);
}

void ChunkCache::purgeBlock(void* block, size_t classIndex) {
    const size_t classBytes = getClassBytes(classIndex);

    ChunkPages::purge(findRange(block), classBytes + getSlackBytes());
    _purgedBlocks[classIndex].push_back(block);
    _purgedBytes += classBytes;
    _purgeCount++;
}

void* ChunkCache::carveBlock(size_t classBytes) {
    const size_t rangeBytes = classBytes + getSlackBytes();
    if (static_cast<size_t>(_extentEnd - _extentNext) < rangeBytes) {
        char* const extent = static_cast<char*>(ChunkPages::reserve(EXTENT_BYTES));
        _extents.emplace_back(extent, EXTENT_BYTES);
        _mappedBytes += EXTENT_BYTES;
        _extentNext = extent;
        _extentEnd = extent + EXTENT_BYTES;
    }

    char* const range = _extentNext;
    _extentNext += rangeBytes;
    _carvedBytes += classBytes;

    return placeBlock(range);
}

void* ChunkCache::placeBlock(char* range) {
    const size_t offsetCount = getSlackBytes() / CACHE_LINE_BYTES;
    const size_t blockIndex = _blocksPlaced.fetch_add(1, std::memory_order_relaxed);

    return range + blockIndex * OFFSET_STRIDE % offsetCount * CACHE_LINE_BYTES;
}

ChunkThreadCache::ChunkThreadCache(ChunkCache* cache)
    : _cache(cache)
{
    _cache->addThreadCache(this);
}

ChunkThreadCache::~ChunkThreadCache() {
    for (size_t classIndex = 0; classIndex < ChunkCache::CLASS_COUNT; classIndex++) {
        for (const ChunkFreeBlock& freeBlock : _freeBlocks[classIndex]) {
            _cache->giveBlock(freeBlock, classIndex);
        }
    }

    _cache->removeThreadCache(this);
}

void* ChunkThreadCache::allocate(size_t classIndex) {
    const size_t classBytes = ChunkCache::getClassBytes(classIndex);
    countTaken(classBytes);

    std::vector<ChunkFreeBlock>& blocks = _freeBlocks[classIndex];
    if (blocks.empty()) {
        return _cache->takeBlock(classIndex);
    }

    void* const block = blocks.back()._block;
    blocks.pop_back();
    _freeBytes -= classBytes;

    unpoisonBlock(block, classBytes);

    return block;
}

void ChunkThreadCache::deallocate(void* block, size_t classIndex) {
    const size_t classBytes = ChunkCache::getClassBytes(classIndex);
    countGiven(classBytes);

    const ChunkFreeBlock freeBlock {block, _cache->getNowMilliseconds()};
    if (_freeBytes + classBytes > _cache->getThreadCapBytes()) {
        _cache->giveBlock(freeBlock, classIndex);
        return;
    }

    poisonBlock(block, classBytes);
    _freeBlocks[classIndex].push_back(freeBlock);
    _freeBytes += classBytes;
}

void ChunkThreadCache::decay(uint64_t nowMilliseconds) {
    for (size_t classIndex = 0; classIndex < ChunkCache::CLASS_COUNT; classIndex++) {
        std::vector<ChunkFreeBlock>& blocks = _freeBlocks[classIndex];
        const size_t classBytes = ChunkCache::getClassBytes(classIndex);

        size_t kept = 0;
        for (size_t position = 0; position < blocks.size(); position++) {
            const ChunkFreeBlock freeBlock = blocks[position];
            const bool idle = freeBlock._freedMilliseconds + ChunkCache::DECAY_MILLISECONDS <= nowMilliseconds;

            if (idle) {
                _cache->giveBlock(freeBlock, classIndex);
                _freeBytes -= classBytes;
            } else {
                blocks[kept] = freeBlock;
                kept++;
            }
        }

        blocks.resize(kept);
    }
}

void ChunkThreadCache::countTaken(size_t classBytes) {
    _blocksTaken.store(_blocksTaken.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    _bytesTaken.store(_bytesTaken.load(std::memory_order_relaxed) + classBytes, std::memory_order_relaxed);
}

void ChunkThreadCache::countGiven(size_t classBytes) {
    _blocksGiven.store(_blocksGiven.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    _bytesGiven.store(_bytesGiven.load(std::memory_order_relaxed) + classBytes, std::memory_order_relaxed);
}
