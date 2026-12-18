#pragma once

#include <stddef.h>

#include <array>
#include <atomic>
#include <mutex>
#include <utility>
#include <vector>

namespace db {

class ChunkThreadCache;

struct ChunkCacheStatistics {
    size_t _mappedBytes {0};
    size_t _carvedBytes {0};
    size_t _blocksOut {0};
    size_t _bytesOut {0};
    size_t _poolResidentBytes {0};
    size_t _poolPurgedBytes {0};
    size_t _purgeCount {0};
    size_t _largeBlocksOut {0};
    size_t _largeBytesOut {0};
};

// Blocks of 64 KiB to 32 MiB, kept by size class outside the C library's heaps. A thread
// keeps the blocks it frees, most recently freed first, up to the thread cap; past it a
// block goes to the pool every thread takes from, and past the pool's cap its pages are
// given back. A block goes to the cache of the thread that frees it, wherever it came from.
class ChunkCache {
public:
    static constexpr size_t MIN_BLOCK_BYTES = 64 * 1024;
    static constexpr size_t MAX_BLOCK_BYTES = 32 * 1024 * 1024;
    static constexpr size_t CLASS_COUNT = 19;
    static constexpr size_t EXTENT_BYTES = 64 * 1024 * 1024;

    ChunkCache(size_t threadCapBytes, size_t poolCapBytes);
    ~ChunkCache();

    ChunkCache(const ChunkCache&) = delete;
    ChunkCache(ChunkCache&&) = delete;
    ChunkCache& operator=(const ChunkCache&) = delete;
    ChunkCache& operator=(ChunkCache&&) = delete;

    // The process's cache. It is never destroyed, so a block freed at exit still finds it.
    static ChunkCache& getGlobal();

    // Whether every block comes from operator new: under ASan, which then sees every use
    // after free, and where TURING_CHUNK_CACHE is "off", so that DHAT sees every block
    static bool bypasses();
    static bool readsBypass(const char* setting);

    // A block of at least @param bytes from the calling thread's cache of the global cache. A
    // smaller block than MIN_BLOCK_BYTES, or any block where the cache is bypassed, comes from
    // operator new; a larger one than MAX_BLOCK_BYTES is mapped for itself.
    static void* allocate(size_t bytes);
    static void deallocate(void* block, size_t bytes);

    // The bytes of the block allocate(@param bytes) hands out: its class's where the classes
    // serve it, @param bytes otherwise
    static size_t getBlockBytes(size_t bytes);

    // The blocks allocate() handed the calling thread from the classes or as large blocks,
    // which operator new never sees
    static size_t getThreadBlockCount();

    void* takeBlock(size_t classIndex);
    void giveBlock(void* block, size_t classIndex);

    void* allocateLarge(size_t bytes);
    void deallocateLarge(void* block, size_t bytes);

    void addThreadCache(ChunkThreadCache* threadCache);
    void removeThreadCache(ChunkThreadCache* threadCache);

    void countBlockTakenWithoutThreadCache(size_t classBytes);
    void countBlockGivenWithoutThreadCache(size_t classBytes);

    size_t getThreadCapBytes() const { return _threadCapBytes; }
    void getStatistics(ChunkCacheStatistics& statistics) const;

    static size_t getClassIndex(size_t bytes);
    static size_t getClassBytes(size_t classIndex);

private:
    size_t _threadCapBytes {0};
    size_t _poolCapBytes {0};

    mutable std::mutex _mutex;
    std::array<std::vector<void*>, CLASS_COUNT> _residentBlocks;
    std::array<std::vector<void*>, CLASS_COUNT> _purgedBlocks;
    std::vector<std::pair<char*, size_t>> _extents;
    char* _extentNext {nullptr};
    char* _extentEnd {nullptr};
    size_t _residentBytes {0};
    size_t _purgedBytes {0};
    size_t _mappedBytes {0};
    size_t _carvedBytes {0};
    size_t _purgeCount {0};
    std::vector<ChunkThreadCache*> _threadCaches;
    size_t _blocksTakenWithoutThreadCache {0};
    size_t _blocksGivenWithoutThreadCache {0};
    size_t _bytesTakenWithoutThreadCache {0};
    size_t _bytesGivenWithoutThreadCache {0};

    std::atomic<size_t> _largeBlocksOut {0};
    std::atomic<size_t> _largeBytesOut {0};

    void* carveBlock(size_t classBytes);
};

// The blocks one thread freed, by class, most recently freed first
class ChunkThreadCache {
public:
    explicit ChunkThreadCache(ChunkCache* cache);
    ~ChunkThreadCache();

    ChunkThreadCache(const ChunkThreadCache&) = delete;
    ChunkThreadCache(ChunkThreadCache&&) = delete;
    ChunkThreadCache& operator=(const ChunkThreadCache&) = delete;
    ChunkThreadCache& operator=(ChunkThreadCache&&) = delete;

    void* allocate(size_t classIndex);
    void deallocate(void* block, size_t classIndex);

    size_t getFreeBytes() const { return _freeBytes; }
    size_t getBlocksTaken() const { return _blocksTaken.load(std::memory_order_relaxed); }
    size_t getBlocksGiven() const { return _blocksGiven.load(std::memory_order_relaxed); }
    size_t getBytesTaken() const { return _bytesTaken.load(std::memory_order_relaxed); }
    size_t getBytesGiven() const { return _bytesGiven.load(std::memory_order_relaxed); }

private:
    ChunkCache* _cache {nullptr};
    std::array<std::vector<void*>, ChunkCache::CLASS_COUNT> _freeBlocks;
    size_t _freeBytes {0};

    // Written by the owning thread alone, with a plain load and store: atomic only so that
    // the statistics may read them from another thread
    std::atomic<size_t> _blocksTaken {0};
    std::atomic<size_t> _blocksGiven {0};
    std::atomic<size_t> _bytesTaken {0};
    std::atomic<size_t> _bytesGiven {0};

    void countTaken(size_t classBytes);
    void countGiven(size_t classBytes);
};

}
