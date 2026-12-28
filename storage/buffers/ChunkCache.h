#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

namespace db {

class ChunkArena;

struct ChunkCacheStatistics {
    size_t _mappedBytes {0};
    size_t _blocksOut {0};
    size_t _bytesOut {0};
    size_t _arenaResidentBytes {0};
    size_t _arenaReturnedBytes {0};
    size_t _poolResidentBytes {0};
    size_t _poolReturnedBytes {0};
    size_t _lazyFreeCount {0};
    size_t _purgeCount {0};
    size_t _largeBlocksOut {0};
    size_t _largeBytesOut {0};
};

struct ChunkPoolExtent {
    char* _extent {nullptr};
    uint64_t _freedMilliseconds {0};
};

// Blocks of 64 KiB to 32 MiB, carved as runs of whole units from extents of 64 MiB outside the
// C library's heaps. Each thread carves its blocks from the extents of its own arena. An extent
// no block uses goes to the pool, which hands it to the next arena short of room, and past the
// pool's cap gives its pages back. Free memory left unused for the decay time is the kernel's
// to take, from the next tick of any thread. A block starts its own number of cache lines into
// its run, as jemalloc's opt.cache_oblivious does: blocks that all start at multiples of a page
// put the same row of every column in the same cache sets.
class ChunkCache {
public:
    static constexpr size_t MIN_BLOCK_BYTES = 64 * 1024;
    static constexpr size_t MAX_BLOCK_BYTES = 32 * 1024 * 1024;
    static constexpr size_t EXTENT_BYTES = 64 * 1024 * 1024;
    // jemalloc's default decay for its dirty pages
    static constexpr uint64_t DECAY_MILLISECONDS = 10 * 1000;
    static constexpr uint64_t TICK_MILLISECONDS = 1000;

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

    // A block of at least @param bytes from the calling thread's arena of the global cache. A
    // smaller block than MIN_BLOCK_BYTES, or any block where the cache is bypassed, comes from
    // operator new; a larger one than MAX_BLOCK_BYTES is mapped for itself.
    static void* allocate(size_t bytes);
    static void deallocate(void* block, size_t bytes);

    // The bytes of the block allocate(@param bytes) hands out: @param bytes up to whole units
    // where runs serve it, @param bytes otherwise
    static size_t getBlockBytes(size_t bytes);

    // A page, or 32 KiB where pages are larger. A run is whole units and starts at a multiple
    // of one, and the run of a block holds one unit more than the block, for its offset.
    static size_t getUnitBytes();
    static size_t getRunBytes(size_t bytes);
    static char* getRange(const void* block);
    static size_t getBlockOffset(size_t blockIndex);

    // The bytes of an extent's runs: all of it but the unit of its header
    static size_t getExtentRunBytes();

    // The blocks allocate() handed the calling thread from the arenas or as large blocks,
    // which operator new never sees
    static size_t getThreadBlockCount();

    // The calling thread's tick, at most one a second, and the cache's, at most one a second
    // across threads: the global cache's time moves to @param nowMilliseconds, and the cache
    // gives back the pages freed a decay time before it
    static void decayIdleBlocks(uint64_t nowMilliseconds);
    static uint64_t readClockMilliseconds();

    // An arena for a thread: one a thread that exited left, or a new one
    ChunkArena* takeArena();
    void retireArena(ChunkArena* arena);

    // The global cache's pthread_atfork handlers, as jemalloc's: every lock of the cache is held
    // across fork(), so that the child, whose one thread is the one that forked, finds none held
    void lockForFork();
    void unlockAfterFork();

    char* takeExtent(bool& resident, uint64_t& freedMilliseconds);
    void giveExtent(char* extent, bool resident, uint64_t freedMilliseconds);

    // Lets the kernel take the pages of a range when it needs memory, or purges them where the
    // kernel refuses
    void returnPages(char* begin, size_t bytes);

    void decay(uint64_t nowMilliseconds);

    // The time a free stamps its run with: the ticks move it, so a free reads no clock
    void advanceTime(uint64_t nowMilliseconds);
    uint64_t getNowMilliseconds() const { return _nowMilliseconds.load(std::memory_order_relaxed); }

    void* allocateLarge(size_t bytes);
    void deallocateLarge(void* block, size_t bytes);

    size_t getThreadCapBytes() const { return _threadCapBytes; }
    void getStatistics(ChunkCacheStatistics& statistics) const;

private:
    size_t _threadCapBytes {0};
    size_t _poolCapBytes {0};

    // Taken after an arena's lock, never before it
    mutable std::mutex _mutex;
    std::vector<std::unique_ptr<ChunkArena>> _arenas;
    std::vector<ChunkArena*> _retiredArenas;
    std::vector<char*> _extents;
    std::vector<ChunkPoolExtent> _residentExtents;
    std::vector<char*> _returnedExtents;

    std::atomic<size_t> _lazyFreeCount {0};
    std::atomic<size_t> _purgeCount {0};
    std::atomic<size_t> _largeBlocksOut {0};
    std::atomic<size_t> _largeBytesOut {0};
    std::atomic<size_t> _largeBlocksPlaced {0};
    std::atomic<uint64_t> _nowMilliseconds {0};
    std::atomic<uint64_t> _decayedMilliseconds {0};

    void purgePages(char* begin, size_t bytes);
};

}
