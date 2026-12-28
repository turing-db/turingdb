#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <mutex>
#include <vector>

#include "ChunkFreeRuns.h"

namespace db {

class ChunkArena;
class ChunkCache;

// The first unit of every extent: the extent is aligned to its size, so a block finds the arena
// that owns it from its own address
struct ChunkExtentHeader {
    std::atomic<ChunkArena*> _arena {nullptr};
    size_t _usedBytes {0};
};

// The extents one thread carves its blocks from. A block is a run of units in an extent: a
// request takes the free run at the lowest address that holds it and splits it, and a freed
// run merges with the free runs either side of it, as glibc's, jemalloc's and TCMalloc's page
// heaps do. Runs still resident are kept apart from those given back to the kernel or never
// touched, and a request takes the resident ones first. A block freed on any thread comes back
// here. An extent no block uses goes to the pool past the thread cap, and every such extent
// once the thread has exited; the next thread takes the arena over.
class ChunkArena {
public:
    explicit ChunkArena(ChunkCache* cache);
    ~ChunkArena();

    ChunkArena(const ChunkArena&) = delete;
    ChunkArena(ChunkArena&&) = delete;
    ChunkArena& operator=(const ChunkArena&) = delete;
    ChunkArena& operator=(ChunkArena&&) = delete;

    static ChunkArena* getOwner(const void* block);

    void* allocate(size_t bytes);
    void deallocate(void* block, size_t bytes);

    // Gives the kernel the resident runs freed a decay time before @param nowMilliseconds
    void decay(uint64_t nowMilliseconds);

    void retire();
    void adopt();

    void lockForFork();
    void unlockAfterFork();

    bool holdsResidentRuns();

    size_t getBlocksOut() const { return _blocksOut.load(std::memory_order_relaxed); }
    size_t getBytesOut() const { return _bytesOut.load(std::memory_order_relaxed); }
    size_t getResidentBytes() const { return _residentBytes.load(std::memory_order_relaxed); }
    size_t getReturnedBytes() const { return _returnedBytes.load(std::memory_order_relaxed); }

private:
    ChunkCache* _cache {nullptr};

    std::mutex _mutex;
    ChunkFreeRuns _residentRuns;
    ChunkFreeRuns _returnedRuns;
    std::vector<char*> _extents;
    size_t _unusedExtentCount {0};
    size_t _blocksPlaced {0};
    bool _retired {false};

    // Written under the mutex alone, with a plain load and store: atomic only so that the
    // statistics may read them from another thread
    std::atomic<size_t> _blocksOut {0};
    std::atomic<size_t> _bytesOut {0};
    std::atomic<size_t> _residentBytes {0};
    std::atomic<size_t> _returnedBytes {0};

    bool takeRun(size_t runBytes, char*& range);
    void addExtent();
    void giveExtent(char* extent);
    void countBlocks(size_t blocksOut, size_t bytesOut);
    void countFreeRuns();
};

}
