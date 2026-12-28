#include "ChunkCache.h"

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <chrono>
#include <new>

#include "AddressSanitizer.h"
#include "ChunkArena.h"
#include "ChunkDecayThread.h"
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

thread_local size_t threadBlockCount {0};

// Never destroyed, as the global cache is. The child of a fork leaves its parent's alone, whose
// thread it does not have, and takes one not started, which its first free starts.
ChunkDecayThread* globalDecayThread {nullptr};

// Trivially destructible, so it still names the thread's arena while the thread's other
// thread_local objects are destroyed after the holder. The cache never destroys an arena.
thread_local ChunkArena* exitedThreadArena {nullptr};

class ThreadArenaHolder {
public:
    ThreadArenaHolder()
        : _arena(ChunkCache::getGlobal().takeArena())
    {
    }

    ~ThreadArenaHolder() {
        exitedThreadArena = _arena;
        ChunkCache::getGlobal().retireArena(_arena);
        globalDecayThread->wake();
    }

    ChunkArena* getArena() const { return _arena; }

private:
    ChunkArena* _arena {nullptr};
};

ChunkArena* getThreadArena() {
    if (exitedThreadArena) {
        return exitedThreadArena;
    }

    thread_local ThreadArenaHolder holder;

    return holder.getArena();
}

void lockGlobalCacheForFork() {
    ChunkCache::getGlobal().lockForFork();
}

void unlockGlobalCacheInParent() {
    ChunkCache::getGlobal().unlockAfterFork();
}

void unlockGlobalCacheInChild() {
    ChunkCache& cache = ChunkCache::getGlobal();
    cache.unlockAfterFork();

    globalDecayThread = new ChunkDecayThread(&cache);
}

void stopGlobalDecayThread() {
    globalDecayThread->stop();
}

ChunkDecayThread& getGlobalDecayThread() {
    ChunkCache::getGlobal();

    return *globalDecayThread;
}

}

ChunkCache::ChunkCache(size_t threadCapBytes, size_t poolCapBytes)
    : _threadCapBytes(threadCapBytes),
    _poolCapBytes(poolCapBytes)
{
}

ChunkCache::~ChunkCache() {
    for (char* const extent : _extents) {
        ChunkPages::release(extent, EXTENT_BYTES);
    }
}

ChunkCache& ChunkCache::getGlobal() {
    // The pool keeps what is freed, as the C library does: running queries can hold more than
    // any constant cap, and purging on the free path makes them fault it back. Half of the
    // machine's memory only stops a runaway.
    static ChunkCache* const cache = []() {
        ChunkCache* const created = new ChunkCache(GLOBAL_THREAD_CAP_BYTES, ChunkPages::getPhysicalBytes() / 2);
        globalDecayThread = new ChunkDecayThread(created);

        const int registered = pthread_atfork(&lockGlobalCacheForFork, &unlockGlobalCacheInParent, &unlockGlobalCacheInChild);
        bioassert(registered == 0, "ChunkCache: pthread_atfork failed with error {}", registered);

        const int stopsAtExit = atexit(&stopGlobalDecayThread);
        bioassert(stopsAtExit == 0, "ChunkCache: atexit failed with error {}", stopsAtExit);

        return created;
    }();

    return *cache;
}

bool ChunkCache::readsBypass(const char* setting) {
    return setting && strcmp(setting, "off") == 0;
}

size_t ChunkCache::getBlockBytes(size_t bytes) {
    const bool servedByRuns = bytes >= MIN_BLOCK_BYTES && bytes <= MAX_BLOCK_BYTES && !bypasses();
    if (!servedByRuns) {
        return bytes;
    }

    return getRunBytes(bytes) - getUnitBytes();
}

// Ranges start at multiples of the unit, and a block starts less than a unit into its range
size_t ChunkCache::getUnitBytes() {
    static const size_t unitBytes = std::min(ChunkPages::getPageSize(), size_t {32 * 1024});

    return unitBytes;
}

size_t ChunkCache::getRunBytes(size_t bytes) {
    const size_t unitBytes = getUnitBytes();

    return (bytes + unitBytes - 1) / unitBytes * unitBytes + unitBytes;
}

char* ChunkCache::getRange(const void* block) {
    const uintptr_t address = reinterpret_cast<uintptr_t>(block);

    return reinterpret_cast<char*>(address & ~(getUnitBytes() - 1));
}

size_t ChunkCache::getBlockOffset(size_t blockIndex) {
    const size_t offsetCount = getUnitBytes() / CACHE_LINE_BYTES;

    return blockIndex * OFFSET_STRIDE % offsetCount * CACHE_LINE_BYTES;
}

size_t ChunkCache::getExtentRunBytes() {
    return EXTENT_BYTES - getUnitBytes();
}

size_t ChunkCache::getThreadBlockCount() {
    return threadBlockCount;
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

    return getThreadArena()->allocate(bytes);
}

void ChunkCache::deallocate(void* block, size_t bytes) {
    if (bytes < MIN_BLOCK_BYTES || bypasses()) {
        ::operator delete(block);
        return;
    } else if (bytes > MAX_BLOCK_BYTES) {
        getGlobal().deallocateLarge(block, bytes);
        return;
    }

    ChunkDecayThread& decayThread = getGlobalDecayThread();
    if (decayThread.sleepsUntilAWake()) {
        getGlobal().advanceTime(readClockMilliseconds());
    }

    ChunkArena::getOwner(block)->deallocate(block, bytes);

    decayThread.wake();
}

ChunkArena* ChunkCache::takeArena() {
    ChunkArena* retired = nullptr;
    {
        const std::lock_guard<std::mutex> lock(_mutex);

        if (_retiredArenas.empty()) {
            _arenas.push_back(std::make_unique<ChunkArena>(this));
            return _arenas.back().get();
        }

        retired = _retiredArenas.back();
        _retiredArenas.pop_back();
    }

    retired->adopt();

    return retired;
}

void ChunkCache::retireArena(ChunkArena* arena) {
    arena->retire();

    const std::lock_guard<std::mutex> lock(_mutex);

    _retiredArenas.push_back(arena);
}

// The cache's lock is taken after an arena's, so the arenas are locked first, those added while
// they were locked included: the cache never destroys an arena, and adds one under its lock
void ChunkCache::lockForFork() {
    size_t lockedArenaCount = 0;

    while (true) {
        _mutex.lock();

        const size_t arenaCount = _arenas.size();
        if (arenaCount == lockedArenaCount) {
            return;
        }

        std::vector<ChunkArena*> addedArenas;
        for (size_t arenaIndex = lockedArenaCount; arenaIndex < arenaCount; arenaIndex++) {
            addedArenas.push_back(_arenas[arenaIndex].get());
        }

        _mutex.unlock();

        for (ChunkArena* const arena : addedArenas) {
            arena->lockForFork();
        }

        lockedArenaCount = arenaCount;
    }
}

void ChunkCache::unlockAfterFork() {
    for (const std::unique_ptr<ChunkArena>& arena : _arenas) {
        arena->unlockAfterFork();
    }

    _mutex.unlock();
}

char* ChunkCache::takeExtent(bool& resident, uint64_t& freedMilliseconds) {
    const std::lock_guard<std::mutex> lock(_mutex);

    if (!_residentExtents.empty()) {
        const std::vector<ChunkPoolExtent>::iterator lowest = std::ranges::min_element(_residentExtents, {}, &ChunkPoolExtent::_extent);
        const ChunkPoolExtent taken = *lowest;
        *lowest = _residentExtents.back();
        _residentExtents.pop_back();

        resident = true;
        freedMilliseconds = taken._freedMilliseconds;
        return taken._extent;
    } else if (!_returnedExtents.empty()) {
        const std::vector<char*>::iterator lowest = std::ranges::min_element(_returnedExtents);
        char* const taken = *lowest;
        *lowest = _returnedExtents.back();
        _returnedExtents.pop_back();

        resident = false;
        freedMilliseconds = 0;
        return taken;
    }

    char* const extent = static_cast<char*>(ChunkPages::reserveAligned(EXTENT_BYTES, EXTENT_BYTES));
    new (extent) ChunkExtentHeader();
    _extents.push_back(extent);

    resident = false;
    freedMilliseconds = 0;

    return extent;
}

void ChunkCache::giveExtent(char* extent, bool resident, uint64_t freedMilliseconds) {
    const size_t runBytes = getExtentRunBytes();

    const std::lock_guard<std::mutex> lock(_mutex);

    const bool keepsResident = resident && (_residentExtents.size() + 1) * runBytes <= _poolCapBytes;
    if (keepsResident) {
        _residentExtents.push_back(ChunkPoolExtent {extent, freedMilliseconds});
        return;
    } else if (resident) {
        purgePages(extent + getUnitBytes(), runBytes);
    }

    _returnedExtents.push_back(extent);
}

void ChunkCache::returnPages(char* begin, size_t bytes) {
    if (ChunkPages::freeLazily(begin, bytes)) {
        _lazyFreeCount.fetch_add(1, std::memory_order_relaxed);
    } else {
        purgePages(begin, bytes);
    }
}

// Each arena is read under its own lock, which a free holds as it leaves a run resident: a free
// that then sees the decay thread awake has its run seen by the thread's next check
bool ChunkCache::holdsResidentFreeMemory() const {
    std::vector<ChunkArena*> arenas;
    {
        const std::lock_guard<std::mutex> lock(_mutex);

        if (!_residentExtents.empty()) {
            return true;
        }

        for (const std::unique_ptr<ChunkArena>& arena : _arenas) {
            arenas.push_back(arena.get());
        }
    }

    return std::ranges::any_of(arenas, [](ChunkArena* arena) { return arena->holdsResidentRuns(); });
}

void ChunkCache::advanceTime(uint64_t nowMilliseconds) {
    _nowMilliseconds.store(nowMilliseconds, std::memory_order_relaxed);
}

void ChunkCache::decay(uint64_t nowMilliseconds) {
    std::vector<ChunkArena*> arenas;
    {
        const std::lock_guard<std::mutex> lock(_mutex);

        size_t kept = 0;
        for (size_t position = 0; position < _residentExtents.size(); position++) {
            const ChunkPoolExtent poolExtent = _residentExtents[position];
            const bool idle = poolExtent._freedMilliseconds + DECAY_MILLISECONDS <= nowMilliseconds;

            if (idle) {
                returnPages(poolExtent._extent + getUnitBytes(), getExtentRunBytes());
                _returnedExtents.push_back(poolExtent._extent);
            } else {
                _residentExtents[kept] = poolExtent;
                kept++;
            }
        }

        _residentExtents.resize(kept);

        for (const std::unique_ptr<ChunkArena>& arena : _arenas) {
            arenas.push_back(arena.get());
        }
    }

    for (ChunkArena* const arena : arenas) {
        arena->decay(nowMilliseconds);
    }
}

void* ChunkCache::allocateLarge(size_t bytes) {
    char* const range = static_cast<char*>(ChunkPages::reserve(bytes + getUnitBytes()));
    _largeBlocksOut.fetch_add(1, std::memory_order_relaxed);
    _largeBytesOut.fetch_add(bytes, std::memory_order_relaxed);

    return range + getBlockOffset(_largeBlocksPlaced.fetch_add(1, std::memory_order_relaxed));
}

void ChunkCache::deallocateLarge(void* block, size_t bytes) {
    ChunkPages::release(getRange(block), bytes + getUnitBytes());
    _largeBlocksOut.fetch_sub(1, std::memory_order_relaxed);
    _largeBytesOut.fetch_sub(bytes, std::memory_order_relaxed);
}

void ChunkCache::getStatistics(ChunkCacheStatistics& statistics) const {
    const std::lock_guard<std::mutex> lock(_mutex);

    statistics = ChunkCacheStatistics {};
    for (const std::unique_ptr<ChunkArena>& arena : _arenas) {
        statistics._blocksOut += arena->getBlocksOut();
        statistics._bytesOut += arena->getBytesOut();
        statistics._arenaResidentBytes += arena->getResidentBytes();
        statistics._arenaReturnedBytes += arena->getReturnedBytes();
    }

    statistics._mappedBytes = _extents.size() * EXTENT_BYTES;
    statistics._poolResidentBytes = _residentExtents.size() * getExtentRunBytes();
    statistics._poolReturnedBytes = _returnedExtents.size() * getExtentRunBytes();
    statistics._lazyFreeCount = _lazyFreeCount.load(std::memory_order_relaxed);
    statistics._purgeCount = _purgeCount.load(std::memory_order_relaxed);
    statistics._largeBlocksOut = _largeBlocksOut.load(std::memory_order_relaxed);
    statistics._largeBytesOut = _largeBytesOut.load(std::memory_order_relaxed);
}

void ChunkCache::purgePages(char* begin, size_t bytes) {
    ChunkPages::purge(begin, bytes);
    _purgeCount.fetch_add(1, std::memory_order_relaxed);
}
