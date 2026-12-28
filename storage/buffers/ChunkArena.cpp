#include "ChunkArena.h"

#include <stdint.h>

#include <algorithm>
#include <utility>

#include "AddressSanitizer.h"

#if defined(TURING_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

#include "ChunkCache.h"

#include "BioAssert.h"

using namespace db;

namespace {

ChunkExtentHeader* getHeader(const void* address) {
    const uintptr_t extent = reinterpret_cast<uintptr_t>(address) & ~(ChunkCache::EXTENT_BYTES - 1);

    return reinterpret_cast<ChunkExtentHeader*>(extent);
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

}

ChunkArena::ChunkArena(ChunkCache* cache)
    : _cache(cache)
{
}

ChunkArena::~ChunkArena() {
}

ChunkArena* ChunkArena::getOwner(const void* block) {
    return getHeader(block)->_arena.load(std::memory_order_acquire);
}

void* ChunkArena::allocate(size_t bytes) {
    const size_t runBytes = ChunkCache::getRunBytes(bytes);

    const std::lock_guard<std::mutex> lock(_mutex);

    char* range = nullptr;
    if (!takeRun(runBytes, range)) {
        addExtent();
        const bool taken = takeRun(runBytes, range);
        bioassert(taken, "ChunkArena::allocate: a run of {} bytes does not fit an extent", runBytes);
    }

    ChunkExtentHeader* const header = getHeader(range);
    if (header->_usedBytes == 0) {
        _unusedExtentCount--;
    }

    header->_usedBytes += runBytes;

    countBlocks(getBlocksOut() + 1, getBytesOut() + runBytes - ChunkCache::getUnitBytes());
    countFreeRuns();

    void* const block = range + ChunkCache::getBlockOffset(_blocksPlaced);
    _blocksPlaced++;
    unpoisonBlock(block, bytes);

    return block;
}

void ChunkArena::deallocate(void* block, size_t bytes) {
    const size_t runBytes = ChunkCache::getRunBytes(bytes);
    char* const range = ChunkCache::getRange(block);
    ChunkExtentHeader* const header = getHeader(range);
    poisonBlock(block, bytes);

    const std::lock_guard<std::mutex> lock(_mutex);

    countBlocks(getBlocksOut() - 1, getBytesOut() - (runBytes - ChunkCache::getUnitBytes()));
    _residentRuns.insert(range, ChunkFreeRun {runBytes, _cache->getNowMilliseconds()});
    header->_usedBytes -= runBytes;

    if (header->_usedBytes == 0) {
        const bool keepsExtent = !_retired && (_unusedExtentCount + 1) * ChunkCache::EXTENT_BYTES <= _cache->getThreadCapBytes();
        if (keepsExtent) {
            _unusedExtentCount++;
        } else {
            giveExtent(reinterpret_cast<char*>(header));
        }
    }

    countFreeRuns();
}

void ChunkArena::decay(uint64_t nowMilliseconds) {
    if (nowMilliseconds < ChunkCache::DECAY_MILLISECONDS) {
        return;
    }

    const std::lock_guard<std::mutex> lock(_mutex);

    std::vector<std::pair<char*, ChunkFreeRun>> idleRuns;
    _residentRuns.takeFreedBy(nowMilliseconds - ChunkCache::DECAY_MILLISECONDS, idleRuns);

    for (const auto& [begin, run] : idleRuns) {
        _cache->returnPages(begin, run._bytes);
        _returnedRuns.insert(begin, ChunkFreeRun {run._bytes, 0});
    }

    countFreeRuns();
}

void ChunkArena::retire() {
    const std::lock_guard<std::mutex> lock(_mutex);

    _retired = true;

    const std::vector<char*> extents = _extents;
    for (char* const extent : extents) {
        if (getHeader(extent)->_usedBytes == 0) {
            giveExtent(extent);
        }
    }

    _unusedExtentCount = 0;
    countFreeRuns();
}

void ChunkArena::adopt() {
    const std::lock_guard<std::mutex> lock(_mutex);

    _retired = false;
}

void ChunkArena::lockForFork() {
    _mutex.lock();
}

void ChunkArena::unlockAfterFork() {
    _mutex.unlock();
}

bool ChunkArena::holdsResidentRuns() {
    const std::lock_guard<std::mutex> lock(_mutex);

    return _residentRuns.getBytes() > 0;
}

bool ChunkArena::takeRun(size_t runBytes, char*& range) {
    ChunkFreeRun run;
    ChunkFreeRuns* runs = nullptr;
    if (_residentRuns.takeFirstFit(runBytes, range, run)) {
        runs = &_residentRuns;
    } else if (_returnedRuns.takeFirstFit(runBytes, range, run)) {
        runs = &_returnedRuns;
    } else {
        return false;
    }

    if (run._bytes > runBytes) {
        runs->insert(range + runBytes, ChunkFreeRun {run._bytes - runBytes, run._freedMilliseconds});
    }

    return true;
}

void ChunkArena::addExtent() {
    bool resident = false;
    uint64_t freedMilliseconds = 0;
    char* const extent = _cache->takeExtent(resident, freedMilliseconds);
    getHeader(extent)->_arena.store(this, std::memory_order_release);

    _extents.push_back(extent);
    _unusedExtentCount++;

    ChunkFreeRuns& runs = resident ? _residentRuns : _returnedRuns;
    runs.insert(extent + ChunkCache::getUnitBytes(), ChunkFreeRun {ChunkCache::getExtentRunBytes(), freedMilliseconds});
}

void ChunkArena::giveExtent(char* extent) {
    char* const runsBegin = extent + ChunkCache::getUnitBytes();
    char* const runsEnd = extent + ChunkCache::EXTENT_BYTES;

    std::vector<std::pair<char*, ChunkFreeRun>> runs;
    _residentRuns.takeWithin(runsBegin, runsEnd, runs);

    const bool resident = !runs.empty();
    uint64_t freedMilliseconds = 0;
    if (resident) {
        const auto earliest = std::ranges::min_element(runs, {}, [](const std::pair<char*, ChunkFreeRun>& entry) {
            return entry.second._freedMilliseconds;
        });
        freedMilliseconds = earliest->second._freedMilliseconds;
    }

    runs.clear();
    _returnedRuns.takeWithin(runsBegin, runsEnd, runs);

    _extents.erase(std::ranges::find(_extents, extent));
    _cache->giveExtent(extent, resident, freedMilliseconds);
}

void ChunkArena::countBlocks(size_t blocksOut, size_t bytesOut) {
    _blocksOut.store(blocksOut, std::memory_order_relaxed);
    _bytesOut.store(bytesOut, std::memory_order_relaxed);
}

void ChunkArena::countFreeRuns() {
    _residentBytes.store(_residentRuns.getBytes(), std::memory_order_relaxed);
    _returnedBytes.store(_returnedRuns.getBytes(), std::memory_order_relaxed);
}
