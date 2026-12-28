#include "ChunkDecayThread.h"

#include <stdint.h>

#include <chrono>

#include "ChunkCache.h"

using namespace db;

ChunkDecayThread::ChunkDecayThread(ChunkCache* cache)
    : _cache(cache)
{
}

ChunkDecayThread::~ChunkDecayThread() {
    stop();
}

// A free reads the flag after the lock it freed under, and the thread sets it before it checks
// under that lock: the thread sees the memory or the free sees the flag. The time moves before
// the flag clears, so a free that sees the thread awake stamps its run with the time it ran at.
void ChunkDecayThread::wake() {
    if (!_sleepsUntilAWake.load(std::memory_order_relaxed)) {
        return;
    }

    _cache->advanceTime(ChunkCache::readClockMilliseconds());

    if (!_sleepsUntilAWake.exchange(false, std::memory_order_acq_rel)) {
        return;
    }

    const std::lock_guard<std::mutex> lock(_mutex);

    if (_stops) {
        return;
    } else if (_thread.joinable()) {
        _wakes.notify_one();
    } else {
        _thread = std::thread(&ChunkDecayThread::run, this);
    }
}

void ChunkDecayThread::stop() {
    {
        const std::lock_guard<std::mutex> lock(_mutex);

        _stops = true;
        _sleepsUntilAWake.store(false, std::memory_order_relaxed);
    }

    _wakes.notify_one();

    if (_thread.joinable()) {
        _thread.join();
    }
}

void ChunkDecayThread::run() {
    const std::chrono::milliseconds tick {ChunkCache::TICK_MILLISECONDS};

    std::unique_lock<std::mutex> lock(_mutex);

    while (!_stops) {
        lock.unlock();

        const uint64_t nowMilliseconds = ChunkCache::readClockMilliseconds();
        _cache->advanceTime(nowMilliseconds);
        _cache->decay(nowMilliseconds);

        lock.lock();

        _sleepsUntilAWake.exchange(true, std::memory_order_acq_rel);

        if (_cache->holdsResidentFreeMemory()) {
            _sleepsUntilAWake.store(false, std::memory_order_release);
            _wakes.wait_for(lock, tick, [this]() { return _stops; });
        } else {
            _wakes.wait(lock, [this]() { return _stops || !_sleepsUntilAWake.load(std::memory_order_acquire); });
        }
    }
}
