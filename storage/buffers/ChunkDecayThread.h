#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace db {

class ChunkCache;

// The thread that gives the kernel the memory a cache has left idle, as jemalloc's
// background_thread and TCMalloc's background release do. It starts on the first wake, ticks
// once a tick while the cache holds free memory still resident, and sleeps while it holds none,
// until the next wake.
class ChunkDecayThread {
public:
    explicit ChunkDecayThread(ChunkCache* cache);
    ~ChunkDecayThread();

    ChunkDecayThread(const ChunkDecayThread&) = delete;
    ChunkDecayThread(ChunkDecayThread&&) = delete;
    ChunkDecayThread& operator=(const ChunkDecayThread&) = delete;
    ChunkDecayThread& operator=(ChunkDecayThread&&) = delete;

    // Whether the thread sleeps until a wake, or has not started: the cache's time has not
    // moved since, so a free moves it before it stamps its run
    bool sleepsUntilAWake() const { return _sleepsUntilAWake.load(std::memory_order_acquire); }

    // After memory goes idle: starts the thread, or wakes it from a sleep with nothing to decay
    void wake();

    void stop();

private:
    ChunkCache* _cache {nullptr};
    std::mutex _mutex;
    std::condition_variable _wakes;
    std::thread _thread;
    std::atomic<bool> _sleepsUntilAWake {true};
    bool _stops {false};

    void run();
};

}
