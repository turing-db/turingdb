#include <gtest/gtest.h>

#include <stddef.h>

#include <chrono>
#include <thread>

#include "buffers/ChunkCache.h"

using namespace db;

namespace {

constexpr size_t BLOCK_BYTES = ChunkCache::MIN_BLOCK_BYTES;
constexpr std::chrono::milliseconds TICK {ChunkCache::TICK_MILLISECONDS};

class LateHolder {
public:
    ~LateHolder() {
        if (_block) {
            ChunkCache::deallocate(_block, BLOCK_BYTES);
        }
    }

    void hold(void* block) { _block = block; }

private:
    void* _block {nullptr};
};

thread_local LateHolder lateHolder;

}

// A thread that exits wakes the decay thread, and frees the block it left to a later holder
// after it. The free stamps the block with the time it ran at, so the extent it gives the pool
// stays resident for the decay delay, not only until the decay thread's first tick.
TEST(ChunkCacheExitWakeTest, keepsResidentPastATickAnExtentFreedAfterItsThreadExited) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the cache hands out blocks of operator new";
    }

    std::thread exiting([] {
        lateHolder.hold(nullptr);
        lateHolder.hold(ChunkCache::allocate(BLOCK_BYTES));
    });
    exiting.join();

    std::this_thread::sleep_for(2 * TICK);

    ChunkCacheStatistics statistics;
    ChunkCache::getGlobal().getStatistics(statistics);
    EXPECT_GE(statistics._poolResidentBytes, ChunkCache::getExtentRunBytes());
}
