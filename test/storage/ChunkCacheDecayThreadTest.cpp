#include <gtest/gtest.h>

#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <thread>

#include "buffers/ChunkCache.h"

using namespace db;

// TSan refuses a thread started in the child of a fork of several threads, and the child's
// first free starts its decay thread
#if defined(__SANITIZE_THREAD__)
extern "C" const char* __tsan_default_options() {
    return "die_after_fork=0";
}
#endif

namespace {

constexpr size_t BLOCK_BYTES = ChunkCache::MIN_BLOCK_BYTES;
constexpr std::chrono::milliseconds TICK {ChunkCache::TICK_MILLISECONDS};
constexpr std::chrono::milliseconds DECAY {ChunkCache::DECAY_MILLISECONDS};
constexpr std::chrono::milliseconds CHILD_DEADLINE {DECAY + 10 * TICK};

void allocateAndFree() {
    void* const block = ChunkCache::allocate(BLOCK_BYTES);
    ChunkCache::deallocate(block, BLOCK_BYTES);
}

// Whether what the process frees now is given back to the kernel once it has been idle
bool givesBackWhatItFrees() {
    ChunkCacheStatistics before;
    ChunkCache::getGlobal().getStatistics(before);

    allocateAndFree();
    std::this_thread::sleep_for(DECAY + 3 * TICK);

    ChunkCacheStatistics after;
    ChunkCache::getGlobal().getStatistics(after);

    const bool gaveSomeBack = after._lazyFreeCount + after._purgeCount > before._lazyFreeCount + before._purgeCount;
    return gaveSomeBack && after._arenaResidentBytes == 0;
}

// Whether the child exits on its own, with success, before the deadline
bool exitsInTime(pid_t child) {
    const std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() + CHILD_DEADLINE;

    while (std::chrono::steady_clock::now() < deadline) {
        int status = 0;
        const pid_t waited = waitpid(child, &status, WNOHANG);
        if (waited == child) {
            return WIFEXITED(status) && WEXITSTATUS(status) == EXIT_SUCCESS;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }

    kill(child, SIGKILL);
    waitpid(child, nullptr, 0);

    return false;
}

}

// The global cache gives back the memory left idle from a thread of its own, as jemalloc's
// background_thread and TCMalloc's background release do, so a process that frees blocks and
// then allocates nothing, as the embedded module between two queries, returns them too
class ChunkCacheDecayThreadTest : public ::testing::Test {
protected:
    void SetUp() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the cache hands out blocks of operator new";
        }
    }
};

TEST_F(ChunkCacheDecayThreadTest, movesTheCacheTimeWhileNoThreadAllocates) {
    allocateAndFree();
    const uint64_t freedAt = ChunkCache::getGlobal().getNowMilliseconds();

    std::this_thread::sleep_for(2 * TICK);

    EXPECT_GE(ChunkCache::getGlobal().getNowMilliseconds(), freedAt + ChunkCache::TICK_MILLISECONDS);
}

TEST_F(ChunkCacheDecayThreadTest, givesTheKernelWhatWasFreedWhileNoThreadAllocates) {
    EXPECT_TRUE(givesBackWhatItFrees());
}

// The parent's thread does not live in the child of a fork. The child's first free starts one of
// its own, which gives back what the child frees, and which the child stops as it exits.
TEST_F(ChunkCacheDecayThreadTest, forksAChildWhoseFreesAreGivenBack) {
    allocateAndFree();

    const pid_t child = fork();
    if (child == 0) {
        exit(givesBackWhatItFrees() ? EXIT_SUCCESS : EXIT_FAILURE);
    }

    ASSERT_GT(child, 0);
    EXPECT_TRUE(exitsInTime(child));
}
