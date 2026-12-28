#include <gtest/gtest.h>

#include <signal.h>
#include <stddef.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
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

constexpr size_t FORK_COUNT = 200;
constexpr size_t BLOCK_BYTES = ChunkCache::MIN_BLOCK_BYTES;
constexpr std::chrono::seconds CHILD_DEADLINE {5};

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

// The child of a fork has one thread, the one that forked. A lock another thread held at the
// fork would stay held in the child for ever, so the cache holds all of its locks across fork(),
// as jemalloc does: the child frees a block of the other thread's arena, reads the statistics
// under the cache's lock, and allocates, while that thread allocates, frees and reads them
TEST(ChunkCacheForkTest, forksAChildThatTakesEveryLockOfTheCache) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the cache hands out blocks of operator new";
    }

    std::atomic<bool> stops {false};
    std::atomic<void*> workerBlock {nullptr};

    std::thread worker([&stops, &workerBlock]() {
        workerBlock.store(ChunkCache::allocate(BLOCK_BYTES));

        ChunkCacheStatistics statistics;
        while (!stops.load()) {
            void* const block = ChunkCache::allocate(BLOCK_BYTES);
            ChunkCache::getGlobal().getStatistics(statistics);
            ChunkCache::deallocate(block, BLOCK_BYTES);
        }
    });

    while (!workerBlock.load()) {
        std::this_thread::yield();
    }

    for (size_t forkIndex = 0; forkIndex < FORK_COUNT; forkIndex++) {
        const pid_t child = fork();
        if (child == 0) {
            ChunkCache::deallocate(workerBlock.load(), BLOCK_BYTES);

            ChunkCacheStatistics statistics;
            ChunkCache::getGlobal().getStatistics(statistics);

            void* const block = ChunkCache::allocate(BLOCK_BYTES);
            ChunkCache::deallocate(block, BLOCK_BYTES);

            _exit(EXIT_SUCCESS);
        }

        ASSERT_GT(child, 0);

        const bool exited = exitsInTime(child);
        EXPECT_TRUE(exited) << "the child of fork " << forkIndex << " did not exit";
        if (!exited) {
            break;
        }
    }

    stops.store(true);
    worker.join();

    ChunkCache::deallocate(workerBlock.load(), BLOCK_BYTES);
}
