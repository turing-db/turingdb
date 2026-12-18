#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string_view>

#include "ID.h"
#include "buffers/ChunkCache.h"
#include "iterators/PathTargetIndex.h"
#include "list/PathTrie.h"

#include "AllocationCounter.h"
#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

size_t getBytesOut() {
    ChunkCacheStatistics statistics;
    ChunkCache::getGlobal().getStatistics(statistics);

    return statistics._bytesOut;
}

}

// The arrays a variable-length walk grows are blocks of the chunk cache: the table of the nodes a
// batch of targets reaches, the arenas of the path trie and the memo of the walks a chunk finished
class PathArraysCacheTest : public WriteQueryTest {
protected:
    void initialize() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so the arrays use operator new";
        }

        WriteQueryTest::initialize();
    }
};

TEST_F(PathArraysCacheTest, growsTheTableOfATargetBatchFromTheCache) {
    const size_t bytesBefore = getBytesOut();
    {
        PathTargetBatch batch;
        const size_t blocksBefore = ChunkCache::getThreadBlockCount();
        for (uint64_t node = 0; node < 4096; node++) {
            batch.gain(NodeID(node), 1, 1);
        }
        EXPECT_GT(ChunkCache::getThreadBlockCount(), blocksBefore);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}

TEST_F(PathArraysCacheTest, growsAnArenaOfThePathTrieFromTheCache) {
    const size_t bytesBefore = getBytesOut();
    {
        PathTrie trie;
        const size_t arena = trie.acquireArena();
        const size_t blocksBefore = ChunkCache::getThreadBlockCount();

        PathRef parent = PathTrie::ROOT;
        for (uint64_t hop = 0; hop < 8192; hop++) {
            parent = trie.append(arena, parent, EdgeID(hop), NodeID(hop), hop + 1);
        }
        EXPECT_GT(ChunkCache::getThreadBlockCount(), blocksBefore);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}

TEST_F(PathArraysCacheTest, remembersTheWalksOfAChunkInTheCache) {
    applyWrite("UNWIND range(1, 2000) AS i CREATE (s:Stop {id: i})-[:NEXT]->(:Stop {id: i + 2000}), "
               "(:Feeder)-[:FEEDS]->(s), (:Feeder)-[:FEEDS]->(s)");

    // A walk is remembered only where its seeds repeat: two feeders reach each stop
    constexpr std::string_view walks = "MATCH (:Feeder)-[:FEEDS]->(a:Stop)-[:NEXT*1..3]->(b:Stop) RETURN count(*)";
    NullSink sink;
    ASSERT_TRUE(runQuery(walks, &sink).isOk());

    const AllocationCounter counter;
    ASSERT_TRUE(runQuery(walks, &sink).isOk());
    EXPECT_EQ(counter.getLargeCount(), 0u);
}
