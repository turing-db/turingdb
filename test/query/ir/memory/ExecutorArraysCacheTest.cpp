#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

#include "ID.h"
#include "NLExecutor.h"
#include "NLGroupHashTable.h"
#include "NLProgram.h"
#include "NLValueStore.h"
#include "buffers/ChunkCache.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

constexpr size_t ROW_COUNT = 65536;

void addNodeKey(NLGroupHashTable& table) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectKeyAppendFunction(NLChunkKind::NodeID);
    key._packing = NLExecutor::selectKeyPacking(NLChunkKind::NodeID);
    key._shape = NLGroupKeyShape::Fixed;

    table.addKey(key);
}

void fillNodes(size_t first, ColumnVector<NodeID>& column) {
    column.clear();
    for (size_t row = 0; row < ROW_COUNT; row++) {
        column.push_back(NodeID(first + row));
    }
}

size_t getBytesOut() {
    ChunkCacheStatistics statistics;
    ChunkCache::getGlobal().getStatistics(statistics);

    return statistics._bytesOut;
}

}

// The executor's arrays of a chunk's size, and the arrays of its hash tables, are blocks of the
// chunk cache: a step that grows them takes blocks from it, and they go back with their owner
class ExecutorArraysCacheTest : public testing::Test {
protected:
    void SetUp() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so the arrays use operator new";
        }
    }

    // Assigns a chunk of keys, then a second chunk of as many new keys, which grows the table's
    // arrays and nothing else: the row groups already hold a chunk
    void expectGrowthFromTheCache(NLGroupHashTable& table, std::span<const Column* const> firstKeys, std::span<const Column* const> secondKeys) {
        table.assign(firstKeys, ROW_COUNT);

        const size_t blocksBefore = ChunkCache::getThreadBlockCount();
        table.assign(secondKeys, ROW_COUNT);
        EXPECT_GT(ChunkCache::getThreadBlockCount(), blocksBefore);
    }
};

TEST_F(ExecutorArraysCacheTest, growsAPackedTableFromTheCache) {
    ColumnVector<NodeID> first;
    ColumnVector<NodeID> second;
    fillNodes(0, first);
    fillNodes(ROW_COUNT, second);
    const Column* firstKeys[] = {&first};
    const Column* secondKeys[] = {&second};

    const size_t bytesBefore = getBytesOut();
    {
        NLGroupHashTable table;
        addNodeKey(table);
        table.chooseTable();
        expectGrowthFromTheCache(table, firstKeys, secondKeys);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}

TEST_F(ExecutorArraysCacheTest, growsASerializedTableFromTheCache) {
    ColumnVector<NodeID> first;
    ColumnVector<NodeID> second;
    fillNodes(0, first);
    fillNodes(ROW_COUNT, second);
    const Column* firstKeys[] = {&first, &first};
    const Column* secondKeys[] = {&second, &second};

    const size_t bytesBefore = getBytesOut();
    {
        NLGroupHashTable table;
        addNodeKey(table);
        addNodeKey(table);
        table.chooseTable();
        expectGrowthFromTheCache(table, firstKeys, secondKeys);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}

TEST_F(ExecutorArraysCacheTest, collectsAChunkOfValuesIntoBlocksOfTheCache) {
    const NLCollectFoldFunction fold = NLExecutor::selectCollectFold(NLChunkKind::Int64, false, false);

    ColumnOptVector<int64_t> input;
    std::vector<size_t> groups(ROW_COUNT);
    for (size_t row = 0; row < ROW_COUNT; row++) {
        input.push_back(static_cast<int64_t>(row));
        groups[row] = row % 64;
    }

    ColumnVector<int64_t> collected;
    collected.reserve(ROW_COUNT);
    NLValueStore store;

    const size_t bytesBefore = getBytesOut();
    {
        NLCollectedGroups valueGroups;
        const size_t blocksBefore = ChunkCache::getThreadBlockCount();
        fold(&collected, &input, groups, valueGroups, nullptr, store);
        EXPECT_GT(ChunkCache::getThreadBlockCount(), blocksBefore);
    }

    EXPECT_EQ(getBytesOut(), bytesBefore);
}
