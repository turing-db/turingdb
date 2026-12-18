#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

#include "ID.h"
#include "NLDependentBuffer.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

// A key of one node column, as the translator keys a chunk of node IDs
void addNodeKey(NLDependentBuffer& buffer) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectKeyAppendFunction(NLChunkKind::NodeID);
    key._packing = NLExecutor::selectKeyPacking(NLChunkKind::NodeID);
    key._shape = NLGroupKeyShape::Fixed;

    buffer.addKey(key);
}

void fillNodes(std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    column.clear();
    for (const uint64_t id : ids) {
        column.push_back(NodeID(id));
    }
}

void enter(NLDependentBuffer& buffer, std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    fillNodes(ids, column);
    const Column* keys[] = {&column};
    buffer.enter(std::span<const Column* const> {keys}, column.size());
}

void expectRowSlots(const NLDependentBuffer& buffer, const std::vector<size_t>& expected) {
    const std::span<const size_t> slots = buffer.getRowSlots();
    EXPECT_EQ(std::vector<size_t>(slots.begin(), slots.end()), expected);
}

void expectKeyRowsToCompute(const NLDependentBuffer& buffer, const std::vector<size_t>& expected) {
    const ChunkVector<size_t>& rows = buffer.getKeyRowsToCompute();
    EXPECT_EQ(std::vector<size_t>(rows.begin(), rows.end()), expected);
}

void file(NLDependentBuffer& buffer, std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    fillNodes(ids, column);
    const Column* keys[] = {&column};
    buffer.file(std::span<const Column* const> {keys}, column.size());
}

// The table rows a slot holds, in its run's order
void collectRun(const NLDependentBuffer& buffer, size_t slot, std::vector<size_t>& rows) {
    rows.clear();

    const NLDependentBuffer::Run run = buffer.getRun(slot);
    const ChunkVector<size_t>& order = buffer.getRowOrder();
    for (size_t position = run._begin; position < run._begin + run._size; position++) {
        rows.push_back(order[position]);
    }
}

}

TEST(NLDependentBufferTest, numbersEachKeyOnceInTheOrderItFirstAppears) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3, 7, 7, 5}, keys);

    expectRowSlots(buffer, {0, 1, 0, 0, 2});
    expectKeyRowsToCompute(buffer, {0, 1, 4});
    EXPECT_EQ(buffer.getSlotCount(), 3);
}

TEST(NLDependentBufferTest, entersNoNewKeyForKeysSeenInAnEarlierChunk) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3}, keys);
    buffer.seal();

    enter(buffer, {3, 9, 7}, keys);

    expectRowSlots(buffer, {1, 2, 0});
    expectKeyRowsToCompute(buffer, {1});
}

TEST(NLDependentBufferTest, countsTheRowsWhoseKeyAnEarlierRowNumbered) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3, 7}, keys);
    EXPECT_EQ(buffer.getKnownRowCount(), 1u);
    buffer.seal();

    enter(buffer, {7, 5, 5, 3}, keys);
    EXPECT_EQ(buffer.getKnownRowCount(), 3u);
}

// A join that keeps no row of a chunk abandons its batch: the keys stay numbered, and the next
// enter that brings them runs the body for them again
TEST(NLDependentBufferTest, computesAgainTheKeysOfAnAbandonedBatch) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3}, keys);
    buffer.abandonBatch();

    enter(buffer, {3, 9, 7}, keys);

    expectRowSlots(buffer, {1, 2, 0});
    expectKeyRowsToCompute(buffer, {0, 1, 2});
    EXPECT_EQ(buffer.getKnownRowCount(), 2u);

    file(buffer, {3, 7, 9, 3}, keys);
    buffer.seal();

    std::vector<size_t> rows;
    collectRun(buffer, 1, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {0, 3}));
    collectRun(buffer, 0, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {1}));
}

TEST(NLDependentBufferTest, holdsTheRowsOfEachKeyAsOneRunInTheOrderTheyWereFiled) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3, 5}, keys);

    // The body makes rows for the three keys interleaved, over two chunks
    file(buffer, {3, 7, 3}, keys);
    file(buffer, {7, 3}, keys);
    buffer.seal();

    std::vector<size_t> rows;
    collectRun(buffer, 0, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {1, 3}));

    collectRun(buffer, 1, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {0, 2, 4}));

    collectRun(buffer, 2, rows);
    EXPECT_TRUE(rows.empty());

    EXPECT_EQ(buffer.getRowCount(), 5);
}

TEST(NLDependentBufferTest, keepsTheRunsOfEarlierBatches) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7}, keys);
    file(buffer, {7, 7}, keys);
    buffer.seal();

    enter(buffer, {7, 4}, keys);
    file(buffer, {4}, keys);
    buffer.seal();

    std::vector<size_t> rows;
    collectRun(buffer, 0, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {0, 1}));

    collectRun(buffer, 1, rows);
    EXPECT_EQ(rows, (std::vector<size_t> {2}));
}

TEST(NLDependentBufferTest, sealsABatchWithNoRow) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {2, 6}, keys);
    buffer.seal();
    buffer.seal();

    EXPECT_EQ(buffer.getRun(0)._size, 0);
    EXPECT_EQ(buffer.getRun(1)._size, 0);
    EXPECT_EQ(buffer.getRowCount(), 0);
}

TEST(NLDependentBufferTest, forgetsEveryKeyAndRowWhenReset) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7, 3}, keys);
    file(buffer, {3, 7}, keys);
    buffer.seal();

    buffer.reset();
    enter(buffer, {3}, keys);

    expectRowSlots(buffer, {0});
    expectKeyRowsToCompute(buffer, {0});
    EXPECT_EQ(buffer.getRowCount(), 0);
}
