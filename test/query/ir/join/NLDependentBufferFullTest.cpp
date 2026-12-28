#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>

#include "ID.h"
#include "NLDependentBuffer.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

void addNodeKey(NLDependentBuffer& buffer) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectKeyAppendFunction(NLChunkKind::NodeID);
    key._packing = NLExecutor::selectKeyPacking(NLChunkKind::NodeID);
    key._shape = NLGroupKeyShape::Fixed;

    buffer.addKey(key);
}

void enter(NLDependentBuffer& buffer, std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    column.clear();
    for (const uint64_t id : ids) {
        column.push_back(NodeID(id));
    }

    const Column* keys[] = {&column};
    buffer.enter(std::span<const Column* const> {keys}, column.size());
}

}

// A full table takes no new key, so it numbers none: a chunk of keys it has not seen leaves its
// key table as it was, and those keys count as unknown
TEST(NLDependentBufferFullTest, numbersNoNewKeyOnceFull) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {1, 2}, keys);
    buffer.seal();
    buffer.markFull();

    enter(buffer, {3, 4, 1, 5}, keys);

    EXPECT_EQ(buffer.getSlotCount(), 2u);
    EXPECT_EQ(buffer.getKnownRowCount(), 1u);
    EXPECT_FALSE(buffer.holdsEveryKey());

    enter(buffer, {2, 1, 2}, keys);

    EXPECT_EQ(buffer.getSlotCount(), 2u);
    EXPECT_EQ(buffer.getKnownRowCount(), 3u);
    EXPECT_TRUE(buffer.holdsEveryKey());
}

// The keys count against the table's cap as its rows do: a stream of keys that do not repeat,
// whose chunks the join never keeps, stops being numbered at the cap, and the rows it brings
// after count as unknown
TEST(NLDependentBufferFullTest, stopsNumberingKeysAtTheCap) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();
    buffer.setMaxCellCount(4);

    ColumnVector<NodeID> keys;
    enter(buffer, {1, 2, 3}, keys);
    buffer.abandonBatch();

    EXPECT_EQ(buffer.getSlotCount(), 3u);
    EXPECT_FALSE(buffer.isFull());

    enter(buffer, {4, 5}, keys);
    buffer.abandonBatch();

    EXPECT_TRUE(buffer.isFull());
    EXPECT_EQ(buffer.getSlotCount(), 3u);
    EXPECT_EQ(buffer.getKnownRowCount(), 0u);

    enter(buffer, {6, 1, 2}, keys);

    EXPECT_EQ(buffer.getSlotCount(), 3u);
    EXPECT_EQ(buffer.getKnownRowCount(), 2u);
}

// A table that would fit a chunk's rows but for its keys does not take them
TEST(NLDependentBufferFullTest, countsItsKeysWithItsRows) {
    ColumnVector<NodeID> column;

    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();
    buffer.addColumnBuffer(&column);
    buffer.setMaxCellCount(4);

    ColumnVector<NodeID> keys;
    enter(buffer, {1, 2}, keys);

    EXPECT_EQ(buffer.getCellCount(), 2u);
    EXPECT_TRUE(buffer.fits(2));
    EXPECT_FALSE(buffer.fits(3));
}
