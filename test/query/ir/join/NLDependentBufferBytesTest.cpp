#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "ID.h"
#include "NLDependentBuffer.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListTable.h"

using namespace db;

namespace {

constexpr size_t LONG_TEXT_BYTES = 5000;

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

void file(NLDependentBuffer& buffer, std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    fillNodes(ids, column);
    const Column* keys[] = {&column};
    buffer.file(std::span<const Column* const> {keys}, column.size());
}

}

// The table caps what it holds in bytes: its rows in each column and in its row order, its keys,
// and the values its store owns
TEST(NLDependentBufferBytesTest, countsTheRowOrderOfAFactorThatAddsNoColumn) {
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    ColumnVector<NodeID> keys;
    enter(buffer, {7}, keys);
    const size_t keyed = buffer.getByteCount();

    file(buffer, {7, 7, 7, 7}, keys);
    buffer.seal();

    EXPECT_GE(buffer.getByteCount(), keyed + 4 * sizeof(size_t));
}

TEST(NLDependentBufferBytesTest, countsTheBytesOfEachRowOfItsColumns) {
    ColumnVector<NodeID> column;

    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();
    buffer.addColumnBuffer(&column, sizeof(NodeID));

    ColumnVector<NodeID> keys;
    enter(buffer, {7}, keys);
    const size_t keyed = buffer.getByteCount();

    file(buffer, {7, 7}, keys);
    column.push_back(NodeID(1));
    column.push_back(NodeID(2));
    buffer.seal();

    EXPECT_GE(buffer.getByteCount(), keyed + 2 * (sizeof(NodeID) + sizeof(size_t)));
}

TEST(NLDependentBufferBytesTest, countsTheValuesItsStoreOwns) {
    const std::string longText(LONG_TEXT_BYTES, 'z');

    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();

    const size_t empty = buffer.getByteCount();
    buffer.values().own(std::string_view {longText});

    EXPECT_GE(buffer.getByteCount(), empty + LONG_TEXT_BYTES);
}

// A table that lives for the run keeps the list handles of its rows in the run table, whose
// slots and cells it holds as much as those of its own store
TEST(NLDependentBufferBytesTest, countsTheListHandlesItsStoreKeepsInTheRunTable) {
    std::vector<ListBuffer<>::ListItemVariant> elements;
    for (int64_t value = 0; value < 64; value++) {
        elements.emplace_back(value);
    }

    ListBuffer<> lists;
    ListSlotStorage stepSlots;
    const uint64_t handle = stepSlots.flat(lists.insert(elements));

    ListTable runTable;
    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();
    buffer.values().setRunTable(&runTable);

    const size_t empty = buffer.getByteCount();
    buffer.values().own(ListRef(handle));

    EXPECT_GT(runTable.getByteCount(), elements.size() * sizeof(CellView));
    EXPECT_EQ(buffer.getByteCount(), empty + runTable.getByteCount());

    buffer.values().clear();
    EXPECT_EQ(buffer.values().getByteCount(), 0u);
}

// A table under its cap fits a chunk of rows only if their columns and row order fit too, and a
// store that owns more than the cap takes the table past it
TEST(NLDependentBufferBytesTest, fitsRowsWithinItsCapInBytes) {
    ColumnVector<NodeID> column;

    NLDependentBuffer buffer;
    addNodeKey(buffer);
    buffer.chooseTable();
    buffer.addColumnBuffer(&column, sizeof(NodeID));

    ColumnVector<NodeID> keys;
    enter(buffer, {7}, keys);

    const size_t rowBytes = sizeof(NodeID) + 2 * sizeof(size_t);
    buffer.setMaxByteCount(buffer.getByteCount() + 3 * rowBytes);

    EXPECT_TRUE(buffer.fits(3));
    EXPECT_FALSE(buffer.fits(4));
    EXPECT_FALSE(buffer.exceedsCap());

    const std::string longText(LONG_TEXT_BYTES, 'z');
    buffer.values().own(std::string_view {longText});

    EXPECT_TRUE(buffer.exceedsCap());
    EXPECT_FALSE(buffer.fits(1));
}
