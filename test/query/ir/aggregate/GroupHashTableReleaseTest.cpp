#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "ID.h"
#include "NLExecutor.h"
#include "NLGroupHashTable.h"
#include "NLProgram.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// Rows of KEY_COUNT keys: more than a table's first cells hold, so its cells grow
constexpr size_t ROW_COUNT = 1000;
constexpr size_t KEY_COUNT = 600;

void addFixedKey(NLGroupHashTable& table, NLChunkKind kind) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectKeyAppendFunction(kind);
    key._packing = NLExecutor::selectKeyPacking(kind);
    key._shape = key._packing._pack ? NLGroupKeyShape::Fixed : NLGroupKeyShape::Other;

    table.addKey(key);
}

void addNullableFixedKey(NLGroupHashTable& table, NLChunkKind kind) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectOptKeyAppendFunction(kind);
    key._packing = NLExecutor::selectOptKeyPacking(kind);
    key._nullable = true;
    key._shape = NLGroupKeyShape::Fixed;

    table.addKey(key);
}

void addStringKey(NLGroupHashTable& table, bool nullable) {
    NLGroupHashKey key;
    key._keyAppend = nullable ? NLExecutor::selectOptKeyAppendFunction(NLChunkKind::String)
                              : NLExecutor::selectKeyAppendFunction(NLChunkKind::String);
    key._nullable = nullable;
    key._shape = NLGroupKeyShape::String;

    table.addKey(key);
}

std::vector<size_t> groupsOf(const NLGroupHashTable& table) {
    const std::span<const size_t> groups = table.getRowGroups();
    return std::vector<size_t>(groups.begin(), groups.end());
}

void fillNodes(ColumnVector<NodeID>& nodes) {
    for (size_t row = 0; row < ROW_COUNT; row++) {
        nodes.push_back(NodeID(row % KEY_COUNT));
    }
}

void fillTexts(const std::vector<std::string>& keys, ColumnVector<std::string_view>& texts) {
    for (size_t row = 0; row < ROW_COUNT; row++) {
        texts.push_back(keys[row % KEY_COUNT]);
    }
}

void fillKeys(std::vector<std::string>& keys) {
    for (size_t key = 0; key < KEY_COUNT; key++) {
        keys.push_back("key " + std::to_string(key));
    }
}

}

// A released group hash table holds no chunk a table just made does not, and groups rows again
// from empty, in every kind of table
class GroupHashTableReleaseTest : public TuringTest {
protected:
    // Assign @param columns, release the table, then assign them again with no clear between:
    // the second assign numbers the groups as the first did
    static void expectReleased(NLGroupHashTable& table, std::span<const Column* const> columns) {
        const size_t rowCount = columns.front()->size();

        table.assign(columns, rowCount);
        const std::vector<size_t> groups = groupsOf(table);
        const size_t groupCount = table.getGroupCount();
        EXPECT_TRUE(table.holdsChunks());

        table.release();
        EXPECT_FALSE(table.holdsChunks());

        table.assign(columns, rowCount);
        EXPECT_EQ(groupsOf(table), groups);
        EXPECT_EQ(table.getGroupCount(), groupCount);

        table.release();
        table.release();
        EXPECT_FALSE(table.holdsChunks());
    }
};

TEST_F(GroupHashTableReleaseTest, releasesAKeylessTable) {
    NLGroupHashTable table;
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Keyless);

    table.assign({}, ROW_COUNT);
    EXPECT_TRUE(table.holdsChunks());

    table.release();
    EXPECT_FALSE(table.holdsChunks());

    table.assign({}, ROW_COUNT);
    EXPECT_EQ(groupsOf(table), std::vector<size_t>(ROW_COUNT, 0));
}

TEST_F(GroupHashTableReleaseTest, releasesADirectTable) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::Bool);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Direct8);

    ColumnVector<types::Bool::Primitive> flags;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        flags.push_back(types::Bool::Primitive(row % 3 == 0));
    }

    const Column* columns[] = {&flags};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesADirectTableOfTwoKeys) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::Bool);
    addFixedKey(table, NLChunkKind::Bool);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Direct16);

    ColumnVector<types::Bool::Primitive> first;
    ColumnVector<types::Bool::Primitive> second;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        first.push_back(types::Bool::Primitive(row % 2 == 0));
        second.push_back(types::Bool::Primitive(row % 3 == 0));
    }

    const Column* columns[] = {&first, &second};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesATableOfOneFixedKey) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Fixed64);

    ColumnVector<NodeID> nodes;
    fillNodes(nodes);

    const Column* columns[] = {&nodes};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesATableHoldingItsNullsAside) {
    NLGroupHashTable table;
    addNullableFixedKey(table, NLChunkKind::Int64);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::NullableFixed64);

    ColumnOptVector<int64_t> numbers;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        if (row % 7 == 0) {
            numbers.pushNull();
        } else {
            numbers.push_back(static_cast<int64_t>(row % KEY_COUNT));
        }
    }

    const Column* columns[] = {&numbers};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesATableOfTwoFixedKeys) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::NodeID);
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Fixed128);

    ColumnVector<NodeID> first;
    ColumnVector<NodeID> second;
    fillNodes(first);
    fillNodes(second);

    const Column* columns[] = {&first, &second};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesAStringTable) {
    NLGroupHashTable table;
    addStringKey(table, false);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::String);

    std::vector<std::string> keys;
    fillKeys(keys);

    ColumnVector<std::string_view> texts;
    fillTexts(keys, texts);

    const Column* columns[] = {&texts};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesANullableStringTable) {
    NLGroupHashTable table;
    addStringKey(table, true);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::NullableString);

    std::vector<std::string> keys;
    fillKeys(keys);

    ColumnOptVector<std::string_view> texts;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        if (row % 7 == 0) {
            texts.pushNull();
        } else {
            texts.push_back(keys[row % KEY_COUNT]);
        }
    }

    const Column* columns[] = {&texts};
    expectReleased(table, columns);
}

TEST_F(GroupHashTableReleaseTest, releasesASerializedTable) {
    NLGroupHashTable table;
    addStringKey(table, false);
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Serialized);

    std::vector<std::string> keys;
    fillKeys(keys);

    ColumnVector<std::string_view> texts;
    ColumnVector<NodeID> nodes;
    fillTexts(keys, texts);
    fillNodes(nodes);

    const Column* columns[] = {&texts, &nodes};
    expectReleased(table, columns);
}
