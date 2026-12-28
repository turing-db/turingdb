#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <array>
#include <initializer_list>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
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

constexpr size_t NONE = NLGroupAssignment::NO_GROUP;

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

template <typename T>
void fill(ColumnVector<T>& column, std::initializer_list<std::type_identity_t<T>> values) {
    column.clear();
    for (const T& value : values) {
        column.push_back(value);
    }
}

std::vector<size_t> groupsOf(const NLGroupHashTable& table) {
    const std::span<const size_t> groups = table.getRowGroups();
    return std::vector<size_t>(groups.begin(), groups.end());
}

void assignColumns(NLGroupHashTable& table, std::span<const Column* const> columns) {
    table.assign(columns, columns.front()->size());
}

void findColumns(NLGroupHashTable& table, std::span<const Column* const> columns) {
    table.find(columns, columns.front()->size());
}

}

// NLGroupHashTable::find maps each row to the group its key already has and creates no group:
// a row of a key no group holds is in none, and the next assign numbers groups from where the
// last assign left them, in every kind of table
class GroupHashTableFindTest : public TuringTest {
protected:
    static void expectFound(NLGroupHashTable& table, std::span<const Column* const> columns, const std::vector<size_t>& expected) {
        const size_t groupCount = table.getGroupCount();
        findColumns(table, columns);

        EXPECT_EQ(groupsOf(table), expected);
        EXPECT_EQ(table.getGroupCount(), groupCount);
        EXPECT_TRUE(table.getNewGroupRows().empty());
    }
};

TEST_F(GroupHashTableFindTest, findsInATableOfOneFixedKey) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Fixed64);

    ColumnVector<NodeID> nodes;
    const Column* columns[] = {&nodes};

    fill(nodes, {NodeID(7), NodeID(3)});
    assignColumns(table, columns);

    fill(nodes, {NodeID(3), NodeID(9), NodeID(7), NodeID(9)});
    expectFound(table, columns, {1, NONE, 0, NONE});

    fill(nodes, {NodeID(9)});
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {2}));
}

TEST_F(GroupHashTableFindTest, findsInADirectTable) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::Bool);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Direct8);

    ColumnVector<types::Bool::Primitive> flags;
    const Column* columns[] = {&flags};

    fill(flags, {types::Bool::Primitive(true)});
    assignColumns(table, columns);

    fill(flags, {types::Bool::Primitive(false), types::Bool::Primitive(true)});
    expectFound(table, columns, {NONE, 0});

    fill(flags, {types::Bool::Primitive(false)});
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1}));
}

TEST_F(GroupHashTableFindTest, findsInATableHoldingItsNullsAside) {
    NLGroupHashTable table;
    addNullableFixedKey(table, NLChunkKind::Int64);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::NullableFixed64);

    ColumnOptVector<int64_t> numbers;
    const Column* columns[] = {&numbers};

    numbers.push_back(5);
    assignColumns(table, columns);

    numbers.clear();
    numbers.pushNull();
    numbers.push_back(6);
    numbers.push_back(5);
    expectFound(table, columns, {NONE, NONE, 0});

    numbers.clear();
    numbers.pushNull();
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1}));
}

TEST_F(GroupHashTableFindTest, findsInATableOfTwoFixedKeys) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::NodeID);
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Fixed128);

    ColumnVector<NodeID> first;
    ColumnVector<NodeID> second;
    const Column* columns[] = {&first, &second};

    fill(first, {NodeID(1)});
    fill(second, {NodeID(2)});
    assignColumns(table, columns);

    fill(first, {NodeID(1), NodeID(2)});
    fill(second, {NodeID(2), NodeID(1)});
    expectFound(table, columns, {0, NONE});
}

TEST_F(GroupHashTableFindTest, findsInAStringTable) {
    NLGroupHashTable table;
    addStringKey(table, false);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::String);

    ColumnVector<std::string_view> texts;
    const Column* columns[] = {&texts};

    fill(texts, {"a"});
    assignColumns(table, columns);

    fill(texts, {"b", "a", "b"});
    expectFound(table, columns, {NONE, 0, NONE});

    fill(texts, {"b"});
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1}));
}

TEST_F(GroupHashTableFindTest, findsInANullableStringTable) {
    NLGroupHashTable table;
    addStringKey(table, true);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::NullableString);

    ColumnOptVector<std::string_view> texts;
    const Column* columns[] = {&texts};

    texts.push_back("a");
    assignColumns(table, columns);

    texts.clear();
    texts.pushNull();
    texts.push_back("a");
    texts.push_back("c");
    expectFound(table, columns, {NONE, 0, NONE});

    texts.clear();
    texts.pushNull();
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1}));
}

// The string of a serialized key is numbered, and a find numbers no new string: the assign
// after it numbers "b" as the second string and its key as the second group
TEST_F(GroupHashTableFindTest, findsInASerializedTable) {
    NLGroupHashTable table;
    addStringKey(table, false);
    addFixedKey(table, NLChunkKind::NodeID);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Serialized);

    ColumnVector<std::string_view> texts;
    ColumnVector<NodeID> nodes;
    const Column* columns[] = {&texts, &nodes};

    fill(texts, {"a"});
    fill(nodes, {NodeID(1)});
    assignColumns(table, columns);

    fill(texts, {"a", "a", "b"});
    fill(nodes, {NodeID(1), NodeID(2), NodeID(1)});
    expectFound(table, columns, {0, NONE, NONE});

    fill(texts, {"b", "a"});
    fill(nodes, {NodeID(1), NodeID(1)});
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1, 0}));
}

// An embedding is numbered, and a table of one numbered key takes the number of a value as
// its group, so a find must number no new value for the groups to keep up with the numbers
TEST_F(GroupHashTableFindTest, findsInATableOfOneNumberedKey) {
    NLGroupHashTable table;
    addFixedKey(table, NLChunkKind::Embedding);
    table.chooseTable();
    ASSERT_EQ(table.getKind(), NLGroupHashTableKind::Serialized);

    const std::array<float, 2> first {1.0f, 2.0f};
    const std::array<float, 2> second {3.0f, 4.0f};
    const std::array<float, 2> third {5.0f, 6.0f};

    ColumnVector<types::Embedding::Primitive> embeddings;
    const Column* columns[] = {&embeddings};

    fill(embeddings, {first});
    assignColumns(table, columns);

    fill(embeddings, {second, first});
    expectFound(table, columns, {NONE, 0});

    fill(embeddings, {third, second});
    assignColumns(table, columns);
    EXPECT_EQ(groupsOf(table), (std::vector<size_t> {1, 2}));
    EXPECT_EQ(table.getGroupCount(), 3u);
}
