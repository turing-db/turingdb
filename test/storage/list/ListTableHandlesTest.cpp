#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "CellView.h"
#include "ID.h"
#include "list/ListBuffer.h"
#include "list/ListTable.h"
#include "list/ListView.h"

using namespace db;

namespace {

// A handle names a flat list where it is or a join of two handles. A step's slots live for the
// step; a buffer that keeps a handle past it owns it in the table, which copies a flat list's
// cells once and a join's slot alone.
class ListTableHandlesTest : public testing::Test {
protected:
    ListView list(std::vector<ListBuffer<>::ListItemVariant> elements) {
        return _buffer.insert(elements);
    }

    ListView nodes(std::initializer_list<uint64_t> ids) {
        std::vector<ListBuffer<>::ListItemVariant> elements;
        for (const uint64_t id : ids) {
            elements.emplace_back(NodeID(id));
        }

        return _buffer.insert(elements);
    }

    ListView layOut(uint64_t handle) {
        return ListTable::layOut(handle, _layouts, _pending);
    }

    static void collectNodes(ListView view, std::vector<uint64_t>& ids) {
        ids.clear();
        for (const CellView element : view) {
            ids.push_back(element.getAs<NodeID>().getValue());
        }
    }

    // What the buffer held is overwritten by a list of as many bytes or more
    void reuseTheBuffer() {
        _buffer.clear();

        std::vector<ListBuffer<>::ListItemVariant> filler(64, ListBuffer<>::ListItemVariant {int64_t {-1}});
        _buffer.insert(filler);
    }

    ListBuffer<> _buffer;
    ListBuffer<> _layouts;
    std::vector<uint64_t> _pending;
    ListTable _table;
    ListStepSlots _slots;
};

}

TEST_F(ListTableHandlesTest, namesAListWhereItIs) {
    const ListView source = nodes({1, 2, 3});
    const uint64_t handle = _slots.flat(source, &_table);

    EXPECT_NE(handle, 0u);
    EXPECT_EQ(ListTable::getSize(handle), 3u);
    EXPECT_EQ(layOut(handle).elements().data(), source.elements().data());
    EXPECT_EQ(_table.getSlotCount(), 0u);
}

TEST_F(ListTableHandlesTest, joinsTwoListsWithNoElementCopied) {
    const uint64_t joined = _slots.join(_slots.flat(nodes({1, 2, 3}), &_table), _slots.flat(nodes({4, 5}), &_table), &_table);

    EXPECT_EQ(ListTable::getSize(joined), 5u);
    EXPECT_EQ(_table.getSlotCount(), 0u);
    EXPECT_EQ(_table.getCopiedCellCount(), 0u);

    std::vector<uint64_t> ids;
    collectNodes(layOut(joined), ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3, 4, 5}));
}

TEST_F(ListTableHandlesTest, ownsACopyOfAFlatList) {
    const ListView source = nodes({1, 2, 3});
    const uint64_t owned = _table.own(_slots.flat(source, &_table));

    _slots.clear();
    reuseTheBuffer();

    EXPECT_EQ(_table.getSlotCount(), 1u);
    EXPECT_EQ(_table.getCopiedCellCount(), 3u);

    std::vector<uint64_t> ids;
    collectNodes(layOut(owned), ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3}));
}

TEST_F(ListTableHandlesTest, ownsTheTextOfAStringElement) {
    std::string text = "a text longer than a small string holds";
    const uint64_t left = _slots.flat(list({std::string_view(text), int64_t {1}}), &_table);
    const uint64_t owned = _table.own(_slots.join(left, _slots.flat(list({std::string_view("b")}), &_table), &_table));

    text.assign(text.size(), 'x');
    _slots.clear();
    reuseTheBuffer();

    const ListView laidOut = layOut(owned);
    ASSERT_EQ(laidOut.size(), 3u);
    EXPECT_EQ(laidOut.elements()[0].getAs<std::string_view>(), "a text longer than a small string holds");
    EXPECT_EQ(laidOut.elements()[1].getAs<int64_t>(), 1);
    EXPECT_EQ(laidOut.elements()[2].getAs<std::string_view>(), "b");
}

TEST_F(ListTableHandlesTest, ownsAStepHandleOncePerStep) {
    const uint64_t handle = _slots.flat(nodes({1, 2, 3}), &_table);

    const uint64_t first = _table.own(handle);
    const uint64_t second = ListTable::ownHandle(handle);

    EXPECT_EQ(first, second);
    EXPECT_EQ(_table.getSlotCount(), 1u);
    EXPECT_EQ(_table.getCopiedCellCount(), 3u);
}

TEST_F(ListTableHandlesTest, ownsAHandleOfTheTableAsItIs) {
    const uint64_t owned = _table.own(_slots.flat(nodes({1, 2, 3}), &_table));

    EXPECT_EQ(_table.own(owned), owned);
    EXPECT_EQ(ListTable::ownHandle(owned), owned);
    EXPECT_EQ(_table.getSlotCount(), 1u);
}

TEST_F(ListTableHandlesTest, ownsAJoinOfTwoOwnedHandlesAsOneSlot) {
    const uint64_t left = _table.own(_slots.flat(nodes({1, 2}), &_table));
    const uint64_t right = _table.own(_slots.flat(nodes({3}), &_table));
    const size_t copiedBefore = _table.getCopiedCellCount();

    const uint64_t owned = _table.own(_slots.join(left, right, &_table));

    EXPECT_EQ(_table.getCopiedCellCount(), copiedBefore);
    EXPECT_EQ(_table.getSlotCount(), 3u);

    std::vector<uint64_t> ids;
    collectNodes(layOut(owned), ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3}));
}

TEST_F(ListTableHandlesTest, ownsTheStepPartsOfAJoinOnce) {
    const uint64_t part = _slots.flat(nodes({7, 8}), &_table);
    const uint64_t twice = _slots.join(part, part, &_table);
    const uint64_t owned = _table.own(_slots.join(twice, part, &_table));

    EXPECT_EQ(_table.getCopiedCellCount(), 2u);
    EXPECT_EQ(_table.getSlotCount(), 3u);

    std::vector<uint64_t> ids;
    collectNodes(layOut(owned), ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {7, 8, 7, 8, 7, 8}));
}

TEST_F(ListTableHandlesTest, joinsEmptyLists) {
    const uint64_t joined = _slots.join(_slots.flat(nodes({}), &_table), _slots.flat(nodes({7}), &_table), &_table);

    std::vector<uint64_t> ids;
    collectNodes(layOut(joined), ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {7}));

    const uint64_t empty = _table.own(_slots.join(_slots.flat(nodes({}), &_table), _slots.flat(nodes({}), &_table), &_table));
    EXPECT_EQ(ListTable::getSize(empty), 0u);
    EXPECT_TRUE(layOut(empty).empty());
}

// An accumulator that appends one element at a time builds a chain as deep as it is long
TEST_F(ListTableHandlesTest, ownsAndLaysOutAChainOfAHundredThousandJoins) {
    constexpr size_t LENGTH = 100000;

    uint64_t chain = _slots.flat(nodes({0}), &_table);
    for (size_t index = 1; index < LENGTH; index++) {
        chain = _slots.join(chain, _slots.flat(nodes({index}), &_table), &_table);
    }

    const uint64_t owned = _table.own(chain);
    _slots.clear();
    reuseTheBuffer();

    ASSERT_EQ(ListTable::getSize(owned), LENGTH);
    EXPECT_EQ(_table.getCopiedCellCount(), LENGTH);

    const ListView laidOut = layOut(owned);
    for (size_t index = 0; index < LENGTH; index++) {
        ASSERT_EQ(laidOut.elements()[index].getAs<NodeID>().getValue(), index);
    }
}

TEST_F(ListTableHandlesTest, isEmptiedByClear) {
    _table.own(_slots.flat(nodes({1, 2, 3}), &_table));
    _table.clear();

    EXPECT_EQ(_table.getSlotCount(), 0u);
    EXPECT_EQ(_table.getCopiedCellCount(), 0u);
}
