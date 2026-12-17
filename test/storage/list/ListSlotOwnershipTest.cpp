#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
#include <vector>

#include "CellView.h"
#include "ID.h"
#include "list/ListBuffer.h"
#include "list/ListTable.h"
#include "list/ListView.h"

using namespace db;

namespace {

constexpr size_t CHAIN_LENGTH = 100000;
constexpr size_t ACCUMULATED_COUNT = 1000;

// A store keeps a handle as it is where the slots it names live as long as the store, and
// copies it otherwise, once per epoch of the store. The function body holds [0, 100], a loop in
// it [10, 50], and a loop in that loop [20, 30]; another loop of the function body [60, 90].
class ListSlotOwnershipTest : public testing::Test {
protected:
    void SetUp() override {
        _body.getLifetime().setInterval(0, 100);
        _loop.getLifetime().setInterval(10, 50);
        _sameLoop.getLifetime().setInterval(10, 50);
        _innerLoop.getLifetime().setInterval(20, 30);
        _otherLoop.getLifetime().setInterval(60, 90);
    }

    ListView nodes(std::initializer_list<uint64_t> ids) {
        return insertNodes(_buffer, ids);
    }

    // A list the function body holds, which no test empties
    ListView bodyNodes(std::initializer_list<uint64_t> ids) {
        return insertNodes(_bodyBuffer, ids);
    }

    static ListView insertNodes(ListBuffer<>& buffer, std::initializer_list<uint64_t> ids) {
        std::vector<ListBuffer<>::ListItemVariant> elements;
        for (const uint64_t id : ids) {
            elements.emplace_back(NodeID(id));
        }

        return buffer.insert(elements);
    }

    void collectNodes(uint64_t handle, std::vector<uint64_t>& ids) {
        ids.clear();
        for (const CellView element : ListTable::layOut(handle, _layouts, _pending)) {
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
    ListBuffer<> _bodyBuffer;
    ListBuffer<> _layouts;
    std::vector<uint64_t> _pending;
    ListTable _table;
    ListSlotStorage _body;
    ListSlotStorage _loop;
    ListSlotStorage _sameLoop;
    ListSlotStorage _innerLoop;
    ListSlotStorage _otherLoop;
};

}

TEST_F(ListSlotOwnershipTest, keepsAHandleOfTheRunTable) {
    const uint64_t owned = _table.own(_innerLoop.flat(nodes({1, 2})));

    EXPECT_EQ(_loop.own(owned), owned);
    EXPECT_EQ(_loop.getSlotCount(), 0u);
}

TEST_F(ListSlotOwnershipTest, keepsAHandleOfItsOwnStorage) {
    const uint64_t handle = _loop.flat(nodes({1, 2}));

    EXPECT_EQ(_loop.own(handle), handle);
    EXPECT_EQ(_loop.getSlotCount(), 1u);
}

TEST_F(ListSlotOwnershipTest, keepsAHandleOfAStorageAsLongLived) {
    const uint64_t outer = _body.flat(bodyNodes({1}));
    const uint64_t same = _sameLoop.flat(nodes({2}));

    EXPECT_EQ(_loop.own(outer), outer);
    EXPECT_EQ(_loop.own(same), same);
    EXPECT_EQ(_loop.getSlotCount(), 0u);
}

TEST_F(ListSlotOwnershipTest, copiesAHandleOfAStorageInsideIt) {
    const uint64_t handle = _innerLoop.join(_innerLoop.flat(nodes({1, 2})), _body.flat(bodyNodes({3})));
    const uint64_t owned = _loop.own(handle);

    _innerLoop.clear();
    reuseTheBuffer();

    EXPECT_NE(owned, handle);
    EXPECT_EQ(_loop.getSlotCount(), 2u);
    EXPECT_EQ(_loop.getCopiedCellCount(), 2u);

    std::vector<uint64_t> ids;
    collectNodes(owned, ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3}));
}

TEST_F(ListSlotOwnershipTest, copiesAHandleOfAStorageItDoesNotHold) {
    const uint64_t owned = _loop.own(_otherLoop.flat(nodes({4})));

    EXPECT_EQ(_loop.getSlotCount(), 1u);
    EXPECT_EQ(_loop.getCopiedCellCount(), 1u);

    std::vector<uint64_t> ids;
    collectNodes(owned, ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {4}));
}

TEST_F(ListSlotOwnershipTest, aStorageOfUnknownLifetimeOutlivesNoOther) {
    ListSlotStorage unknown;

    const uint64_t fromUnknown = unknown.flat(nodes({5}));
    EXPECT_NE(_innerLoop.own(fromUnknown), fromUnknown);

    const uint64_t fromBody = _body.flat(bodyNodes({6}));
    EXPECT_NE(unknown.own(fromBody), fromBody);
}

TEST_F(ListSlotOwnershipTest, reusesItsCopyWithinAnEpoch) {
    const uint64_t handle = _innerLoop.flat(nodes({1, 2, 3}));

    const uint64_t first = _loop.own(handle);
    const uint64_t second = _loop.own(handle);

    EXPECT_EQ(first, second);
    EXPECT_EQ(_loop.getSlotCount(), 1u);
    EXPECT_EQ(_loop.getCopiedCellCount(), 3u);
}

TEST_F(ListSlotOwnershipTest, copiesAgainOnceItIsEmptied) {
    const uint64_t handle = _innerLoop.flat(nodes({1, 2, 3}));

    _loop.own(handle);
    _loop.clear();
    const uint64_t owned = _loop.own(handle);

    EXPECT_EQ(_loop.getSlotCount(), 1u);
    EXPECT_EQ(_loop.getCopiedCellCount(), 3u);

    std::vector<uint64_t> ids;
    collectNodes(owned, ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3}));
}

TEST_F(ListSlotOwnershipTest, takesTheCopyOfAStoreAsLongLived) {
    const uint64_t handle = _innerLoop.flat(nodes({1, 2}));

    const uint64_t inSame = _sameLoop.own(handle);
    const uint64_t inLoop = _loop.own(handle);

    EXPECT_EQ(inLoop, inSame);
    EXPECT_EQ(_loop.getSlotCount(), 0u);
}

TEST_F(ListSlotOwnershipTest, copiesOnceForEachOfTwoAlternatingDestinations) {
    const uint64_t handle = _innerLoop.join(_innerLoop.flat(nodes({1})), _innerLoop.flat(nodes({2})));

    const uint64_t firstInLoop = _loop.own(handle);
    const uint64_t inOther = _otherLoop.own(handle);
    const uint64_t secondInLoop = _loop.own(handle);

    EXPECT_NE(firstInLoop, secondInLoop);
    EXPECT_EQ(_loop.getSlotCount(), 6u);
    EXPECT_EQ(_otherLoop.getSlotCount(), 3u);

    std::vector<uint64_t> ids;
    for (const uint64_t owned : {firstInLoop, inOther, secondInLoop}) {
        collectNodes(owned, ids);
        EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2}));
    }
}

TEST_F(ListSlotOwnershipTest, leavesTheElementsWhereTheyLiveAsLong) {
    _innerLoop.getElementsLifetime().setInterval(0, 100);

    const ListView source = bodyNodes({1, 2, 3});
    const uint64_t owned = _loop.own(_innerLoop.flat(source));

    EXPECT_EQ(_loop.getSlotCount(), 1u);
    EXPECT_EQ(_loop.getCopiedCellCount(), 0u);
    EXPECT_EQ(ListTable::slotOf(owned)._elements, source.elements().data());
}

TEST_F(ListSlotOwnershipTest, copiesTheElementsWhereTheyDoNotLiveAsLong) {
    _innerLoop.getElementsLifetime().setInterval(20, 30);

    const uint64_t owned = _loop.own(_innerLoop.flat(nodes({1, 2, 3})));
    reuseTheBuffer();

    EXPECT_EQ(_loop.getCopiedCellCount(), 3u);

    std::vector<uint64_t> ids;
    collectNodes(owned, ids);
    EXPECT_EQ(ids, (std::vector<uint64_t> {1, 2, 3}));
}

TEST_F(ListSlotOwnershipTest, ownsAChainOfAHundredThousandJoins) {
    uint64_t chain = _innerLoop.flat(nodes({0}));
    for (size_t index = 1; index < CHAIN_LENGTH; index++) {
        chain = _innerLoop.join(chain, _innerLoop.flat(nodes({index})));
    }

    const uint64_t owned = _loop.own(chain);
    _innerLoop.clear();
    reuseTheBuffer();

    ASSERT_EQ(ListTable::getSize(owned), CHAIN_LENGTH);
    EXPECT_EQ(_loop.getCopiedCellCount(), CHAIN_LENGTH);

    const ListView laidOut = ListTable::layOut(owned, _layouts, _pending);
    for (size_t index = 0; index < CHAIN_LENGTH; index++) {
        ASSERT_EQ(laidOut.elements()[index].getAs<NodeID>().getValue(), index);
    }
}

// An accumulator that appends one element at a time keeps its earlier joins in its own store,
// so each step copies the new join and the new element alone
TEST_F(ListSlotOwnershipTest, ownsAnAccumulatorInConstantWorkPerStep) {
    uint64_t accumulated = _loop.own(_innerLoop.flat(nodes({0})));
    _innerLoop.clear();

    for (size_t index = 1; index < ACCUMULATED_COUNT; index++) {
        const size_t slotsBefore = _loop.getSlotCount();

        accumulated = _loop.own(_innerLoop.join(accumulated, _innerLoop.flat(nodes({index}))));
        _innerLoop.clear();

        ASSERT_EQ(_loop.getSlotCount(), slotsBefore + 2);
    }

    EXPECT_EQ(_loop.getCopiedCellCount(), ACCUMULATED_COUNT);

    std::vector<uint64_t> ids;
    collectNodes(accumulated, ids);
    ASSERT_EQ(ids.size(), ACCUMULATED_COUNT);
    for (size_t index = 0; index < ACCUMULATED_COUNT; index++) {
        EXPECT_EQ(ids[index], index);
    }
}

TEST_F(ListSlotOwnershipTest, theRunTableKeepsAHandleOfAStorageLivingForTheRun) {
    _table.getLifetime().setInterval(0, 100);

    const uint64_t handle = _body.flat(bodyNodes({1}));

    EXPECT_EQ(_table.own(handle), handle);
    EXPECT_EQ(_table.getSlotCount(), 0u);
}
