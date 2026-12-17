#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>
#include <vector>

#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t FILL_COUNT = 50;
constexpr size_t OVERSIZE_BYTES = 2 * 1024 * 1024;

// A reservation larger than any chunk a cleared buffer keeps takes a chunk of its own, and
// the chunks the buffer kept go on serving the reservations around it
class BufferOversizeReservationTest : public testing::Test {
protected:
    void fill(StringBuffer& strings) {
        strings.insert(_small);
        strings.insert(_oversize);
        strings.insert(_small);
    }

    const std::string _small = std::string(3000, 'x');
    const std::string _oversize = std::string(OVERSIZE_BYTES, 'y');
};

}

TEST_F(BufferOversizeReservationTest, aRefillAllocatesTheOversizeChunkAlone) {
    StringBuffer strings;
    const AllocationCounter firstFill;
    fill(strings);
    const size_t firstFillCount = firstFill.getCount();
    strings.clear();

    const AllocationCounter allocations;

    for (size_t fillIndex = 0; fillIndex < FILL_COUNT; fillIndex++) {
        fill(strings);
        strings.clear();
    }

    EXPECT_EQ(allocations.getCount(), (BUFFERS_KEEP_CHUNKS ? 1 : firstFillCount) * FILL_COUNT);
}

TEST_F(BufferOversizeReservationTest, aReservationFittingNoKeptChunkLeavesThemToTheNextOnes) {
    const std::string medium = std::string(600'000, 'm');
    const std::string large = std::string(900'000, 'l');

    StringBuffer strings;
    strings.insert(_small);
    strings.insert(medium);
    strings.insert(_small);
    strings.clear();

    StringBuffer fresh;
    const AllocationCounter freshFill;
    fresh.insert(_small);
    fresh.insert(large);
    fresh.insert(medium);
    const size_t freshFillCount = freshFill.getCount();

    const AllocationCounter allocations;

    strings.insert(_small);
    strings.insert(large);
    strings.insert(medium);

    EXPECT_EQ(allocations.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : freshFillCount);
}

TEST_F(BufferOversizeReservationTest, aListBufferRefillAllocatesTheOversizeListAlone) {
    const std::vector<ListBuffer<>::ListItemVariant> smallList(10, int64_t {7});
    const std::vector<ListBuffer<>::ListItemVariant> oversizeList(200'000, int64_t {7});

    const auto fillLists = [&](ListBuffer<>& lists) {
        lists.insert(smallList);
        lists.insert(oversizeList);
        lists.insert(smallList);
    };

    ListBuffer<> lists;
    const AllocationCounter first;
    fillLists(lists);
    lists.clear();
    const size_t firstCount = first.getCount();

    fillLists(lists);
    lists.clear();

    const AllocationCounter second;
    fillLists(lists);
    lists.clear();
    const size_t secondCount = second.getCount();

    const AllocationCounter tenth;
    for (size_t fillIndex = 0; fillIndex < 8; fillIndex++) {
        fillLists(lists);
        lists.clear();
    }

    EXPECT_EQ(tenth.getCount(), 8 * secondCount);
    if constexpr (BUFFERS_KEEP_CHUNKS) {
        EXPECT_LE(secondCount, 2u);
    } else {
        EXPECT_EQ(secondCount, firstCount);
    }
}

TEST_F(BufferOversizeReservationTest, aRefilledBufferHoldsEveryValue) {
    StringBuffer strings;
    fill(strings);
    strings.clear();

    std::vector<std::string> expected;
    std::vector<std::string_view> views;

    for (size_t value = 0; value < 40; value++) {
        const size_t size = value % 5 == 2 ? OVERSIZE_BYTES + value : 3000 + 50'000 * (value % 7);
        expected.push_back(std::string(size, static_cast<char>('a' + value % 26)));
        views.push_back(strings.insert(expected.back()));
    }

    for (size_t value = 0; value < expected.size(); value++) {
        EXPECT_TRUE(views[value] == expected[value]) << value;
    }
}
