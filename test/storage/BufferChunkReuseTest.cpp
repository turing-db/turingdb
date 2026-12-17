#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"
#include "map/MapBuffer.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t VALUE_COUNT = 200;

class BufferChunkReuseTest : public testing::Test {
protected:
    void fillStrings(StringBuffer& strings) {
        for (size_t value = 0; value < VALUE_COUNT; value++) {
            strings.insert(_text);
        }
    }

    void fillLists(ListBuffer<>& lists) {
        for (size_t value = 0; value < VALUE_COUNT; value++) {
            lists.insert(_elements);
        }
    }

    void fillMaps(MapBuffer<>& maps) {
        for (size_t value = 0; value < VALUE_COUNT; value++) {
            maps.insert(_entries);
        }
    }

    const std::string _text = std::string(3000, 'x');
    const std::vector<ListBuffer<>::ListItemVariant> _elements = std::vector<ListBuffer<>::ListItemVariant>(300, int64_t {7});
    const std::vector<MapBuffer<>::MapKeyValuePair> _entries = std::vector<MapBuffer<>::MapKeyValuePair>(150, {"key", int64_t {7}});
};

}

TEST_F(BufferChunkReuseTest, aClearedStringBufferFillsTheChunksItKept) {
    StringBuffer strings;
    const AllocationCounter firstFill;
    fillStrings(strings);
    const size_t firstFillCount = firstFill.getCount();
    strings.clear();

    const AllocationCounter allocations;
    fillStrings(strings);

    EXPECT_EQ(allocations.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : firstFillCount);
}

TEST_F(BufferChunkReuseTest, aClearedListBufferFillsTheChunksItKept) {
    ListBuffer<> lists;
    const AllocationCounter firstFill;
    fillLists(lists);
    const size_t firstFillCount = firstFill.getCount();
    lists.clear();

    const AllocationCounter allocations;
    fillLists(lists);

    EXPECT_EQ(allocations.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : firstFillCount);
}

TEST_F(BufferChunkReuseTest, aClearedMapBufferFillsTheChunksItKept) {
    MapBuffer<> maps;
    const AllocationCounter firstFill;
    fillMaps(maps);
    const size_t firstFillCount = firstFill.getCount();
    maps.clear();

    const AllocationCounter allocations;
    fillMaps(maps);

    EXPECT_EQ(allocations.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : firstFillCount);
}

TEST_F(BufferChunkReuseTest, aRefilledBufferHoldsEveryValue) {
    StringBuffer strings;
    fillStrings(strings);
    strings.clear();

    std::vector<std::string_view> views;
    for (size_t value = 0; value < VALUE_COUNT; value++) {
        views.push_back(strings.insert(std::to_string(value) + _text));
    }

    for (size_t value = 0; value < VALUE_COUNT; value++) {
        EXPECT_EQ(views[value], std::to_string(value) + _text);
    }
}
