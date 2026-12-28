#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"

using namespace db;

namespace {

constexpr size_t LONG_TEXT_BYTES = 5000;

}

// A buffer counts the bytes it holds as it commits them, and its containers add up the counts of
// theirs, so an owner of copied values knows what they take without walking them
TEST(BufferByteCountTest, countsTheBytesAStringBufferHoldsUntilItIsCleared) {
    const std::string longText(LONG_TEXT_BYTES, 'x');

    StringBuffer strings;
    strings.insert("abc");
    strings.insert(longText);

    EXPECT_EQ(strings.getByteCount(), LONG_TEXT_BYTES + 3);

    strings.clear();
    EXPECT_EQ(strings.getByteCount(), 0u);

    strings.insert("ab");
    EXPECT_EQ(strings.getByteCount(), 2u);
}

TEST(BufferByteCountTest, countsTheCellsAndTheTextOfTheListsAContainerHolds) {
    const std::string longText(LONG_TEXT_BYTES, 'y');
    const std::vector<ListBuffer<>::ListItemVariant> items {
        ListBuffer<>::ListItemVariant {types::Int64::Primitive {1}},
        ListBuffer<>::ListItemVariant {types::String::Primitive {longText}},
        ListBuffer<>::ListItemVariant {types::Int64::Primitive {2}},
    };

    ListContainer source;
    const ListView list = source.insert(items);

    ListContainer copies;
    EXPECT_EQ(copies.getByteCount(), 0u);

    copies.copy(list);
    const size_t oneCopy = copies.getByteCount();
    EXPECT_GE(oneCopy, LONG_TEXT_BYTES + items.size() * sizeof(CellView));

    copies.copy(list);
    EXPECT_EQ(copies.getByteCount(), 2 * oneCopy);

    copies.clear();
    EXPECT_EQ(copies.getByteCount(), 0u);
}
