#include <gtest/gtest.h>

#include <stdint.h>

#include <compare>
#include <string_view>
#include <vector>

#include "CellOrder.h"
#include "CellView.h"
#include "list/EncodedList.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListHash.h"
#include "list/ListView.h"
#include "list/ListWriteCursor.h"

using namespace db;

namespace {

using ListItem = ListBuffer<>::ListItemVariant;

// A list whose element views point at cells stored elsewhere, out of order and one of them
// twice, is the same list as one whose elements were written together
class ScatteredListTest : public testing::Test {
protected:
    void SetUp() override {
        const std::vector<ListItem> nestedElements {int64_t {1}, std::string_view {"x"}};
        const ListView nested = _cells.insert(nestedElements);

        _double = _cells.insertCell(2.5);
        _cells.insertCell(int64_t {-1});
        _text = _cells.insertCell(std::string_view {"a text longer than any small-string buffer"});
        _integer = _cells.insertCell(int64_t {42});
        _list = _cells.insertCell(nested);

        ListWriteCursor cursor = _lists.reserveViews(5);
        for (const CellView cell : {_text, _integer, _text, _list, _double}) {
            cursor.writeView(cell);
        }
        ASSERT_TRUE(cursor.isComplete());
        _scattered = cursor.getView();

        const std::vector<ListItem> elements {
            std::string_view {"a text longer than any small-string buffer"},
            int64_t {42},
            std::string_view {"a text longer than any small-string buffer"},
            nested,
            2.5,
        };
        _together = _lists.insert(elements);
    }

    ListBuffer<> _cells;
    ListBuffer<> _lists;
    CellView _double;
    CellView _text;
    CellView _integer;
    CellView _list;
    ListView _scattered;
    ListView _together;
};

}

TEST_F(ScatteredListTest, viewsTheCellsWhereTheyAreStored) {
    ASSERT_EQ(_scattered.size(), 5u);
    EXPECT_EQ(_scattered.elements()[0].getData(), _text.getData());
    EXPECT_EQ(_scattered.elements()[1].getData(), _integer.getData());
    EXPECT_EQ(_scattered.elements()[2].getData(), _text.getData());
    EXPECT_EQ(_scattered.elements()[3].getData(), _list.getData());
    EXPECT_EQ(_scattered.elements()[4].getData(), _double.getData());
}

TEST_F(ScatteredListTest, comparesAndHashesAsTheListWrittenTogether) {
    EXPECT_TRUE(_scattered == _together);
    EXPECT_EQ(_scattered <=> _together, std::strong_ordering::equal);
    EXPECT_EQ(hashList(_scattered), hashList(_together));
}

TEST_F(ScatteredListTest, encodesAndCopiesAsTheListWrittenTogether) {
    const EncodedList encoded {_scattered};
    EXPECT_EQ(encoded, EncodedList {_together});

    ListContainer container;
    EXPECT_TRUE(container.copy(_scattered) == _together);
    EXPECT_TRUE(encoded.decodeInto(container) == _together);
}

TEST_F(ScatteredListTest, slicesTheViewsItHolds) {
    const ListView slice = _scattered.slice(2, 2);

    ASSERT_EQ(slice.size(), 2u);
    EXPECT_EQ(slice.elements()[0].getData(), _text.getData());
    EXPECT_EQ(slice.elements()[1].getData(), _list.getData());
}
