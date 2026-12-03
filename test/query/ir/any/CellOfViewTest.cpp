#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "NLValueStore.h"

#include "list/ListBuffer.h"
#include "list/ListContainer.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

// A cell made of a view a column holds, for a column that lives as long as the cell: to_any
// holds its rows for the step their operand was built in
class CellOfViewTest : public TuringTest {
};

TEST_F(CellOfViewTest, keepsTheListWhereItIs) {
    ListContainer lists;
    const std::vector<ListBuffer<>::ListItemVariant> elements {int64_t {1}, int64_t {2}, int64_t {3}};
    const ListView list = lists.insert(elements);

    NLValueStore values;
    ListBuffer<>::ListItemVariant item {list};

    const CellView borrowed = values.cellOf(item);
    EXPECT_EQ(borrowed.getTag(), CellTag::ListView);
    EXPECT_EQ(borrowed.getAs<ListView>().elements().data(), list.elements().data());
    EXPECT_EQ(borrowed.getAs<ListView>(), list);

    const CellView owned = values.ownCell(item);
    EXPECT_NE(owned.getAs<ListView>().elements().data(), list.elements().data());
    EXPECT_EQ(owned.getAs<ListView>(), list);
}

TEST_F(CellOfViewTest, keepsTheTextWhereItIs) {
    const std::string text = "a string longer than any small-string buffer";

    NLValueStore values;
    ListBuffer<>::ListItemVariant item {std::string_view {text}};

    const CellView borrowed = values.cellOf(item);
    EXPECT_EQ(borrowed.getTag(), CellTag::String);
    EXPECT_EQ(borrowed.getAs<std::string_view>().data(), text.data());

    const CellView scalar = values.cellOf(ListBuffer<>::ListItemVariant {int64_t {7}});
    EXPECT_EQ(scalar.getAs<int64_t>(), 7);
}
