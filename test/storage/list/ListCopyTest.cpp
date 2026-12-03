#include <gtest/gtest.h>

#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "CellView.h"
#include "ID.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "metadata/DateTime.h"

using namespace db;

namespace {

// A copy into a container stands once the buffer the list was built in is emptied and reused,
// whether the list holds its values in its cells or views them elsewhere
class ListCopyTest : public testing::Test {
protected:
    ListView list(std::vector<ListBuffer<>::ListItemVariant> elements) {
        return _buffer.insert(elements);
    }

    // What the buffer held is overwritten by a list of as many bytes or more
    void reuseTheBuffer() {
        _buffer.clear();

        std::vector<ListBuffer<>::ListItemVariant> filler(64, ListBuffer<>::ListItemVariant {int64_t {-1}});
        _buffer.insert(filler);
    }

    ListBuffer<> _buffer;
};

}

TEST_F(ListCopyTest, copiesAListOfValuesHeldInItsCells) {
    const ListView source = list({NodeID(3), NodeID(1), int64_t {42}, PropertyNull {}, 2.5, EdgeID(7), DateTime(1234)});

    ListContainer container;
    const ListView copy = container.copy(source);
    EXPECT_NE(copy.elements().data(), source.elements().data());

    reuseTheBuffer();

    ASSERT_EQ(copy.size(), 7u);
    EXPECT_EQ(copy.elements()[0].getTag(), CellTag::NodeID);
    EXPECT_EQ(copy.elements()[0].getAs<NodeID>(), NodeID(3));
    EXPECT_EQ(copy.elements()[1].getAs<NodeID>(), NodeID(1));
    EXPECT_EQ(copy.elements()[2].getAs<int64_t>(), 42);
    EXPECT_EQ(copy.elements()[3].getTag(), CellTag::Null);
    EXPECT_EQ(copy.elements()[4].getAs<double>(), 2.5);
    EXPECT_EQ(copy.elements()[5].getAs<EdgeID>(), EdgeID(7));
    EXPECT_EQ(copy.elements()[6].getAs<DateTime>(), DateTime(1234));
}

TEST_F(ListCopyTest, copiesTheTextAndTheNestedListsAListViews) {
    std::string text = "a string longer than any small-string buffer";
    const ListView inner = list({NodeID(5), NodeID(6)});
    const ListView source = list({NodeID(4), std::string_view {text}, inner});

    ListContainer container;
    const ListView copy = container.copy(source);

    text.assign(text.size(), '#');
    reuseTheBuffer();

    ASSERT_EQ(copy.size(), 3u);
    EXPECT_EQ(copy.elements()[0].getAs<NodeID>(), NodeID(4));
    EXPECT_EQ(copy.elements()[1].getAs<std::string_view>(), "a string longer than any small-string buffer");

    const ListView innerCopy = copy.elements()[2].getAs<ListView>();
    ASSERT_EQ(innerCopy.size(), 2u);
    EXPECT_EQ(innerCopy.elements()[1].getAs<NodeID>(), NodeID(6));
}

TEST_F(ListCopyTest, copiesAnEmptyList) {
    const ListView source = list({});

    ListContainer container;
    EXPECT_TRUE(container.copy(source).empty());
}

TEST_F(ListCopyTest, copiesAListOfValuesIntoAnotherBuffer) {
    const ListView source = list({NodeID(3), int64_t {42}, PropertyNull {}});

    ListBuffer<> other;
    const ListView copy = other.copy(source);

    reuseTheBuffer();

    ASSERT_EQ(copy.size(), 3u);
    EXPECT_EQ(copy.elements()[0].getAs<NodeID>(), NodeID(3));
    EXPECT_EQ(copy.elements()[1].getAs<int64_t>(), 42);
    EXPECT_EQ(copy.elements()[2].getTag(), CellTag::Null);
}
