#include <gtest/gtest.h>

#include <stdint.h>

#include <algorithm>
#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "CellTag.h"
#include "CellView.h"
#include "ID.h"
#include "PathView.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "list/ListWriteCursor.h"
#include "map/MapContainer.h"
#include "map/MapView.h"
#include "metadata/DateTime.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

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

TEST_F(ListCopyTest, copiesTheMapsPathsAndEmbeddingsAListViews) {
    MapContainer maps;
    std::vector<MapContainer::MapKeyValuePair> entries {{"name", std::string_view {"a value longer than any small-string buffer"}}};
    const MapView map = maps.insert(entries);

    std::vector<uint64_t> path {4, 9, 5};
    std::vector<float> embedding {1.0f, 2.0f};
    const ListView source = list({map, PathView {path}, types::Embedding::Primitive {embedding}, int64_t {7}});

    ListContainer container;
    const ListView copy = container.copy(source);

    maps.clear();
    std::vector<MapContainer::MapKeyValuePair> filler {{"####", std::string_view {"###########################################"}}};
    maps.insert(filler);
    std::fill(path.begin(), path.end(), 0);
    std::fill(embedding.begin(), embedding.end(), 0.0f);
    reuseTheBuffer();

    ASSERT_EQ(copy.size(), 4u);

    const MapView copiedMap = copy.elements()[0].getAs<MapView>();
    ASSERT_EQ(copiedMap.size(), 1u);
    EXPECT_EQ(copiedMap.entries()[0].getKey(), "name");
    EXPECT_EQ(copiedMap.entries()[0].getValue().getAs<std::string_view>(), "a value longer than any small-string buffer");

    const std::span<const uint64_t> copiedPath = copy.elements()[1].getAs<PathView>().getIDs();
    EXPECT_EQ(std::vector<uint64_t>(copiedPath.begin(), copiedPath.end()), (std::vector<uint64_t> {4, 9, 5}));

    const types::Embedding::Primitive copiedEmbedding = copy.elements()[2].getAs<types::Embedding::Primitive>();
    EXPECT_EQ(std::vector<float>(copiedEmbedding.begin(), copiedEmbedding.end()), (std::vector<float> {1.0f, 2.0f}));

    EXPECT_EQ(copy.elements()[3].getAs<int64_t>(), 7);
}

TEST_F(ListCopyTest, copiesListsOfListsOfText) {
    std::string text = "an element longer than any small-string buffer";
    const ListView innermost = list({std::string_view {text}, int64_t {1}});
    const ListView inner = list({innermost, std::string_view {text}});
    const ListView source = list({inner, int64_t {2}});

    ListContainer container;
    const ListView copy = container.copy(source);

    text.assign(text.size(), '#');
    reuseTheBuffer();

    ASSERT_EQ(copy.size(), 2u);
    EXPECT_EQ(copy.elements()[1].getAs<int64_t>(), 2);

    const ListView innerCopy = copy.elements()[0].getAs<ListView>();
    ASSERT_EQ(innerCopy.size(), 2u);
    EXPECT_EQ(innerCopy.elements()[1].getAs<std::string_view>(), "an element longer than any small-string buffer");

    const ListView innermostCopy = innerCopy.elements()[0].getAs<ListView>();
    ASSERT_EQ(innermostCopy.size(), 2u);
    EXPECT_EQ(innermostCopy.elements()[0].getAs<std::string_view>(), "an element longer than any small-string buffer");
    EXPECT_EQ(innermostCopy.elements()[1].getAs<int64_t>(), 1);
}

TEST_F(ListCopyTest, writesAZeroValueByteAfterANullBesideText) {
    const std::byte dirtyNull[2] {static_cast<std::byte>(CellTag::Null), std::byte {0xAB}};
    const std::string_view text = "a string longer than any small-string buffer";

    ListWriteCursor cursor = _buffer.reserveList(2, 1 + sizeof(std::string_view));
    cursor.writeRaw(dirtyNull, sizeof(dirtyNull));
    cursor.writeValue(CellTag::String, text);

    ListContainer container;
    const ListView copy = container.copy(cursor.getView());

    ASSERT_EQ(copy.size(), 2u);
    ASSERT_EQ(copy.elements()[0].getTag(), CellTag::Null);
    EXPECT_EQ(copy.elements()[0].getData()[sizeof(CellTag)], std::byte {0});
    EXPECT_EQ(copy.elements()[1].getAs<std::string_view>(), text);
}

TEST_F(ListCopyTest, insertsElementsAndCopiesTheirText) {
    std::string text = "an element longer than any small-string buffer";

    ListContainer container;
    const std::vector<ListBuffer<>::ListItemVariant> innerElements {int64_t {1}, std::string_view {text}};
    const ListView inner = container.insert(innerElements);
    const std::vector<ListBuffer<>::ListItemVariant> elements {inner, std::string_view {text}, PropertyNull {}, NodeID(8)};
    const ListView inserted = container.insert(elements);

    text.assign(text.size(), '#');

    ASSERT_EQ(inserted.size(), 4u);
    const ListView innerInserted = inserted.elements()[0].getAs<ListView>();
    ASSERT_EQ(innerInserted.size(), 2u);
    EXPECT_EQ(innerInserted.elements()[1].getAs<std::string_view>(), "an element longer than any small-string buffer");
    EXPECT_EQ(inserted.elements()[1].getAs<std::string_view>(), "an element longer than any small-string buffer");
    EXPECT_EQ(inserted.elements()[2].getTag(), CellTag::Null);
    EXPECT_EQ(inserted.elements()[2].getData()[sizeof(CellTag)], std::byte {0});
    EXPECT_EQ(inserted.elements()[3].getAs<NodeID>(), NodeID(8));
}
