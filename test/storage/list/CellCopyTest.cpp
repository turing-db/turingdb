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
#include "map/MapContainer.h"
#include "map/MapView.h"
#include "metadata/DateTime.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using ListItem = ListBuffer<>::ListItemVariant;

// A cell copied into a container stands once the buffer it was built in is emptied and
// reused, whether it holds its value or views it elsewhere
class CellCopyTest : public testing::Test {
protected:
    CellView cell(const ListItem& element) {
        const std::vector<ListItem> elements {element};
        return _buffer.insert(elements).front();
    }

    void reuseTheBuffer() {
        _buffer.clear();

        const std::vector<ListItem> filler(64, ListItem {int64_t {-1}});
        _buffer.insert(filler);
    }

    ListBuffer<> _buffer;
    ListContainer _container;
};

}

TEST_F(CellCopyTest, copiesACellThatHoldsItsValue) {
    const CellView integer = _container.copy(cell(int64_t {42}));
    const CellView real = _container.copy(cell(2.5));
    const CellView boolean = _container.copy(cell(CustomBool {true}));
    const CellView node = _container.copy(cell(NodeID(3)));
    const CellView edge = _container.copy(cell(EdgeID(7)));
    const CellView time = _container.copy(cell(DateTime(1234)));
    const CellView label = _container.copy(cell(LabelID(5)));

    reuseTheBuffer();

    ASSERT_EQ(integer.getTag(), CellTag::Int);
    EXPECT_EQ(integer.getAs<int64_t>(), 42);
    ASSERT_EQ(real.getTag(), CellTag::Double);
    EXPECT_EQ(real.getAs<double>(), 2.5);
    ASSERT_EQ(boolean.getTag(), CellTag::Bool);
    EXPECT_EQ(boolean.getAs<CustomBool>(), CustomBool {true});
    ASSERT_EQ(node.getTag(), CellTag::NodeID);
    EXPECT_EQ(node.getAs<NodeID>(), NodeID(3));
    ASSERT_EQ(edge.getTag(), CellTag::EdgeID);
    EXPECT_EQ(edge.getAs<EdgeID>(), EdgeID(7));
    ASSERT_EQ(time.getTag(), CellTag::DateTime);
    EXPECT_EQ(time.getAs<DateTime>(), DateTime(1234));
    ASSERT_EQ(label.getTag(), CellTag::LabelID);
    EXPECT_EQ(label.getAs<LabelID>(), LabelID(5));
}

TEST_F(CellCopyTest, storesTheCellsItCopiesOneAfterAnother) {
    const CellView first = _container.copy(cell(int64_t {1}));
    const CellView second = _container.copy(cell(CustomBool {true}));
    const CellView third = _container.copy(cell(int64_t {3}));

    EXPECT_EQ(second.getData(), first.getData() + sizeof(CellTag) + sizeof(int64_t));
    EXPECT_EQ(third.getData(), second.getData() + sizeof(CellTag) + sizeof(CustomBool));
}

TEST_F(CellCopyTest, writesAZeroValueByteAfterANull) {
    const std::byte dirtyNull[2] {static_cast<std::byte>(CellTag::Null), std::byte {0xAB}};

    const CellView copy = _container.copy(CellView {dirtyNull});

    ASSERT_EQ(copy.getTag(), CellTag::Null);
    EXPECT_EQ(copy.getData()[sizeof(CellTag)], std::byte {0});
}

TEST_F(CellCopyTest, copiesTheTextACellViews) {
    std::string text = "a string longer than any small-string buffer";
    const CellView copy = _container.copy(cell(std::string_view {text}));

    text.assign(text.size(), '#');
    reuseTheBuffer();

    ASSERT_EQ(copy.getTag(), CellTag::String);
    EXPECT_EQ(copy.getAs<std::string_view>(), "a string longer than any small-string buffer");
}

TEST_F(CellCopyTest, copiesTheEmbeddingAndThePathACellViews) {
    std::vector<float> embedding {1.0f, 2.0f, 3.0f};
    std::vector<uint64_t> path {4, 9, 5};

    const CellView embeddingCopy = _container.copy(cell(types::Embedding::Primitive {embedding}));
    const CellView pathCopy = _container.copy(cell(PathView {path}));

    std::fill(embedding.begin(), embedding.end(), 0.0f);
    std::fill(path.begin(), path.end(), 0);
    reuseTheBuffer();

    ASSERT_EQ(embeddingCopy.getTag(), CellTag::Embedding);
    const types::Embedding::Primitive copiedEmbedding = embeddingCopy.getAs<types::Embedding::Primitive>();
    EXPECT_EQ(std::vector<float>(copiedEmbedding.begin(), copiedEmbedding.end()), (std::vector<float> {1.0f, 2.0f, 3.0f}));

    ASSERT_EQ(pathCopy.getTag(), CellTag::Path);
    const std::span<const uint64_t> copiedPath = pathCopy.getAs<PathView>().getIDs();
    EXPECT_EQ(std::vector<uint64_t>(copiedPath.begin(), copiedPath.end()), (std::vector<uint64_t> {4, 9, 5}));
}

TEST_F(CellCopyTest, copiesTheListACellHolds) {
    std::string text = "an element longer than any small-string buffer";
    const std::vector<ListItem> elements {int64_t {1}, std::string_view {text}, PropertyNull {}};
    const ListView inner = _buffer.insert(elements);

    const CellView copy = _container.copy(cell(inner));

    text.assign(text.size(), '#');
    reuseTheBuffer();

    ASSERT_EQ(copy.getTag(), CellTag::ListView);
    const ListView list = copy.getAs<ListView>();
    ASSERT_EQ(list.size(), 3u);
    EXPECT_EQ(list.elements()[0].getAs<int64_t>(), 1);
    EXPECT_EQ(list.elements()[1].getAs<std::string_view>(), "an element longer than any small-string buffer");
    EXPECT_EQ(list.elements()[2].getTag(), CellTag::Null);
}

TEST_F(CellCopyTest, copiesTheMapACellHolds) {
    MapContainer source;
    std::vector<MapContainer::MapKeyValuePair> entries {
        {"name", std::string_view {"a value longer than any small-string buffer"}},
        {"age", int64_t {42}},
    };
    const MapView map = source.insert(entries);

    const CellView copy = _container.copy(cell(map));

    source.clear();
    std::vector<MapContainer::MapKeyValuePair> filler {
        {"####", std::string_view {"###########################################"}},
        {"###", int64_t {-1}},
    };
    source.insert(filler);

    ASSERT_EQ(copy.getTag(), CellTag::MapView);
    const MapView copied = copy.getAs<MapView>();
    ASSERT_EQ(copied.size(), 2u);
    EXPECT_EQ(copied.entries()[0].getKey(), "age");
    EXPECT_EQ(copied.entries()[0].getValue().getAs<int64_t>(), 42);
    EXPECT_EQ(copied.entries()[1].getKey(), "name");
    EXPECT_EQ(copied.entries()[1].getValue().getAs<std::string_view>(), "a value longer than any small-string buffer");
}
