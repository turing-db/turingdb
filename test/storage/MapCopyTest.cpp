#include <gtest/gtest.h>

#include <stdint.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "CellTag.h"
#include "ID.h"
#include "PathView.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapContainer.h"
#include "map/MapEntryView.h"
#include "map/MapUtils.h"
#include "map/MapView.h"
#include "map/MapWriteCursor.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

std::vector<std::string_view> keysOf(MapView map) {
    std::vector<std::string_view> keys;
    for (const MapEntryView entry : map) {
        keys.push_back(entry.getKey());
    }

    return keys;
}

}

TEST(MapCopyTest, sortsTheEntriesItIsHandedByKey) {
    MapContainer maps;

    const std::array<MapContainer::MapKeyValuePair, 3> entries {
        MapContainer::MapKeyValuePair {.key = "c", .value = int64_t {3}},
        MapContainer::MapKeyValuePair {.key = "a", .value = int64_t {1}},
        MapContainer::MapKeyValuePair {.key = "b", .value = int64_t {2}},
    };

    const MapView map = maps.insert(entries);

    EXPECT_EQ(keysOf(map), (std::vector<std::string_view> {"a", "b", "c"}));
    EXPECT_EQ(map.begin()->getValue().getAs<int64_t>(), 1);
}

// A map a step builds in a buffer holds its entries in the order they were written
TEST(MapCopyTest, sortsTheCopyOfAMapHeldOutOfOrder) {
    MapBuffer<> buffer;

    const std::array<MapBuffer<>::MapKeyValuePair, 3> entries {
        MapBuffer<>::MapKeyValuePair {.key = "b", .value = int64_t {2}},
        MapBuffer<>::MapKeyValuePair {.key = "c", .value = int64_t {3}},
        MapBuffer<>::MapKeyValuePair {.key = "a", .value = int64_t {1}},
    };

    MapContainer copies;
    const MapView copy = copies.copy(buffer.insert(entries));

    EXPECT_EQ(keysOf(copy), (std::vector<std::string_view> {"a", "b", "c"}));
}

// The copy is held sorted, and holds its text, lists and maps once the container the source
// lives in is emptied
TEST(MapCopyTest, copiesAMapInKeyOrder) {
    ListBuffer<> lists;
    const std::vector<ListBuffer<>::ListItemVariant> path {NodeID(4), NodeID(7), NodeID(9)};
    const ListView pathList = lists.insert(path);

    MapContainer source;
    std::string text = "a string longer than any small-string buffer";

    const std::array<MapContainer::MapKeyValuePair, 1> innerEntries {
        MapContainer::MapKeyValuePair {.key = "depth", .value = int64_t {2}},
    };
    const MapView inner = source.insert(innerEntries);

    const std::array<MapContainer::MapKeyValuePair, 4> entries {
        MapContainer::MapKeyValuePair {.key = "path", .value = pathList},
        MapContainer::MapKeyValuePair {.key = "arrival", .value = int64_t {480}},
        MapContainer::MapKeyValuePair {.key = "nlc", .value = std::string_view {text}},
        MapContainer::MapKeyValuePair {.key = "inner", .value = inner},
    };
    const MapView map = source.insert(entries);

    MapContainer copies;
    const MapView copy = copies.copy(map);

    text.assign(text.size(), '#');
    source.clear();
    lists.clear();

    EXPECT_EQ(keysOf(copy), (std::vector<std::string_view> {"arrival", "inner", "nlc", "path"}));

    MapEntryView entry;
    ASSERT_TRUE(findMapEntry(copy, "arrival", entry));
    EXPECT_EQ(entry.getValue().getAs<int64_t>(), 480);

    ASSERT_TRUE(findMapEntry(copy, "nlc", entry));
    EXPECT_EQ(entry.getValue().getAs<std::string_view>(), "a string longer than any small-string buffer");

    ASSERT_TRUE(findMapEntry(copy, "path", entry));
    const ListView copiedPath = entry.getValue().getAs<ListView>();
    ASSERT_EQ(copiedPath.size(), 3u);
    EXPECT_EQ(copiedPath.elements()[2].getAs<NodeID>(), NodeID(9));

    ASSERT_TRUE(findMapEntry(copy, "inner", entry));
    MapEntryView depth;
    ASSERT_TRUE(findMapEntry(entry.getValue().getAs<MapView>(), "depth", depth));
    EXPECT_EQ(depth.getValue().getAs<int64_t>(), 2);
}

// A list of maps of text, a map of a map, a path, an embedding and a null, each copied whole
TEST(MapCopyTest, copiesTheNestedValuesOfAMap) {
    MapContainer source;
    std::string text = "a string longer than any small-string buffer";

    const std::array<MapContainer::MapKeyValuePair, 1> leafEntries {
        MapContainer::MapKeyValuePair {.key = "name", .value = std::string_view {text}},
    };
    const MapView leaf = source.insert(leafEntries);

    const std::array<MapContainer::MapKeyValuePair, 1> middleEntries {
        MapContainer::MapKeyValuePair {.key = "leaf", .value = leaf},
    };
    const MapView middle = source.insert(middleEntries);

    const std::vector<ListBuffer<>::ListItemVariant> listElements {leaf, std::string_view {text}};
    const ListView listOfMaps = source.getLists().insert(listElements);

    std::vector<uint64_t> path {4, 9, 5};
    std::vector<float> embedding {1.0f, 2.0f};

    const std::array<MapContainer::MapKeyValuePair, 5> entries {
        MapContainer::MapKeyValuePair {.key = "embedding", .value = types::Embedding::Primitive {embedding}},
        MapContainer::MapKeyValuePair {.key = "list", .value = listOfMaps},
        MapContainer::MapKeyValuePair {.key = "middle", .value = middle},
        MapContainer::MapKeyValuePair {.key = "none", .value = PropertyNull {}},
        MapContainer::MapKeyValuePair {.key = "path", .value = PathView {path}},
    };
    const MapView map = source.insert(entries);

    MapContainer copies;
    const MapView copy = copies.copy(map);

    text.assign(text.size(), '#');
    std::fill(path.begin(), path.end(), 0);
    std::fill(embedding.begin(), embedding.end(), 0.0f);
    source.clear();

    EXPECT_EQ(keysOf(copy), (std::vector<std::string_view> {"embedding", "list", "middle", "none", "path"}));

    MapEntryView entry;
    ASSERT_TRUE(findMapEntry(copy, "embedding", entry));
    const types::Embedding::Primitive copiedEmbedding = entry.getValue().getAs<types::Embedding::Primitive>();
    EXPECT_EQ(std::vector<float>(copiedEmbedding.begin(), copiedEmbedding.end()), (std::vector<float> {1.0f, 2.0f}));

    ASSERT_TRUE(findMapEntry(copy, "list", entry));
    const ListView copiedList = entry.getValue().getAs<ListView>();
    ASSERT_EQ(copiedList.size(), 2u);
    MapEntryView name;
    ASSERT_TRUE(findMapEntry(copiedList.elements()[0].getAs<MapView>(), "name", name));
    EXPECT_EQ(name.getValue().getAs<std::string_view>(), "a string longer than any small-string buffer");
    EXPECT_EQ(copiedList.elements()[1].getAs<std::string_view>(), "a string longer than any small-string buffer");

    ASSERT_TRUE(findMapEntry(copy, "middle", entry));
    MapEntryView copiedLeaf;
    ASSERT_TRUE(findMapEntry(entry.getValue().getAs<MapView>(), "leaf", copiedLeaf));
    ASSERT_TRUE(findMapEntry(copiedLeaf.getValue().getAs<MapView>(), "name", name));
    EXPECT_EQ(name.getValue().getAs<std::string_view>(), "a string longer than any small-string buffer");

    ASSERT_TRUE(findMapEntry(copy, "none", entry));
    EXPECT_EQ(entry.getValue().getTag(), CellTag::Null);
    EXPECT_EQ(entry.getValue().getData()[sizeof(CellTag)], std::byte {0});

    ASSERT_TRUE(findMapEntry(copy, "path", entry));
    const std::span<const uint64_t> copiedPath = entry.getValue().getAs<PathView>().getIDs();
    EXPECT_EQ(std::vector<uint64_t>(copiedPath.begin(), copiedPath.end()), (std::vector<uint64_t> {4, 9, 5}));
}

// A null a map was decoded with may carry any value byte; its copy carries a zero
TEST(MapCopyTest, writesAZeroValueByteAfterANull) {
    MapBuffer<> buffer;
    const std::byte dirtyNull[2] {static_cast<std::byte>(CellTag::Null), std::byte {0xAB}};

    MapWriteCursor cursor = buffer.reserveMap(2, 1 + sizeof(int64_t));
    cursor.writeKey("a");
    cursor.writeValueBytes(dirtyNull, sizeof(dirtyNull));
    cursor.writeKey("b");
    cursor.writeValue(CellTag::Int, int64_t {5});

    MapContainer copies;
    const MapView copy = copies.copy(cursor.getView());

    EXPECT_EQ(keysOf(copy), (std::vector<std::string_view> {"a", "b"}));
    EXPECT_EQ(copy.entries()[0].getValue().getTag(), CellTag::Null);
    EXPECT_EQ(copy.entries()[0].getValue().getData()[sizeof(CellTag)], std::byte {0});
    EXPECT_EQ(copy.entries()[1].getValue().getAs<int64_t>(), 5);
}
