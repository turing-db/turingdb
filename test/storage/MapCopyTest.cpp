#include <gtest/gtest.h>

#include <stdint.h>

#include <array>
#include <string>
#include <string_view>
#include <vector>

#include "ID.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapContainer.h"
#include "map/MapEntryView.h"
#include "map/MapUtils.h"
#include "map/MapView.h"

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
