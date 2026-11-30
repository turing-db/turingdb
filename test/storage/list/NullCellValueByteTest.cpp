#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <cstddef>
#include <new>
#include <span>
#include <string_view>
#include <vector>

#include "CellTag.h"
#include "CellView.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"
#include "list/ListWriteCursor.h"
#include "map/MapBuffer.h"
#include "map/MapEntryView.h"
#include "map/MapView.h"
#include "map/MapWriteCursor.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using Int64 = types::Int64::Primitive;
using ListItem = ListBuffer<>::ListItemVariant;
using MapItem = MapBuffer<>::MapItemVariant;

constexpr std::byte DIRTY_BYTE {0xAB};
constexpr size_t DIRTY_ELEMENT_COUNT = 64;

std::byte valueByte(const CellView& cell) {
    return cell.getData()[sizeof(CellTag)];
}

class NullCellValueByteTest : public testing::Test {
protected:
    void SetUp() override {
        const std::vector<ListItem> elements(DIRTY_ELEMENT_COUNT, ListItem {Int64 {-1}});
        _lists.insert(elements);
        _lists.clear();

        const std::vector<MapBuffer<>::MapKeyValuePair> entries(DIRTY_ELEMENT_COUNT, {"dirty", MapItem {Int64 {-1}}});
        _maps.insert(entries);
        _maps.clear();
    }

    ListBuffer<> _lists;
    MapBuffer<> _maps;
};

}

TEST_F(NullCellValueByteTest, aListInsertStoresAZeroByteAfterEachNull) {
    std::vector<ListItem> elements(3, ListItem {Int64 {-1}});
    elements[0] = PropertyNull {};
    elements[2] = PropertyNull {};

    const ListView list = _lists.insert(elements);
    const std::span<const CellView> stored = list.elements();
    ASSERT_EQ(stored.size(), 3u);

    ASSERT_EQ(stored[0].getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(stored[0]), std::byte {0});

    ASSERT_EQ(stored[1].getTag(), CellTag::Int);
    EXPECT_EQ(stored[1].getAs<Int64>(), -1);

    ASSERT_EQ(stored[2].getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(stored[2]), std::byte {0});
}

TEST_F(NullCellValueByteTest, aMapInsertStoresAZeroByteAfterEachNull) {
    std::vector<MapBuffer<>::MapKeyValuePair> entries = {
        {"a", MapItem {Int64 {-1}}},
        {"b", MapItem {Int64 {-1}}},
        {"c", MapItem {Int64 {-1}}},
    };
    entries[0].value = PropertyNull {};
    entries[2].value = PropertyNull {};

    const MapView map = _maps.insert(entries);
    const std::span<const MapEntryView> stored = map.entries();
    ASSERT_EQ(stored.size(), 3u);

    const CellView first = stored[0].getValue();
    ASSERT_EQ(first.getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(first), std::byte {0});

    const CellView second = stored[1].getValue();
    ASSERT_EQ(second.getTag(), CellTag::Int);
    EXPECT_EQ(second.getAs<Int64>(), -1);

    const CellView third = stored[2].getValue();
    ASSERT_EQ(third.getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(third), std::byte {0});
}

TEST_F(NullCellValueByteTest, aListCursorStoresAZeroByteAfterEachNull) {
    alignas(PropertyNull) std::byte storage[sizeof(PropertyNull)];
    std::fill_n(storage, sizeof(PropertyNull), DIRTY_BYTE);
    const PropertyNull* null = new (storage) PropertyNull;

    const size_t valueBytes = sizeof(PropertyNull) + sizeof(Int64) + sizeof(PropertyNull);
    ListWriteCursor cursor = _lists.reserveList(3, valueBytes);
    cursor.writeValue(CellTag::Null, *null);
    cursor.writeValue(CellTag::Int, Int64 {-1});
    cursor.writeValue(CellTag::Null, *null);
    ASSERT_TRUE(cursor.isComplete());

    const std::span<const CellView> stored = cursor.getView().elements();
    ASSERT_EQ(stored.size(), 3u);

    ASSERT_EQ(stored[0].getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(stored[0]), std::byte {0});

    ASSERT_EQ(stored[1].getTag(), CellTag::Int);
    EXPECT_EQ(stored[1].getAs<Int64>(), -1);

    ASSERT_EQ(stored[2].getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(stored[2]), std::byte {0});
}

TEST_F(NullCellValueByteTest, aMapCursorStoresAZeroByteAfterEachNull) {
    alignas(PropertyNull) std::byte storage[sizeof(PropertyNull)];
    std::fill_n(storage, sizeof(PropertyNull), DIRTY_BYTE);
    const PropertyNull* null = new (storage) PropertyNull;

    const size_t valueBytes = sizeof(PropertyNull) + sizeof(Int64) + sizeof(PropertyNull);
    MapWriteCursor cursor = _maps.reserveMap(3, valueBytes);
    cursor.writeKey("a");
    cursor.writeValue(CellTag::Null, *null);
    cursor.writeKey("b");
    cursor.writeValue(CellTag::Int, Int64 {-1});
    cursor.writeKey("c");
    cursor.writeValue(CellTag::Null, *null);
    ASSERT_TRUE(cursor.isComplete());

    const std::span<const MapEntryView> stored = cursor.getView().entries();
    ASSERT_EQ(stored.size(), 3u);

    const CellView first = stored[0].getValue();
    ASSERT_EQ(first.getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(first), std::byte {0});

    const CellView second = stored[1].getValue();
    ASSERT_EQ(second.getTag(), CellTag::Int);
    EXPECT_EQ(second.getAs<Int64>(), -1);

    const CellView third = stored[2].getValue();
    ASSERT_EQ(third.getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(third), std::byte {0});
}

TEST_F(NullCellValueByteTest, aNullListElementStillTakesOneValueByte) {
    const std::vector<ListItem> elements = {
        ListItem {PropertyNull {}},
        ListItem {Int64 {5}},
        ListItem {PropertyNull {}},
        ListItem {Int64 {6}},
    };

    const ListView list = _lists.insert(elements);
    const std::span<const CellView> stored = list.elements();
    ASSERT_EQ(stored.size(), 4u);

    const ptrdiff_t nullWidth = stored[1].getData() - stored[0].getData();
    EXPECT_EQ(nullWidth, static_cast<ptrdiff_t>(sizeof(CellTag) + 1));

    const ptrdiff_t integerWidth = stored[2].getData() - stored[1].getData();
    EXPECT_EQ(integerWidth, static_cast<ptrdiff_t>(sizeof(CellTag) + sizeof(Int64)));

    EXPECT_EQ(stored[0].getTag(), CellTag::Null);
    EXPECT_EQ(stored[1].getAs<Int64>(), 5);
    EXPECT_EQ(stored[2].getTag(), CellTag::Null);
    EXPECT_EQ(stored[3].getAs<Int64>(), 6);
}

TEST_F(NullCellValueByteTest, aNullMapValueStillTakesOneValueByte) {
    const std::vector<MapBuffer<>::MapKeyValuePair> entries = {
        {"a", MapItem {PropertyNull {}}},
        {"b", MapItem {Int64 {5}}},
        {"c", MapItem {Int64 {6}}},
    };

    const MapView map = _maps.insert(entries);
    const std::span<const MapEntryView> stored = map.entries();
    ASSERT_EQ(stored.size(), 3u);

    const CellView a = stored[0].getValue();
    const CellView b = stored[1].getValue();
    const CellView c = stored[2].getValue();

    const ptrdiff_t nullEntryWidth = b.getData() - a.getData();
    EXPECT_EQ(nullEntryWidth, static_cast<ptrdiff_t>(sizeof(std::string_view) + sizeof(CellTag) + 1));

    EXPECT_EQ(a.getTag(), CellTag::Null);
    EXPECT_EQ(b.getAs<Int64>(), 5);
    EXPECT_EQ(c.getAs<Int64>(), 6);
}

TEST(NullCellValueByteStaticTest, theSharedNullElementHasAZeroValueByte) {
    const CellView null = CellView::nullElement();

    EXPECT_EQ(null.getTag(), CellTag::Null);
    EXPECT_EQ(valueByte(null), std::byte {0});
}
