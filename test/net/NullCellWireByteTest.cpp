#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <cstddef>
#include <span>
#include <string>
#include <vector>

#include "CellTag.h"
#include "CellView.h"
#include "TuringProtoHeaders.h"
#include "TuringProtoNestedWriter.h"
#include "TuringProtoOutBuf.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapView.h"
#include "map/MapWriteCursor.h"
#include "metadata/PropertyNull.h"

using namespace db;
using namespace net::proto;

namespace {

constexpr size_t BUFFER_CAPACITY = 256;

constexpr std::byte DIRTY_NULL[] = {static_cast<std::byte>(CellTag::Null), std::byte {0xAB}};
constexpr std::byte CLEAN_NULL[] = {static_cast<std::byte>(CellTag::Null), std::byte {0}};

enum class WriteEntry {
    Cells,
    ListView,
    MapEntries,
    MapView,
    NestedInMap,
};

class NullCellWireByteTest : public testing::TestWithParam<WriteEntry> {
protected:
    void encode(const std::byte* nullBytes, std::string& written) {
        ListBuffer<> lists;
        MapBuffer<> maps;

        const CellView null {nullBytes};
        const std::span<const CellView> cells {&null, 1};

        const ListView list = lists.gather(cells);

        MapWriteCursor cursor = maps.reserveMap(1, sizeof(PropertyNull));
        cursor.writeKey("k");
        cursor.writeValueBytes(nullBytes, sizeof(CellTag) + sizeof(PropertyNull));
        const MapView map = cursor.getView();

        const std::vector<MapBuffer<>::MapKeyValuePair> outerEntries = {{"k", list}};
        const MapView outerMap = maps.insert(outerEntries);

        TuringProtoOutBuf outBuf(BUFFER_CAPACITY);
        NestedContainerWriter writer(&outBuf);

        switch (GetParam()) {
            case WriteEntry::Cells:
                writer.writeCells(cells);
            break;
            case WriteEntry::ListView:
                writer.writeListView(list);
            break;
            case WriteEntry::MapEntries:
                writer.writeMapEntries(map.entries());
            break;
            case WriteEntry::MapView:
                writer.writeMapView(map);
            break;
            case WriteEntry::NestedInMap:
                writer.writeMapView(outerMap);
            break;
        }

        written.assign(outBuf.data(), outBuf.size());
    }
};

}

TEST_P(NullCellWireByteTest, aNullIsSentWithAZeroValueByte) {
    std::string written;
    encode(DIRTY_NULL, written);

    const size_t size = written.size();
    ASSERT_GE(size, 2u);

    EXPECT_EQ(static_cast<uint8_t>(written[size - 2]), static_cast<uint8_t>(CellTag::Null));
    EXPECT_EQ(static_cast<uint8_t>(written[size - 1]), 0u);
}

TEST_P(NullCellWireByteTest, aNullIsSentAsTheSameBytesWhateverItsStoredValueByte) {
    std::string dirtyWritten;
    encode(DIRTY_NULL, dirtyWritten);

    std::string cleanWritten;
    encode(CLEAN_NULL, cleanWritten);

    EXPECT_EQ(dirtyWritten, cleanWritten);
}

TEST(NullCellWireWidthTest, aNullCellRowIsItsByteSizeThenTagThenOneZeroByte) {
    const CellView null {CLEAN_NULL};
    const std::span<const CellView> cells {&null, 1};

    TuringProtoOutBuf outBuf(BUFFER_CAPACITY);
    NestedContainerWriter writer(&outBuf);
    writer.writeCells(cells);

    const WireSize listByteSize = 1;
    std::string expected(sizeof(WireSize), '\0');
    memcpy(expected.data(), &listByteSize, sizeof(WireSize));
    expected.push_back(static_cast<char>(CellTag::Null));
    expected.push_back('\0');

    EXPECT_EQ(std::string(outBuf.data(), outBuf.size()), expected);
}

INSTANTIATE_TEST_SUITE_P(EveryEntryPoint,
                         NullCellWireByteTest,
                         ::testing::Values(WriteEntry::Cells,
                                           WriteEntry::ListView,
                                           WriteEntry::MapEntries,
                                           WriteEntry::MapView,
                                           WriteEntry::NestedInMap));
