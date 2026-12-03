#include <gtest/gtest.h>

#include <stdint.h>

#include <array>
#include <cstddef>

#include "CellTag.h"
#include "CellView.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "list/ListWriteCursor.h"

using namespace db;

namespace {

constexpr std::byte RAW_BYTE {0xAB};

// A null whose value byte came raw from a decoded value is copied as a null written afresh,
// its value byte zero, by the copy of a list as by the copy of one cell
class ListCopyNullByteTest : public testing::Test {
protected:
    // The list of an integer, the raw null and an integer, viewed where the test holds them
    ListView listOverRawCells() {
        ListWriteCursor cursor = _buffer.reserveViews(3);
        cursor.writeView(CellView {_firstCell.data()});
        cursor.writeView(CellView {_nullCell.data()});
        cursor.writeView(CellView {_lastCell.data()});

        return cursor.getView();
    }

    static std::array<std::byte, 1 + sizeof(int64_t)> integerCell(uint8_t value) {
        std::array<std::byte, 1 + sizeof(int64_t)> cell {};
        cell[0] = static_cast<std::byte>(CellTag::Int);
        cell[1] = static_cast<std::byte>(value);

        return cell;
    }

    ListBuffer<> _buffer;
    const std::array<std::byte, 1 + sizeof(int64_t)> _firstCell = integerCell(4);
    const std::array<std::byte, 2> _nullCell {static_cast<std::byte>(CellTag::Null), RAW_BYTE};
    const std::array<std::byte, 1 + sizeof(int64_t)> _lastCell = integerCell(9);
};

}

TEST_F(ListCopyNullByteTest, aListCopyWritesItsNullsAfresh) {
    const ListView source = listOverRawCells();
    ASSERT_EQ(source.elements()[1].getData()[1], RAW_BYTE);

    ListContainer container;
    const ListView copy = container.copy(source);

    ASSERT_EQ(copy.size(), 3u);
    EXPECT_EQ(copy.elements()[0].getAs<int64_t>(), 4);
    EXPECT_EQ(copy.elements()[1].getTag(), CellTag::Null);
    EXPECT_EQ(copy.elements()[1].getData()[1], std::byte {0});
    EXPECT_EQ(copy.elements()[2].getAs<int64_t>(), 9);
}

TEST_F(ListCopyNullByteTest, aCellCopyWritesANullAfresh) {
    ListContainer container;
    const CellView copy = container.copy(CellView {_nullCell.data()});

    EXPECT_EQ(copy.getTag(), CellTag::Null);
    EXPECT_EQ(copy.getData()[1], std::byte {0});
}
