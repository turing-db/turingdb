#include <gtest/gtest.h>

#include <stddef.h>
#include <string.h>

#include <string>
#include <string_view>

#include "CellView.h"
#include "buffers/StringBuffer.h"
#include "list/CellViewBuffer.h"
#include "map/MapEntryView.h"
#include "map/MapEntryViewBuffer.h"

using namespace db;

namespace {

constexpr size_t MEBIBYTE = 1024 * 1024;

}

// A buffer holding no chunk, fresh or cleared of a first chunk over 1 MiB, answers nextPtr()
// and commit(0), and its first reservation still finds room
class BufferEmptyChunkTest : public testing::Test {
protected:
    void expectCommitsNothing(StringBuffer& strings) {
        const std::string_view committed = strings.commit(0);
        EXPECT_TRUE(committed.empty());

        EXPECT_TRUE(strings.insert("Remy") == "Remy");
    }

    template <typename ViewBuffer, typename View>
    void expectWritesAfterNextPtr(ViewBuffer& views, View view) {
        const View* next = views.nextPtr();
        EXPECT_NE(next, nullptr);

        views.reserveContiguous(1);
        const View* written = views.nextPtr();
        views.write(view);

        EXPECT_EQ(views.nextPtr(), written + 1);
        EXPECT_EQ(memcmp(written, &view, sizeof(View)), 0);
    }

    const std::string _oversize = std::string(5 * MEBIBYTE, 'y');
    const std::byte _byte {42};
};

TEST_F(BufferEmptyChunkTest, commitsNothingOnAFreshStringBuffer) {
    StringBuffer strings;
    expectCommitsNothing(strings);
}

TEST_F(BufferEmptyChunkTest, commitsNothingOnAStringBufferClearedOfAnOversizeChunk) {
    StringBuffer strings;
    strings.insert(_oversize);
    strings.clear();

    expectCommitsNothing(strings);
}

TEST_F(BufferEmptyChunkTest, readsTheNextSlotOfAFreshCellViewBuffer) {
    CellViewBuffer<> views;
    expectWritesAfterNextPtr(views, CellView(&_byte));
}

TEST_F(BufferEmptyChunkTest, readsTheNextSlotOfACellViewBufferClearedOfAnOversizeChunk) {
    CellViewBuffer<> views;
    views.reserveContiguous(2 * MEBIBYTE / sizeof(CellView));
    views.clear();

    expectWritesAfterNextPtr(views, CellView(&_byte));
}

TEST_F(BufferEmptyChunkTest, readsTheNextSlotOfAMapEntryViewBufferClearedOfAnOversizeChunk) {
    MapEntryViewBuffer<> views;
    expectWritesAfterNextPtr(views, MapEntryView(&_byte));

    views.reserveContiguous(2 * MEBIBYTE / sizeof(MapEntryView));
    views.clear();

    expectWritesAfterNextPtr(views, MapEntryView(&_byte));
}
