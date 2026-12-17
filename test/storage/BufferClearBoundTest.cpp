#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>
#include <vector>

#include "buffers/RawBuffer.h"
#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t MEBIBYTE = 1024 * 1024;

// What a buffer keeps across clear() is bounded: no chunk past 1 MiB, its first chunk
// included, and no more than MAX_KEPT_BYTES of chunks in all
class BufferClearBoundTest : public testing::Test {
protected:
    // Fills @param strings with @param byteCount bytes of strings of 3,000 characters
    void fill(StringBuffer& strings, size_t byteCount) {
        for (size_t filled = 0; filled < byteCount; filled += _text.size()) {
            strings.insert(_text);
        }
    }

    const std::string _text = std::string(3000, 'x');
};

}

TEST_F(BufferClearBoundTest, anOversizeFirstChunkIsNotKept) {
    const std::string oversize = std::string(5 * MEBIBYTE, 'y');

    StringBuffer strings;
    strings.insert(oversize);
    strings.clear();

    const AllocationCounter allocations;
    strings.insert(_text);

    EXPECT_EQ(allocations.getCount(), 1u);
}

TEST_F(BufferClearBoundTest, aBufferClearedOfItsOversizeFirstChunkFillsAgain) {
    const std::string oversize = std::string(5 * MEBIBYTE, 'y');

    StringBuffer strings;
    strings.insert(oversize);
    strings.clear();

    const std::string_view first = strings.insert(_text);
    const std::string_view second = strings.insert(oversize);
    const std::string_view third = strings.insert(_text);

    EXPECT_TRUE(first == _text);
    EXPECT_TRUE(second == oversize);
    EXPECT_TRUE(third == _text);

    strings.clear();
    strings.clear();

    EXPECT_TRUE(strings.insert(_text) == _text);
}

// A fill of 64 MiB leaves 65 chunks or more; the refill of 1 MiB allocates nothing, and the
// refill of 64 MiB allocates the chunks past the bound again. A buffer that keeps no chunk
// allocates each refill as it did the first fill.
TEST_F(BufferClearBoundTest, aLargeFillKeepsNoMoreThanTheBound) {
    StringBuffer strings;
    const AllocationCounter firstFill;
    fill(strings, 64 * MEBIBYTE);
    const size_t firstFillCount = firstFill.getCount();
    strings.clear();

    StringBuffer fresh;
    const AllocationCounter freshFill;
    fill(fresh, MEBIBYTE);
    const size_t freshFillCount = freshFill.getCount();

    const AllocationCounter withinTheBound;
    fill(strings, MEBIBYTE);
    EXPECT_EQ(withinTheBound.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : freshFillCount);
    strings.clear();

    const AllocationCounter pastTheBound;
    fill(strings, 64 * MEBIBYTE);

    if constexpr (BUFFERS_KEEP_CHUNKS) {
        const size_t keptMebibytes = RawBuffer<char>::MAX_KEPT_BYTES / MEBIBYTE;
        EXPECT_GE(pastTheBound.getCount(), 64 - keptMebibytes - 1);
        EXPECT_LE(pastTheBound.getCount(), 64 - keptMebibytes + 2);
    } else {
        EXPECT_EQ(pastTheBound.getCount(), firstFillCount);
    }
}

TEST_F(BufferClearBoundTest, aListBufferKeepsNoMoreThanTheBound) {
    const std::vector<ListBuffer<>::ListItemVariant> elements(300, int64_t {7});

    const auto fillLists = [&](ListBuffer<>& lists, size_t listCount) {
        for (size_t list = 0; list < listCount; list++) {
            lists.insert(elements);
        }
    };

    ListBuffer<> lists;
    fillLists(lists, 40'000);
    lists.clear();

    ListBuffer<> fresh;
    const AllocationCounter freshFill;
    fillLists(fresh, 200);
    const size_t freshFillCount = freshFill.getCount();

    const AllocationCounter withinTheBound;
    fillLists(lists, 200);
    EXPECT_EQ(withinTheBound.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : freshFillCount);
    lists.clear();

    const AllocationCounter pastTheBound;
    fillLists(lists, 40'000);
    EXPECT_GT(pastTheBound.getCount(), 0u);
}
