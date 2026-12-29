#include <gtest/gtest.h>

#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "buffers/RawBuffer.h"
#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"
#include "map/MapBuffer.h"

using namespace db;

namespace {

// A released buffer holds no chunk, not even the ones clear() keeps for the next fill, and
// fills again
class BufferReleaseTest : public testing::Test {
protected:
    const std::string _text = std::string(3000, 'x');
    const std::vector<ListBuffer<>::ListItemVariant> _elements {int64_t {7}, std::string_view {_text}};
    const std::vector<MapBuffer<>::MapKeyValuePair> _entries {{"count", int64_t {7}}, {"text", std::string_view {_text}}};
};

}

TEST_F(BufferReleaseTest, aStringBufferFreesTheChunksItKeptAndFillsAgain) {
    StringBuffer strings;
    strings.insert(_text);
    strings.clear();
    EXPECT_EQ(strings.holdsChunks(), BUFFERS_KEEP_CHUNKS);

    strings.release();
    EXPECT_FALSE(strings.holdsChunks());

    EXPECT_TRUE(strings.insert(_text) == _text);
    EXPECT_EQ(strings.getByteCount(), _text.size());

    strings.release();
    strings.release();
    EXPECT_FALSE(strings.holdsChunks());
    EXPECT_EQ(strings.getByteCount(), 0u);
}

TEST_F(BufferReleaseTest, aListBufferFreesTheChunksItKeptAndFillsAgain) {
    ListBuffer<> lists;
    lists.insert(_elements);
    lists.clear();
    EXPECT_EQ(lists.holdsChunks(), BUFFERS_KEEP_CHUNKS);

    lists.release();
    EXPECT_FALSE(lists.holdsChunks());

    EXPECT_EQ(lists.insert(_elements).size(), _elements.size());
    EXPECT_GT(lists.getByteCount(), 0u);

    lists.release();
    lists.release();
    EXPECT_FALSE(lists.holdsChunks());
    EXPECT_EQ(lists.getByteCount(), 0u);
}

TEST_F(BufferReleaseTest, aMapBufferFreesTheChunksItKeptAndFillsAgain) {
    MapBuffer<> maps;
    maps.insert(_entries);
    maps.clear();
    EXPECT_EQ(maps.holdsChunks(), BUFFERS_KEEP_CHUNKS);

    maps.release();
    EXPECT_FALSE(maps.holdsChunks());

    EXPECT_EQ(maps.insert(_entries).size(), _entries.size());
    EXPECT_GT(maps.getByteCount(), 0u);

    maps.release();
    maps.release();
    EXPECT_FALSE(maps.holdsChunks());
    EXPECT_EQ(maps.getByteCount(), 0u);
}
