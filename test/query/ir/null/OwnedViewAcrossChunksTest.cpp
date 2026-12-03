#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLValueStore.h"

#include "CellTag.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

// A chunk whose first row holds the value the accumulator's last row holds shares that row's
// copy, wherever the chunk views it: the chunks of one fill that carry one value hold one copy
class OwnedViewAcrossChunksTest : public TuringTest {
protected:
    using Elements = std::vector<ListBuffer<>::ListItemVariant>;

    static void appendList(ColumnVector<ListView>& chunk, ListView list, size_t rowCount) {
        for (size_t row = 0; row < rowCount; row++) {
            chunk.push_back(list);
        }
    }

    ListBuffer<> _firstLists;
    ListBuffer<> _secondLists;
};

TEST_F(OwnedViewAcrossChunksTest, sharesTheCopyOfAStringTheLastRowHolds) {
    const std::string first = "one text";
    const std::string second = "one text";
    const std::string other = "another";

    ColumnVector<std::string_view> firstChunk;
    firstChunk.push_back(first);
    firstChunk.push_back(first);

    ColumnVector<std::string_view> secondChunk;
    secondChunk.push_back(second);
    secondChunk.push_back(second);
    secondChunk.push_back(other);

    ColumnVector<std::string_view> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);
    ASSERT_NE(append, nullptr);

    NLValueStore values;
    append(&firstChunk, &buffer, values);
    append(&secondChunk, &buffer, values);

    const std::vector<std::string_view>& rows = buffer.getRaw();
    ASSERT_EQ(rows.size(), 5u);

    EXPECT_EQ(values.getValueCount(), 2u);
    EXPECT_EQ(rows[2].data(), rows[1].data());
    EXPECT_EQ(rows[3].data(), rows[1].data());
    EXPECT_EQ(rows[2], "one text");
    EXPECT_EQ(rows[4], "another");
    EXPECT_NE(rows[2].data(), second.data());
}

TEST_F(OwnedViewAcrossChunksTest, sharesTheCopyOfAListTheLastRowHolds) {
    const ListView first = _firstLists.insert(Elements {int64_t {1}, std::string_view {"a"}, 2.5});
    const ListView second = _secondLists.insert(Elements {int64_t {1}, std::string_view {"a"}, 2.5});

    ColumnVector<ListView> firstChunk;
    appendList(firstChunk, first, 3);

    ColumnVector<ListView> secondChunk;
    appendList(secondChunk, second, 3);

    ColumnVector<ListView> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);
    ASSERT_NE(append, nullptr);

    NLValueStore values;
    append(&firstChunk, &buffer, values);
    append(&secondChunk, &buffer, values);

    const std::vector<ListView>& rows = buffer.getRaw();
    ASSERT_EQ(rows.size(), 6u);

    EXPECT_EQ(values.getValueCount(), 1u);
    for (size_t row = 1; row < rows.size(); row++) {
        EXPECT_EQ(rows[row].elements().data(), rows[0].elements().data()) << row;
    }

    EXPECT_NE(rows[0].elements().data(), first.elements().data());
    EXPECT_NE(rows[0].elements().data(), second.elements().data());
}

// [1] and [1.0] are equal and are two values: each chunk's rows return their own
TEST_F(OwnedViewAcrossChunksTest, copiesAListEqualToTheLastRowsAndOfAnotherKind) {
    const ListView integers = _firstLists.insert(Elements {int64_t {1}});
    const ListView doubles = _secondLists.insert(Elements {1.0});

    ColumnVector<ListView> firstChunk;
    appendList(firstChunk, integers, 2);

    ColumnVector<ListView> secondChunk;
    appendList(secondChunk, doubles, 2);

    ColumnVector<ListView> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);

    NLValueStore values;
    append(&firstChunk, &buffer, values);
    append(&secondChunk, &buffer, values);

    const std::vector<ListView>& rows = buffer.getRaw();
    ASSERT_EQ(rows.size(), 4u);

    EXPECT_EQ(values.getValueCount(), 2u);
    EXPECT_EQ(rows[1].front().getTag(), CellTag::Int);
    EXPECT_EQ(rows[2].front().getTag(), CellTag::Double);
    EXPECT_EQ(rows[3].elements().data(), rows[2].elements().data());
}

TEST_F(OwnedViewAcrossChunksTest, sharesTheCopyOfANullableListAcrossANull) {
    const ListView first = _firstLists.insert(Elements {int64_t {7}, int64_t {8}});
    const ListView second = _secondLists.insert(Elements {int64_t {7}, int64_t {8}});

    ColumnOptVector<ListView> firstChunk;
    firstChunk.push_back(first);
    firstChunk.pushNull();

    ColumnOptVector<ListView> secondChunk;
    secondChunk.push_back(second);

    ColumnOptVector<ListView> thirdChunk;
    thirdChunk.push_back(second);
    thirdChunk.push_back(second);

    ColumnOptVector<ListView> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);
    ASSERT_NE(append, nullptr);

    NLValueStore values;
    append(&firstChunk, &buffer, values);
    append(&secondChunk, &buffer, values);
    append(&thirdChunk, &buffer, values);

    ASSERT_EQ(buffer.size(), 5u);
    EXPECT_FALSE(buffer.get(1).has_value());

    // The row before the second chunk is null, so that chunk copies its list; the third
    // chunk follows a row holding it
    EXPECT_EQ(values.getValueCount(), 2u);
    EXPECT_EQ(buffer.get(3)->elements().data(), buffer.get(2)->elements().data());
    EXPECT_EQ(buffer.get(4)->elements().data(), buffer.get(2)->elements().data());
}
