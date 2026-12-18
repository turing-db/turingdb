#include <gtest/gtest.h>

#include <stddef.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLValueStore.h"

#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

// A row a hop or a filter repeated holds the very view the row before it holds, so an
// accumulator owning a chunk copies each run of one view once
class OwnedRepeatedViewTest : public TuringTest {
protected:
    // Two runs of rows sharing one text each, then a row of its own
    static void fillRuns(std::vector<std::string>& text, std::vector<std::string_view>& views) {
        text = {"first", "second", "third"};
        views = {text[0], text[0], text[0], text[1], text[1], text[2]};
    }

    static void overwrite(std::vector<std::string>& text) {
        for (std::string& value : text) {
            value.assign(value.size(), '#');
        }
    }

    static void expectOwnedRuns(std::span<const std::string_view> rows) {
        ASSERT_EQ(rows.size(), 6);

        EXPECT_EQ(rows[0], "first");
        EXPECT_EQ(rows[3], "second");
        EXPECT_EQ(rows[5], "third");

        EXPECT_EQ(rows[1].data(), rows[0].data());
        EXPECT_EQ(rows[2].data(), rows[0].data());
        EXPECT_EQ(rows[4].data(), rows[3].data());
        EXPECT_NE(rows[3].data(), rows[0].data());
        EXPECT_NE(rows[5].data(), rows[3].data());
    }
};

TEST_F(OwnedRepeatedViewTest, copiesARunOfOneViewOnce) {
    std::vector<std::string> text;
    std::vector<std::string_view> views;
    fillRuns(text, views);

    ColumnVector<std::string_view> chunk;
    for (const std::string_view view : views) {
        chunk.push_back(view);
    }

    ColumnVector<std::string_view> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);
    ASSERT_NE(append, nullptr);

    NLValueStore values;
    append(&chunk, &buffer, values);
    overwrite(text);

    EXPECT_EQ(values.getValueCount(), 3);
    expectOwnedRuns(buffer.getRaw());
}

TEST_F(OwnedRepeatedViewTest, copiesARunOfOneNullableViewOnce) {
    std::vector<std::string> text;
    std::vector<std::string_view> views;
    fillRuns(text, views);

    ColumnOptVector<std::string_view> chunk;
    for (size_t row = 0; row < views.size(); row++) {
        chunk.push_back(views[row]);

        if (row == 1) {
            chunk.pushNull();
        }
    }

    ColumnOptVector<std::string_view> buffer;
    const NLOwnedAppendFunction append = NLExecutor::selectOwnedAppendFunction(&buffer);
    ASSERT_NE(append, nullptr);

    NLValueStore values;
    append(&chunk, &buffer, values);
    overwrite(text);

    EXPECT_EQ(values.getValueCount(), 3);
    ASSERT_EQ(buffer.size(), 7);
    EXPECT_FALSE(buffer.get(2).has_value());

    std::vector<std::string_view> rows;
    for (size_t row = 0; row < buffer.size(); row++) {
        if (row != 2) {
            rows.push_back(*buffer.get(row));
        }
    }

    expectOwnedRuns(rows);
}
