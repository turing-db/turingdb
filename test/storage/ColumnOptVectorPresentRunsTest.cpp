#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <set>
#include <utility>
#include <vector>

#include "columns/ColumnOptVector.h"

using namespace db;

namespace {

using Runs = std::vector<std::pair<size_t, size_t>>;

constexpr size_t ROW_COUNT = 256;

void fillColumn(ColumnOptVector<int64_t>& column, size_t rowCount, const std::set<size_t>& nullRows) {
    for (size_t row = 0; row < rowCount; row++) {
        if (nullRows.contains(row)) {
            column.pushNull();
        } else {
            column.push_back(static_cast<int64_t>(row));
        }
    }
}

void collectRuns(const ColumnOptVector<int64_t>& column, size_t beginRow, size_t endRow, Runs& runs) {
    for (const auto [first, last] : column.getPresentRuns(beginRow, endRow)) {
        runs.emplace_back(first, last);
    }
}

void collectRunsRowByRow(const ColumnOptVector<int64_t>& column, size_t beginRow, size_t endRow, Runs& runs) {
    for (size_t row = beginRow; row < endRow; row++) {
        if (!column.isValid(row)) {
            continue;
        }

        if (!runs.empty() && runs.back().second == row) {
            runs.back().second++;
        } else {
            runs.emplace_back(row, row + 1);
        }
    }
}

}

TEST(ColumnOptVectorPresentRunsTest, givesOneRunOverAColumnWithNoNull) {
    ColumnOptVector<int64_t> column;
    fillColumn(column, ROW_COUNT, {});

    Runs runs;
    collectRuns(column, 10, 200, runs);
    EXPECT_EQ(runs, (Runs {{10, 200}}));

    runs.clear();
    collectRuns(column, 70, 70, runs);
    EXPECT_TRUE(runs.empty());
}

TEST(ColumnOptVectorPresentRunsTest, givesNoRunOverAColumnOfNulls) {
    std::set<size_t> nullRows;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        nullRows.insert(row);
    }

    ColumnOptVector<int64_t> column;
    fillColumn(column, ROW_COUNT, nullRows);

    Runs runs;
    collectRuns(column, 0, ROW_COUNT, runs);
    EXPECT_TRUE(runs.empty());
}

TEST(ColumnOptVectorPresentRunsTest, givesOneRunAcrossTheWordsItSpans) {
    ColumnOptVector<int64_t> column;
    fillColumn(column, ROW_COUNT, {10, 200});

    Runs runs;
    collectRuns(column, 0, ROW_COUNT, runs);
    EXPECT_EQ(runs, (Runs {{0, 10}, {11, 200}, {201, ROW_COUNT}}));

    runs.clear();
    collectRuns(column, 63, 65, runs);
    EXPECT_EQ(runs, (Runs {{63, 65}}));
}

TEST(ColumnOptVectorPresentRunsTest, agreesWithTheValidityOfEachRowInEveryRange) {
    std::set<size_t> sparseNulls {0, 63, 64, 127, 255};
    std::set<size_t> denseNulls;
    std::set<size_t> wordNulls;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        if (row % 3 != 0) {
            denseNulls.insert(row);
        }
        if (row >= 64 && row < 128) {
            wordNulls.insert(row);
        }
    }

    for (const std::set<size_t>& nullRows : {sparseNulls, denseNulls, wordNulls}) {
        ColumnOptVector<int64_t> column;
        fillColumn(column, ROW_COUNT, nullRows);

        for (size_t beginRow = 0; beginRow <= ROW_COUNT; beginRow++) {
            for (size_t endRow = beginRow; endRow <= ROW_COUNT; endRow++) {
                Runs runs;
                collectRuns(column, beginRow, endRow, runs);

                Runs expected;
                collectRunsRowByRow(column, beginRow, endRow, expected);

                ASSERT_EQ(runs, expected) << "rows " << beginRow << " to " << endRow;
            }
        }
    }
}
