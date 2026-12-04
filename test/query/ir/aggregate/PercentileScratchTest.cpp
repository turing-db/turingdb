#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <optional>
#include <vector>

#include "NLExecutor.h"
#include "NLProgramLists.h"

#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t ROW_COUNT = 50;
constexpr size_t LIST_SIZE = 40;

std::optional<ListView> readList(const Column* input, size_t row) {
    return static_cast<const ColumnVector<ListView>*>(input)->getRaw()[row];
}

std::optional<double> readPercentile(const Column* input, size_t row) {
    return static_cast<const ColumnVector<double>*>(input)->getRaw()[row];
}

}

TEST(PercentileScratchTest, sortsTheNumbersOfEveryCallInOneScratch) {
    ListBuffer<> listBuffer;
    ColumnVector<ListView> lists;
    ColumnVector<double> percentiles;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        std::vector<ListBuffer<>::ListItemVariant> elements;
        for (size_t index = 0; index < LIST_SIZE + row; index++) {
            elements.push_back(static_cast<int64_t>(LIST_SIZE + row - 1 - index));
        }

        lists.push_back(listBuffer.insert(elements));
        percentiles.push_back(0.5);
    }

    ColumnOptVector<double> result;
    NLPercentileData data {&lists, &readList, &percentiles, &readPercentile, &result};

    NLExecutor::runPercentileCont(nullptr, &data);

    const AllocationCounter allocations;
    NLExecutor::runPercentileCont(nullptr, &data);
    EXPECT_EQ(allocations.getCount(), 0u);

    ASSERT_EQ(result.size(), ROW_COUNT);
    for (size_t row = 0; row < ROW_COUNT; row++) {
        const double count = static_cast<double>(LIST_SIZE + row);
        ASSERT_TRUE(result.isValid(row));
        EXPECT_EQ(result.getValue(row), (count - 1) / 2);
    }
}
