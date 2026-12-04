#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "NLGroupHashTable.h"
#include "NLSerializedKey.h"

#include "columns/ColumnVector.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t STEP_ROWS = 1000;
constexpr size_t STEP_COUNT = 10;

void appendText(const Column* column, size_t row, NLSerializedKey& key) {
    key.append(static_cast<const ColumnVector<std::string_view>*>(column)->getRaw()[row]);
}

void fillColumn(const std::vector<std::string>& texts, ColumnVector<std::string_view>& column) {
    column.getRaw().assign(texts.begin(), texts.end());
}

void numbersOf(const NLNumberedKey& key, size_t rowCount, std::vector<uint64_t>& numbers) {
    numbers.clear();
    for (size_t row = 0; row < rowCount; row++) {
        numbers.push_back(key.getNumber(row));
    }
}

}

TEST(NumberedKeyTest, numbersValuesInTheOrderTheyFirstCome) {
    NLNumberedKey key(&appendText);
    ColumnVector<std::string_view> column;
    std::vector<uint64_t> numbers;

    const std::vector<std::string> first {"b", "a", "b", "c", "a"};
    fillColumn(first, column);
    key.number(&column, column.size());
    numbersOf(key, column.size(), numbers);
    EXPECT_EQ(numbers, (std::vector<uint64_t> {0, 1, 0, 2, 1}));

    const std::vector<std::string> second {"c", "d", "a value longer than any small-string buffer", "d"};
    fillColumn(second, column);
    key.number(&column, column.size());
    numbersOf(key, column.size(), numbers);
    EXPECT_EQ(numbers, (std::vector<uint64_t> {2, 3, 4, 3}));

    key.clear();
    const std::vector<std::string> third {"d", "b"};
    fillColumn(third, column);
    key.number(&column, column.size());
    numbersOf(key, column.size(), numbers);
    EXPECT_EQ(numbers, (std::vector<uint64_t> {0, 1}));
}

TEST(NumberedKeyTest, numbersNewValuesWithoutAnAllocationEach) {
    std::vector<std::vector<std::string>> steps(STEP_COUNT);
    for (size_t step = 0; step < STEP_COUNT; step++) {
        for (size_t row = 0; row < STEP_ROWS; row++) {
            steps[step].push_back("a value longer than any small-string buffer, " + std::to_string(step * STEP_ROWS + row));
        }
    }

    NLNumberedKey key(&appendText);
    ColumnVector<std::string_view> column;
    column.getRaw().reserve(STEP_ROWS);

    const AllocationCounter allocations;
    for (const std::vector<std::string>& texts : steps) {
        fillColumn(texts, column);
        key.number(&column, column.size());
    }
    const size_t allocationCount = allocations.getCount();

    EXPECT_EQ(key.getNumber(STEP_ROWS - 1), STEP_COUNT * STEP_ROWS - 1);
    EXPECT_LT(allocationCount, 200u);
}
