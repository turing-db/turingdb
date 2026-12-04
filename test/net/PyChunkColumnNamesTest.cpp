#include <gtest/gtest.h>

#include <stddef.h>
#include <array>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "LocalMemory.h"
#include "NanobindUtils.h"
#include "QueryResultFormatter.h"
#include "columns/ColumnVector.h"
#include "dataframe/Dataframe.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using Int64 = types::Int64::Primitive;

using turing::test::QueryResultFormatter;

constexpr size_t HEAP_REUSE_COUNT = 256;

constexpr std::string_view AGE_NAME = "the_age_column_with_a_name_longer_than_any_small_string_buffer";
constexpr std::string_view SCORE_NAME = "the_score_column_with_a_name_longer_than_any_small_string_buffer";

void declareOutput(LocalMemory* memory,
                   std::span<const Column* const> chunks,
                   Dataframe* buffered) {
    std::vector<std::string> queryNames {std::string(AGE_NAME), std::string(SCORE_NAME)};
    const std::array<std::string_view, 2> names {queryNames[0], queryNames[1]};

    pybindings::allocChunkColumns(names, chunks, buffered, memory);
}

}

TEST(PyChunkColumnNamesTest, keepsTheNamesOfTheDeclaredColumnsAfterTheDeclarationReturns) {
    LocalMemory memory;

    ColumnVector<Int64> ages;
    ages.push_back(31);
    ages.push_back(-7);

    ColumnVector<Int64> scores;
    scores.push_back(5);
    scores.push_back(1024);

    ColumnVector<Int64> unnamed;
    unnamed.push_back(1);
    unnamed.push_back(2);

    const std::array<const Column*, 3> chunks {&ages, &scores, &unnamed};

    Dataframe buffered;
    declareOutput(&memory, chunks, &buffered);

    std::vector<std::string> fillers;
    for (size_t index = 0; index < HEAP_REUSE_COUNT; index++) {
        fillers.emplace_back(AGE_NAME.size(), 'Z');
        fillers.emplace_back(SCORE_NAME.size(), 'Z');
    }

    pybindings::appendChunkColumns(chunks, 0, ages.size(), &buffered);

    std::vector<std::string> columnNames;
    QueryResultFormatter::appendHeader(columnNames, &buffered);

    const std::vector<std::string> expectedNames {std::string(AGE_NAME), std::string(SCORE_NAME), ""};
    EXPECT_EQ(columnNames, expectedNames);

    std::vector<std::vector<std::string>> rows;
    std::vector<std::string> rowValues;
    QueryResultFormatter::appendRows(rows, rowValues, &buffered);

    const std::vector<std::vector<std::string>> expectedRows {
        {"31", "5", "1"},
        {"-7", "1024", "2"},
    };
    EXPECT_EQ(rows, expectedRows);
}
