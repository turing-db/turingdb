#include <gtest/gtest.h>

#include <stdint.h>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "columns/ColumnIDs.h"
#include "columns/ColumnVector.h"
#include "dataframe/Dataframe.h"
#include "dataframe/NamedColumn.h"

using namespace db;

namespace {

constexpr std::string_view LONG_NAME = "a_column_name_longer_than_any_small_string_buffer";

void addColumnNamedByTemporary(Dataframe* dataframe, Column* column, std::string_view name) {
    const std::string temporary(name);
    dataframe->addColumn(column, temporary);
}

}

TEST(DataframeTest, isEmptyWhenCreated) {
    const Dataframe dataframe;

    EXPECT_EQ(dataframe.size(), 0u);
    EXPECT_TRUE(dataframe.cols().empty());
    EXPECT_EQ(dataframe.getLogicalRowCount(), 0u);
}

TEST(DataframeTest, keepsTheColumnsInTheOrderTheyWereAdded) {
    Dataframe dataframe;

    ColumnNodeIDs nodes;
    ColumnVector<int64_t> ages;
    ColumnVector<int64_t> anonymous;

    dataframe.addColumn(&nodes, "n");
    dataframe.addColumn(&ages, "n.age");
    dataframe.addColumn(&anonymous, "");

    const std::span<const NamedColumn> columns = dataframe.cols();
    ASSERT_EQ(dataframe.size(), 3u);
    ASSERT_EQ(columns.size(), 3u);

    EXPECT_EQ(dataframe[0], &nodes);
    EXPECT_EQ(dataframe[1], &ages);
    EXPECT_EQ(dataframe[2], &anonymous);

    EXPECT_EQ(columns[0].getName(), "n");
    EXPECT_EQ(columns[1].getName(), "n.age");
    EXPECT_EQ(columns[2].getName(), "");

    EXPECT_EQ(columns[1].as<ColumnVector<int64_t>>(), &ages);
    EXPECT_EQ(columns[1].as<ColumnNodeIDs>(), nullptr);
}

TEST(DataframeTest, ownsTheNamesItIsGiven) {
    Dataframe dataframe;

    ColumnVector<int64_t> first;
    ColumnVector<int64_t> second;

    addColumnNamedByTemporary(&dataframe, &first, LONG_NAME);
    addColumnNamedByTemporary(&dataframe, &second, "short");

    std::vector<std::string> fillers;
    for (size_t index = 0; index < 256; index++) {
        fillers.emplace_back(LONG_NAME.size(), 'Z');
    }

    const std::span<const NamedColumn> columns = dataframe.cols();
    ASSERT_EQ(columns.size(), 2u);
    EXPECT_EQ(columns[0].getName(), LONG_NAME);
    EXPECT_EQ(columns[1].getName(), "short");
}

TEST(DataframeTest, clearEmptiesTheColumnsAndKeepsTheirNames) {
    Dataframe dataframe;

    ColumnVector<int64_t> ages;
    ages.push_back(31);
    ages.push_back(-7);
    dataframe.addColumn(&ages, LONG_NAME);

    dataframe.setRowCount(5);
    EXPECT_EQ(dataframe.getLogicalRowCount(), 5u);

    dataframe.clear();

    ASSERT_EQ(dataframe.size(), 1u);
    EXPECT_EQ(dataframe[0], &ages);
    EXPECT_EQ(dataframe.cols()[0].getName(), LONG_NAME);
    EXPECT_EQ(ages.size(), 0u);
    EXPECT_EQ(dataframe.getLogicalRowCount(), 0u);

    ages.push_back(65);
    EXPECT_EQ(dataframe.getLogicalRowCount(), 1u);
}

TEST(DataframeTest, dumpNamesEachColumnByItsPosition) {
    Dataframe dataframe;

    ColumnVector<int64_t> ages;
    ColumnVector<int64_t> anonymous;
    dataframe.addColumn(&ages, "age");
    dataframe.addColumn(&anonymous, "");

    std::ostringstream out;
    dataframe.dump(out);

    const std::string dumped = out.str();
    const std::string header = dumped.substr(0, dumped.find('\n'));
    EXPECT_EQ(header, "Column $0[age]\tColumn $1[]\t");
}
