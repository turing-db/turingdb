#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
#include <utility>

#include "statistics/MostCommonValues.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class MostCommonValuesTest : public TuringTest {
protected:
    void insert(MostCommonValues& values, std::initializer_list<std::pair<uint64_t, size_t>> counts) {
        for (const auto& [hash, count] : counts) {
            for (size_t i = 0; i < count; i++) {
                values.insertHash(hash);
            }
        }
    }
};

TEST_F(MostCommonValuesTest, countsEachInsertedHash) {
    MostCommonValues values;
    insert(values, {{1, 2}, {2, 1}});

    EXPECT_EQ(values.getCount(1), 2u);
    EXPECT_EQ(values.getCount(2), 1u);
    EXPECT_EQ(values.getCount(3), 0u);
    EXPECT_EQ(values.getTotal(), 3u);
    EXPECT_EQ(values.getThreshold(), 0u);
}

TEST_F(MostCommonValuesTest, keepsTheLargestCounts) {
    MostCommonValues values;
    insert(values, {{1, 5}, {2, 4}, {3, 3}, {4, 2}, {5, 1}});

    values.keepMostCommon(2, 1);

    EXPECT_EQ(values.getKeptCount(), 2u);
    EXPECT_EQ(values.getCount(1), 5u);
    EXPECT_EQ(values.getCount(2), 4u);
    EXPECT_EQ(values.getCount(3), 0u);
    EXPECT_EQ(values.getTotal(), 15u);
    EXPECT_EQ(values.getThreshold(), 3u);
}

TEST_F(MostCommonValuesTest, keepsTheSmallerHashOfEqualCounts) {
    MostCommonValues values;
    insert(values, {{30, 2}, {10, 2}, {20, 2}});

    values.keepMostCommon(2, 1);

    EXPECT_EQ(values.getCount(10), 2u);
    EXPECT_EQ(values.getCount(20), 2u);
    EXPECT_EQ(values.getCount(30), 0u);
    EXPECT_EQ(values.getThreshold(), 2u);
}

TEST_F(MostCommonValuesTest, keepsEveryCountWhenFewerThanKept) {
    MostCommonValues values;
    insert(values, {{1, 3}, {2, 1}});

    values.keepMostCommon(5, 1);

    EXPECT_EQ(values.getKeptCount(), 2u);
    EXPECT_EQ(values.getThreshold(), 0u);
}

TEST_F(MostCommonValuesTest, mergeAddsCountsTotalsAndThresholds) {
    MostCommonValues first;
    insert(first, {{1, 4}, {2, 3}, {3, 2}});
    first.keepMostCommon(2, 1);

    MostCommonValues second;
    insert(second, {{1, 1}, {3, 5}, {4, 1}});
    second.keepMostCommon(2, 1);

    first.merge(second);

    EXPECT_EQ(first.getCount(1), 5u);
    EXPECT_EQ(first.getCount(2), 3u);
    EXPECT_EQ(first.getCount(3), 5u);
    EXPECT_EQ(first.getTotal(), 16u);
    EXPECT_EQ(first.getThreshold(), 3u);
}

TEST_F(MostCommonValuesTest, keepingAfterAMergeAddsTheDroppedCountToTheThreshold) {
    MostCommonValues first;
    insert(first, {{1, 6}, {2, 4}, {3, 2}});
    first.keepMostCommon(2, 1);

    MostCommonValues second;
    insert(second, {{1, 5}, {4, 3}, {5, 3}});
    second.keepMostCommon(2, 1);

    first.merge(second);
    first.keepMostCommon(2, 1);

    EXPECT_EQ(first.getCount(1), 11u);
    EXPECT_EQ(first.getCount(2), 4u);
    EXPECT_EQ(first.getThreshold(), 2u + 3u + 3u);
}

TEST_F(MostCommonValuesTest, clearForgetsCountsTotalAndThreshold) {
    MostCommonValues values;
    insert(values, {{1, 3}, {2, 2}, {3, 1}});
    values.keepMostCommon(1, 1);

    values.clear();

    EXPECT_EQ(values.getKeptCount(), 0u);
    EXPECT_EQ(values.getTotal(), 0u);
    EXPECT_EQ(values.getThreshold(), 0u);
}

TEST_F(MostCommonValuesTest, dropsTheCountsBelowTheMinimum) {
    MostCommonValues values;
    insert(values, {{1, 3}, {2, 2}, {3, 1}, {4, 1}});

    values.keepMostCommon(5, 2);

    EXPECT_EQ(values.getKeptCount(), 2u);
    EXPECT_EQ(values.getCount(1), 3u);
    EXPECT_EQ(values.getCount(2), 2u);
    EXPECT_EQ(values.getCount(3), 0u);
    EXPECT_EQ(values.getTotal(), 7u);
    EXPECT_EQ(values.getThreshold(), 1u);
}

TEST_F(MostCommonValuesTest, keepsNoCountOfUniqueValues) {
    MostCommonValues values;
    insert(values, {{1, 1}, {2, 1}, {3, 1}});

    values.keepMostCommon(5, 2);

    EXPECT_EQ(values.getKeptCount(), 0u);
    EXPECT_EQ(values.getTotal(), 3u);
    EXPECT_EQ(values.getThreshold(), 1u);
}

TEST_F(MostCommonValuesTest, addsTheLargestDroppedCountOnceWhenBothRulesDrop) {
    MostCommonValues values;
    insert(values, {{1, 5}, {2, 4}, {3, 3}, {4, 1}});

    values.keepMostCommon(2, 2);

    EXPECT_EQ(values.getKeptCount(), 2u);
    EXPECT_EQ(values.getThreshold(), 3u);
}
