#include <gtest/gtest.h>

#include <stdint.h>

#include "Hash.h"
#include "HyperLogLog.h"

using namespace db;

namespace {

void insertRange(HyperLogLog& sketch, uint64_t first, uint64_t last) {
    for (uint64_t value = first; value < last; value++) {
        sketch.insertHash(mixKeyBits(value));
    }
}

}

TEST(HyperLogLogMergeTest, unionEqualsSketchFilledDirectly) {
    for (const uint64_t count : {10, 1'000, 100'000}) {
        HyperLogLog first;
        HyperLogLog second;
        HyperLogLog direct;

        insertRange(first, 0, count);
        insertRange(second, count / 2, count * 2);
        insertRange(direct, 0, count * 2);

        first.merge(second);

        EXPECT_EQ(first.getDistinct(), direct.getDistinct());
    }
}

TEST(HyperLogLogMergeTest, mergeIsIdempotent) {
    HyperLogLog sketch;
    insertRange(sketch, 0, 5'000);

    const size_t distinct = sketch.getDistinct();
    const HyperLogLog copy = sketch;
    sketch.merge(copy);

    EXPECT_EQ(sketch.getDistinct(), distinct);
}

TEST(HyperLogLogMergeTest, mergeIntoEmptyCopiesTheOther) {
    HyperLogLog filled;
    insertRange(filled, 0, 300);

    HyperLogLog empty;
    empty.merge(filled);

    EXPECT_EQ(empty.getDistinct(), filled.getDistinct());
}

TEST(HyperLogLogMergeTest, mergeOfEmptyCountsNothing) {
    HyperLogLog first;
    const HyperLogLog second;
    first.merge(second);

    EXPECT_EQ(first.getDistinct(), 0);
}
