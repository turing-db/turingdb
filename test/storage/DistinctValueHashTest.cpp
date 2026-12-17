#include <gtest/gtest.h>

#include <stdint.h>
#include <bit>
#include <limits>
#include <string>
#include <unordered_set>

#include "statistics/DistinctValueHash.h"

using namespace db;

TEST(DistinctValueHashTest, negativeZeroIsZero) {
    EXPECT_EQ(hashDistinctValue<types::Double>(-0.0), hashDistinctValue<types::Double>(0.0));
}

TEST(DistinctValueHashTest, everyNaNIsOneValue) {
    const double quietNaN = std::numeric_limits<double>::quiet_NaN();
    const double payloadNaN = std::bit_cast<double>(std::bit_cast<uint64_t>(quietNaN) | 0x1234);
    const double negativeNaN = -quietNaN;

    ASSERT_NE(std::bit_cast<uint64_t>(quietNaN), std::bit_cast<uint64_t>(payloadNaN));
    EXPECT_EQ(hashDistinctValue<types::Double>(quietNaN), hashDistinctValue<types::Double>(payloadNaN));
    EXPECT_EQ(hashDistinctValue<types::Double>(quietNaN), hashDistinctValue<types::Double>(negativeNaN));
    EXPECT_NE(hashDistinctValue<types::Double>(quietNaN), hashDistinctValue<types::Double>(1.0));
}

TEST(DistinctValueHashTest, equalStringsFromDifferentBuffersHashEqually) {
    const std::string first = "Alice in a long enough string to live on the heap";
    const std::string second = first;

    ASSERT_NE(first.data(), second.data());
    EXPECT_EQ(hashDistinctValue<types::String>(first), hashDistinctValue<types::String>(second));
    EXPECT_NE(hashDistinctValue<types::String>(first), hashDistinctValue<types::String>("Bob"));
}

TEST(DistinctValueHashTest, distinctIntegersHashDistinctly) {
    std::unordered_set<uint64_t> hashes;
    for (int64_t value = -1000; value < 1000; value++) {
        hashes.insert(hashDistinctValue<types::Int64>(value));
    }

    EXPECT_EQ(hashes.size(), 2000);
}

TEST(DistinctValueHashTest, booleansHashDistinctly) {
    EXPECT_NE(hashDistinctValue<types::Bool>(CustomBool {true}), hashDistinctValue<types::Bool>(CustomBool {false}));
    EXPECT_EQ(hashDistinctValue<types::Bool>(CustomBool {true}), hashDistinctValue<types::Bool>(CustomBool {true}));
}

TEST(DistinctValueHashTest, pointsHashByCoordinatesAndCRS) {
    const Point point(PointCRS::Cartesian, 1.0, 2.0, 0.0);
    const Point samePoint(PointCRS::Cartesian, 1.0, 2.0, 0.0);
    const Point negativeZeroPoint(PointCRS::Cartesian, -0.0, 2.0, 0.0);
    const Point zeroPoint(PointCRS::Cartesian, 0.0, 2.0, 0.0);
    const Point point3D(PointCRS::Cartesian3D, 1.0, 2.0, 0.0);
    const Point otherPoint(PointCRS::Cartesian, 1.0, 3.0, 0.0);

    EXPECT_EQ(hashDistinctValue<types::Point>(point), hashDistinctValue<types::Point>(samePoint));
    EXPECT_EQ(hashDistinctValue<types::Point>(negativeZeroPoint), hashDistinctValue<types::Point>(zeroPoint));
    EXPECT_NE(hashDistinctValue<types::Point>(point), hashDistinctValue<types::Point>(point3D));
    EXPECT_NE(hashDistinctValue<types::Point>(point), hashDistinctValue<types::Point>(otherPoint));
}

TEST(DistinctValueHashTest, collectionsAndEmbeddingsAreNotSketched) {
    EXPECT_FALSE(isDistinctSketched(ValueType::Embedding));
    EXPECT_FALSE(isDistinctSketched(ValueType::List));
    EXPECT_FALSE(isDistinctSketched(ValueType::Map));
    EXPECT_TRUE(isDistinctSketched(ValueType::String));
    EXPECT_TRUE(isDistinctSketched(ValueType::Point));

    static_assert(!DistinctSketchedType<types::Embedding>);
    static_assert(!DistinctSketchedType<types::List>);
    static_assert(!DistinctSketchedType<types::Map>);
}
