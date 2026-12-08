#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <functional>
#include <limits>
#include <stdint.h>
#include <string_view>

#include "CellOrder.h"
#include "list/ListBuffer.h"
#include "list/ListHash.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapHash.h"
#include "map/MapView.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using Embedding = types::Embedding::Primitive;

// Equivalence of stored values, which list and map == and the property hash index key
// on, holds every NaN as one value. An embedding follows the rule a double inside a list or
// a map follows, and every hash used beside that equivalence agrees with it.
class EmbeddingNaNEquivalenceTest : public testing::Test {
protected:
    MapView mapOf(std::string_view key, MapBuffer<>::MapItemVariant value) {
        const std::array<MapBuffer<>::MapKeyValuePair, 1> entries {
            MapBuffer<>::MapKeyValuePair {.key = key, .value = value},
        };

        return _maps.insert(entries);
    }

    ListView listOf(ListBuffer<>::ListItemVariant item) {
        const std::array<ListBuffer<>::ListItemVariant, 1> items {item};

        return _lists.insert(items);
    }

    Embedding quietNaN() const { return Embedding {_quietNaN.data(), _quietNaN.size()}; }
    Embedding otherQuietNaN() const { return Embedding {_otherQuietNaN.data(), _otherQuietNaN.size()}; }
    Embedding negativeNaN() const { return Embedding {_negativeNaN.data(), _negativeNaN.size()}; }
    Embedding payloadNaN() const { return Embedding {_payloadNaN.data(), _payloadNaN.size()}; }
    Embedding nanLast() const { return Embedding {_nanLast.data(), _nanLast.size()}; }
    Embedding zero() const { return Embedding {_zero.data(), _zero.size()}; }
    Embedding negativeZero() const { return Embedding {_negativeZero.data(), _negativeZero.size()}; }

    static constexpr float NAN_VALUE = std::numeric_limits<float>::quiet_NaN();

    const std::array<float, 2> _quietNaN {NAN_VALUE, 1.0f};
    const std::array<float, 2> _otherQuietNaN {NAN_VALUE, 1.0f};
    const std::array<float, 2> _negativeNaN {-NAN_VALUE, 1.0f};
    const std::array<float, 2> _payloadNaN {std::bit_cast<float>(uint32_t {0x7FC00001}), 1.0f};
    const std::array<float, 2> _nanLast {1.0f, NAN_VALUE};
    const std::array<float, 2> _zero {0.0f, 1.0f};
    const std::array<float, 2> _negativeZero {-0.0f, 1.0f};
    MapBuffer<> _maps;
    ListBuffer<> _lists;
};

}

TEST_F(EmbeddingNaNEquivalenceTest, anEmbeddingHoldingNaNEqualsItself) {
    EXPECT_TRUE(EmbeddingEqual {}(quietNaN(), quietNaN()));
    EXPECT_TRUE(EmbeddingEqual {}(quietNaN(), otherQuietNaN()));
}

TEST_F(EmbeddingNaNEquivalenceTest, everyNaNPayloadIsOneValue) {
    EXPECT_TRUE(EmbeddingEqual {}(quietNaN(), negativeNaN()));
    EXPECT_TRUE(EmbeddingEqual {}(quietNaN(), payloadNaN()));
}

TEST_F(EmbeddingNaNEquivalenceTest, aNaNDoesNotEqualANumber) {
    EXPECT_FALSE(EmbeddingEqual {}(quietNaN(), zero()));
    EXPECT_FALSE(EmbeddingEqual {}(zero(), quietNaN()));
}

TEST_F(EmbeddingNaNEquivalenceTest, aNaNEqualsOnlyANaNAtTheSamePosition) {
    EXPECT_FALSE(EmbeddingEqual {}(quietNaN(), nanLast()));
    EXPECT_FALSE(listOf(quietNaN()) == listOf(nanLast()));
    EXPECT_FALSE(mapOf("e", quietNaN()) == mapOf("e", nanLast()));
}

TEST_F(EmbeddingNaNEquivalenceTest, theTwoZerosAreOneValue) {
    EXPECT_TRUE(EmbeddingEqual {}(zero(), negativeZero()));
}

TEST_F(EmbeddingNaNEquivalenceTest, listsHoldingAnEmbeddingWithNaNAreEqual) {
    EXPECT_TRUE(listOf(quietNaN()) == listOf(otherQuietNaN()));
    EXPECT_TRUE(listOf(quietNaN()) == listOf(negativeNaN()));
    EXPECT_FALSE(listOf(quietNaN()) == listOf(zero()));
}

TEST_F(EmbeddingNaNEquivalenceTest, mapsHoldingAnEmbeddingWithNaNAreEqual) {
    EXPECT_TRUE(mapOf("e", quietNaN()) == mapOf("e", otherQuietNaN()));
    EXPECT_TRUE(mapOf("e", quietNaN()) == mapOf("e", payloadNaN()));
    EXPECT_FALSE(mapOf("e", quietNaN()) == mapOf("e", zero()));
}

TEST_F(EmbeddingNaNEquivalenceTest, nestedEmbeddingsWithNaNAreEqual) {
    EXPECT_TRUE(listOf(mapOf("e", quietNaN())) == listOf(mapOf("e", negativeNaN())));
    EXPECT_TRUE(mapOf("a", listOf(quietNaN())) == mapOf("a", listOf(payloadNaN())));
}

TEST_F(EmbeddingNaNEquivalenceTest, listElementsHoldingAnEmbeddingWithNaNAreEqual) {
    const ListView lhs = listOf(quietNaN());
    const ListView rhs = listOf(negativeNaN());

    EXPECT_TRUE(lhs.elements()[0] == rhs.elements()[0]);
}

// A list element against a value is Cypher's `=`, as it is for a double element, so a NaN
// there equals nothing
TEST_F(EmbeddingNaNEquivalenceTest, aListElementHoldingNaNIsNotEqualToAnEmbeddingValue) {
    const ListView list = listOf(quietNaN());

    EXPECT_FALSE(list.elements()[0] == quietNaN());
    EXPECT_FALSE(list.elements()[0] == negativeNaN());
}

TEST_F(EmbeddingNaNEquivalenceTest, embeddingHashMapsEveryNaNPayloadToOneHash) {
    const std::hash<Embedding> hasher;

    EXPECT_EQ(hasher(quietNaN()), hasher(negativeNaN()));
    EXPECT_EQ(hasher(quietNaN()), hasher(payloadNaN()));
}

TEST_F(EmbeddingNaNEquivalenceTest, embeddingHashMapsTheTwoZerosToOneHash) {
    const std::hash<Embedding> hasher;

    EXPECT_EQ(hasher(zero()), hasher(negativeZero()));
}

TEST_F(EmbeddingNaNEquivalenceTest, listHashMapsEveryNaNPayloadInAnEmbeddingToOneHash) {
    EXPECT_EQ(hashList(listOf(quietNaN())), hashList(listOf(negativeNaN())));
    EXPECT_EQ(hashList(listOf(quietNaN())), hashList(listOf(payloadNaN())));
}

TEST_F(EmbeddingNaNEquivalenceTest, mapHashMapsEveryNaNPayloadInAnEmbeddingToOneHash) {
    EXPECT_EQ(hashMap(mapOf("e", quietNaN())), hashMap(mapOf("e", negativeNaN())));
    EXPECT_EQ(hashMap(mapOf("e", quietNaN())), hashMap(mapOf("e", payloadNaN())));
}

TEST_F(EmbeddingNaNEquivalenceTest, listHashMapsTheTwoZerosInAnEmbeddingToOneHash) {
    EXPECT_EQ(hashList(listOf(zero())), hashList(listOf(negativeZero())));
    EXPECT_EQ(hashMap(mapOf("e", zero())), hashMap(mapOf("e", negativeZero())));
}
