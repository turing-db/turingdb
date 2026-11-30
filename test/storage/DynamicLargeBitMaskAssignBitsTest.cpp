#include <gtest/gtest.h>

#include <stdint.h>
#include <array>
#include <random>
#include <vector>

#include "Bitmask.h"

namespace {

using BitMask = DynamicLargeBitMask<uint64_t>;

constexpr size_t BITS_PER_WORD = 64;

constexpr std::array<size_t, 10> BIT_COUNTS {0, 1, 63, 64, 65, 127, 128, 129, 1000, 65537};

enum class Pattern {
    AllSet,
    NoneSet,
    ClearAtWordEdges,
    SetAtWordEdges,
    Alternating,
    Random,
};

constexpr std::array<Pattern, 6> PATTERNS {
    Pattern::AllSet,
    Pattern::NoneSet,
    Pattern::ClearAtWordEdges,
    Pattern::SetAtWordEdges,
    Pattern::Alternating,
    Pattern::Random,
};

void makeReference(Pattern pattern, size_t bitCount, std::vector<bool>& reference) {
    std::mt19937_64 random(bitCount);
    reference.clear();
    for (size_t bit = 0; bit < bitCount; ++bit) {
        const size_t offset = bit % BITS_PER_WORD;
        const bool atWordEdge = offset == 0 || offset == BITS_PER_WORD - 1;

        switch (pattern) {
            case Pattern::AllSet:
                reference.push_back(true);
            break;
            case Pattern::NoneSet:
                reference.push_back(false);
            break;
            case Pattern::ClearAtWordEdges:
                reference.push_back(!atWordEdge);
            break;
            case Pattern::SetAtWordEdges:
                reference.push_back(atWordEdge);
            break;
            case Pattern::Alternating:
                reference.push_back(bit % 2 == 1);
            break;
            case Pattern::Random:
                reference.push_back((random() & 1) != 0);
            break;
        }
    }
}

void buildRowByRow(const std::vector<bool>& reference, BitMask& mask) {
    for (size_t bit = 0; bit < reference.size(); ++bit) {
        mask.set(bit, reference[bit]);
    }
}

void expectSameWords(const BitMask& actual, const BitMask& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    ASSERT_EQ(actual.getWordCount(), expected.getWordCount());
    ASSERT_EQ(actual.byteSize(), expected.byteSize());

    for (size_t word = 0; word < expected.getWordCount(); ++word) {
        ASSERT_EQ(actual.data()[word], expected.data()[word]) << "word " << word;
    }
}

}

TEST(DynamicLargeBitMaskAssignBitsTest, matchesTheRowByRowMask) {
    for (const Pattern pattern : PATTERNS) {
        for (const size_t bitCount : BIT_COUNTS) {
            SCOPED_TRACE(::testing::Message() << "pattern=" << static_cast<int>(pattern) << " bitCount=" << bitCount);

            std::vector<bool> reference;
            makeReference(pattern, bitCount, reference);

            BitMask expected(bitCount);
            buildRowByRow(reference, expected);

            BitMask mask(0);
            mask.assignBits(bitCount, [&reference](size_t bit) {
                return reference[bit];
            });

            expectSameWords(mask, expected);

            const size_t tailBits = bitCount % BITS_PER_WORD;
            if (tailBits != 0) {
                const uint64_t lastWord = mask.data()[mask.getWordCount() - 1];
                EXPECT_EQ(lastWord >> tailBits, 0u);
            }
        }
    }
}

TEST(DynamicLargeBitMaskAssignBitsTest, asksForEveryBitOnceAndNoBitPastTheEnd) {
    for (const size_t bitCount : BIT_COUNTS) {
        SCOPED_TRACE(::testing::Message() << "bitCount=" << bitCount);

        std::vector<size_t> calls(bitCount, 0);
        size_t outOfRangeCalls = 0;

        BitMask mask(0);
        mask.assignBits(bitCount, [&calls, &outOfRangeCalls](size_t bit) {
            if (bit >= calls.size()) {
                outOfRangeCalls++;
                return false;
            }

            calls[bit]++;
            return true;
        });

        EXPECT_EQ(outOfRangeCalls, 0u);
        for (size_t bit = 0; bit < bitCount; ++bit) {
            ASSERT_EQ(calls[bit], 1u) << "bit " << bit;
        }

        EXPECT_EQ(mask.countSet(), bitCount);
    }
}

TEST(DynamicLargeBitMaskAssignBitsTest, replacesWhatTheMaskHeldBefore) {
    BitMask mask(200);
    mask.fill(0, 200, true);

    mask.assignBits(70, [](size_t bit) {
        return bit == 0 || bit == 69;
    });

    ASSERT_EQ(mask.size(), 70u);
    ASSERT_EQ(mask.getWordCount(), 2u);
    EXPECT_EQ(mask.data()[0], uint64_t {1});
    EXPECT_EQ(mask.data()[1], uint64_t {1} << 5);
    EXPECT_EQ(mask.countSet(), 2u);

    mask.assignBits(0, [](size_t bit) {
        return true;
    });

    EXPECT_EQ(mask.size(), 0u);
    EXPECT_TRUE(mask.empty());
}

TEST(DynamicLargeBitMaskAssignBitsTest, growsAnEmptyMaskThenPushesBackAfterIt) {
    BitMask mask(0);
    mask.assignBits(65, [](size_t bit) {
        return bit != 64;
    });

    mask.push_back(true);

    std::vector<bool> reference(66, true);
    reference[64] = false;

    BitMask expected(66);
    buildRowByRow(reference, expected);
    expectSameWords(mask, expected);
}
