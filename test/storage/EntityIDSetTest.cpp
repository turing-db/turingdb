#include <gtest/gtest.h>

#include <stdint.h>
#include <algorithm>
#include <bit>
#include <random>
#include <unordered_set>
#include <vector>

#include "EntityIDSet.h"
#include "ID.h"
#include "buffers/ChunkVector.h"

using namespace db;

namespace {

constexpr uint64_t BEYOND_BITMAP = EntityIDSet::MAX_BITMAP_IDS;

}

TEST(EntityIDSetTest, insertsEachIDOnce) {
    EntityIDSet set;

    EXPECT_FALSE(set.contains(0));
    EXPECT_TRUE(set.insert(0));
    EXPECT_FALSE(set.insert(0));
    EXPECT_TRUE(set.contains(0));

    EXPECT_TRUE(set.insert(63));
    EXPECT_TRUE(set.insert(64));
    EXPECT_TRUE(set.insert(2978201));
    EXPECT_FALSE(set.insert(63));
    EXPECT_FALSE(set.insert(64));
    EXPECT_FALSE(set.insert(2978201));

    EXPECT_FALSE(set.contains(1));
    EXPECT_FALSE(set.contains(65));
    EXPECT_FALSE(set.contains(2978200));
    EXPECT_FALSE(set.contains(2978202));
}

TEST(EntityIDSetTest, holdsTheIDsPastTheBitmapBesideIt) {
    EntityIDSet set;

    EXPECT_TRUE(set.insert(BEYOND_BITMAP));
    EXPECT_TRUE(set.insert(BEYOND_BITMAP + 1));
    EXPECT_TRUE(set.insert(uint64_t {1} << 40));
    EXPECT_TRUE(set.insert(UINT64_MAX));
    EXPECT_TRUE(set.insert(7));

    EXPECT_FALSE(set.insert(BEYOND_BITMAP));
    EXPECT_FALSE(set.insert(UINT64_MAX));
    EXPECT_TRUE(set.contains(uint64_t {1} << 40));
    EXPECT_TRUE(set.contains(7));
    EXPECT_FALSE(set.contains(BEYOND_BITMAP + 2));
    EXPECT_FALSE(set.contains(BEYOND_BITMAP - 1));

    for (uint64_t id = BEYOND_BITMAP + 2; id < BEYOND_BITMAP + 5000; id++) {
        EXPECT_TRUE(set.insert(id));
    }

    for (uint64_t id = BEYOND_BITMAP; id < BEYOND_BITMAP + 5000; id++) {
        EXPECT_FALSE(set.insert(id));
    }
}

TEST(EntityIDSetTest, clearForgetsEveryID) {
    EntityIDSet set;

    for (size_t round = 0; round < 3; round++) {
        EXPECT_TRUE(set.insert(5));
        EXPECT_TRUE(set.insert(100000));
        EXPECT_TRUE(set.insert(BEYOND_BITMAP + 3));
        EXPECT_FALSE(set.insert(5));

        set.clear();

        EXPECT_FALSE(set.contains(5));
        EXPECT_FALSE(set.contains(100000));
        EXPECT_FALSE(set.contains(BEYOND_BITMAP + 3));
    }
}

TEST(EntityIDSetTest, insertsTheRowsOfAnIDColumnInOrder) {
    EntityIDSet set;
    ChunkVector<size_t> newRows;

    const std::vector<NodeID> nodes {4, 9, 4, 4, 1, 9, 70000, 1};
    set.insertRows(std::span<const NodeID>(nodes), 10, newRows);
    EXPECT_EQ(std::vector<size_t>(newRows.begin(), newRows.end()), (std::vector<size_t> {10, 11, 14, 16}));

    newRows.clear();
    const std::vector<NodeID> moreNodes {1, 2, 70000, 2, 3};
    set.insertRows(std::span<const NodeID>(moreNodes), 0, newRows);
    EXPECT_EQ(std::vector<size_t>(newRows.begin(), newRows.end()), (std::vector<size_t> {1, 4}));

    EntityIDSet edgeSet;
    newRows.clear();
    const std::vector<EdgeID> edges {EdgeID(BEYOND_BITMAP), EdgeID(3), EdgeID(BEYOND_BITMAP), EdgeID(3), EdgeID(0)};
    edgeSet.insertRows(std::span<const EdgeID>(edges), 0, newRows);
    EXPECT_EQ(std::vector<size_t>(newRows.begin(), newRows.end()), (std::vector<size_t> {0, 1, 4}));
}

// Random IDs below and past the bitmap, the set cleared now and then, against a hash set
TEST(EntityIDSetTest, agreesWithAHashSet) {
    std::mt19937_64 random(511);
    std::uniform_int_distribution<uint64_t> smallIDs(0, 3000);
    std::uniform_int_distribution<uint64_t> largeIDs(0, 3000000);
    std::uniform_int_distribution<uint64_t> spilledIDs(BEYOND_BITMAP, BEYOND_BITMAP + 3000);

    EntityIDSet set;
    std::unordered_set<uint64_t> reference;
    uint64_t insertedCount = 0;

    for (size_t step = 0; step < 200000; step++) {
        const uint64_t pick = random() % 100;

        if (pick == 0) {
            set.clear();
            reference.clear();
            continue;
        }

        const uint64_t id = pick < 50 ? smallIDs(random) : pick < 90 ? largeIDs(random) : spilledIDs(random);

        if (pick % 7 == 0) {
            ASSERT_EQ(set.contains(id), reference.contains(id)) << "id " << id << " at step " << step;
        } else {
            const bool inserted = set.insert(id);
            ASSERT_EQ(inserted, reference.insert(id).second) << "id " << id << " at step " << step;

            if (inserted) {
                insertedCount++;
            }
        }

        ASSERT_LE(set.getBitmapSize(), std::max(EntityIDSet::MIN_BITMAP_BUDGET, insertedCount * 64)) << "at step " << step;
    }
}

TEST(EntityIDSetTest, takesAFewIDsBelowTheBudgetFloorIntoTheBitmap) {
    EntityIDSet set;

    EXPECT_TRUE(set.insert(2978201));
    EXPECT_TRUE(set.insert(EntityIDSet::MIN_BITMAP_BUDGET - 1));
    EXPECT_TRUE(set.insert(5));

    EXPECT_EQ(set.getBitmapSize(), EntityIDSet::MIN_BITMAP_BUDGET);
}

TEST(EntityIDSetTest, holdsAFewHighIDsWithoutABitmapOverThem) {
    EntityIDSet set;

    for (uint64_t id = 499999000; id < 500000000; id += 100) {
        EXPECT_TRUE(set.insert(id));
    }

    for (uint64_t id = 499999000; id < 500000000; id += 100) {
        EXPECT_FALSE(set.insert(id));
        EXPECT_FALSE(set.contains(id + 1));
    }

    EXPECT_EQ(set.getBitmapSize(), 0);
}

TEST(EntityIDSetTest, movesTheSpilledIDsTheBitmapGrowsOverIntoIt) {
    constexpr uint64_t SPILLED_ID = EntityIDSet::MIN_BITMAP_BUDGET + 1000;
    constexpr uint64_t ID_COUNT = 2 * EntityIDSet::MIN_BITMAP_BUDGET / 64;

    EntityIDSet set;

    EXPECT_TRUE(set.insert(SPILLED_ID));
    EXPECT_EQ(set.getBitmapSize(), 0);

    for (uint64_t id = 0; id < ID_COUNT; id++) {
        ASSERT_TRUE(set.insert(id));
    }
    EXPECT_LT(set.getBitmapSize(), SPILLED_ID);

    EXPECT_TRUE(set.insert(SPILLED_ID + 4000));
    EXPECT_GT(set.getBitmapSize(), SPILLED_ID + 4000);

    EXPECT_FALSE(set.insert(SPILLED_ID));
    EXPECT_TRUE(set.contains(SPILLED_ID));
    EXPECT_FALSE(set.contains(SPILLED_ID - 1));
}

// Each growth scans the spilled IDs, so the bitmap at least doubles when it grows, or stops at
// its budget, a power of two
TEST(EntityIDSetTest, atLeastDoublesTheBitmapEachTimeItGrows) {
    std::mt19937_64 random(511);
    std::uniform_int_distribution<uint64_t> lowIDs(0, EntityIDSet::MIN_BITMAP_BUDGET - 1);
    std::uniform_int_distribution<uint64_t> highIDs(EntityIDSet::MIN_BITMAP_BUDGET, EntityIDSet::MAX_BITMAP_IDS - 1);

    EntityIDSet set;
    size_t bitmapSize = 0;
    uint64_t insertedCount = 0;

    for (size_t step = 0; step < 3000000; step++) {
        const uint64_t id = step % 20 == 0 ? highIDs(random) : lowIDs(random);

        if (set.insert(id)) {
            insertedCount++;
        }

        const size_t grown = set.getBitmapSize();
        ASSERT_LE(grown, std::max(EntityIDSet::MIN_BITMAP_BUDGET, insertedCount * 64)) << "at step " << step;

        if (grown != bitmapSize) {
            const bool doubled = grown >= 2 * bitmapSize || std::has_single_bit(grown);
            ASSERT_TRUE(doubled) << "from " << bitmapSize << " to " << grown << " at step " << step;
            bitmapSize = grown;
        }
    }

    EXPECT_GT(bitmapSize, EntityIDSet::MIN_BITMAP_BUDGET);
}
