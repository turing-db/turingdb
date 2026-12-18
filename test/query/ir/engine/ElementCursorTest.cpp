#include <gtest/gtest.h>

#include <stddef.h>
#include <utility>
#include <vector>

#include "columns/ColumnVector.h"

#include "NLElementCursor.h"

using namespace db;

namespace {

using Pairs = std::vector<std::pair<size_t, size_t>>;

size_t countAt(const Column* source, size_t row) {
    return static_cast<const ColumnVector<size_t>*>(source)->getRaw()[row];
}

void expectedPairs(const std::vector<size_t>& counts, Pairs& pairs) {
    for (size_t row = 0; row < counts.size(); row++) {
        for (size_t position = 0; position < counts[row]; position++) {
            pairs.emplace_back(row, position);
        }
    }
}

void walk(const std::vector<size_t>& counts, size_t chunkSize, bool withPositions, ChunkVector<size_t>& rows, ChunkVector<size_t>& positions, Pairs& pairs) {
    ColumnVector<size_t> source;
    source.getRaw().assign(counts.begin(), counts.end());

    NLElementCursor cursor(&source, &countAt);

    while (!cursor.exhausted()) {
        cursor.fillChunk(chunkSize, rows, withPositions ? &positions : nullptr);

        ASSERT_FALSE(rows.empty());
        ASSERT_LE(rows.size(), chunkSize);

        const bool tookAllItCould = rows.size() == chunkSize || cursor.exhausted();
        ASSERT_TRUE(tookAllItCould);

        if (withPositions) {
            ASSERT_EQ(positions.size(), rows.size());
        }

        for (size_t index = 0; index < rows.size(); index++) {
            pairs.emplace_back(rows[index], withPositions ? positions[index] : 0);
        }
    }
}

}

class ElementCursorTest : public ::testing::Test {
protected:
    const std::vector<size_t> _counts {0, 3, 0, 0, 1, 70000, 2, 0, 5, 0};
    const std::vector<size_t> _chunkSizes {1, 2, 3, 7, 64, 4096, 65536, 100000};
};

TEST_F(ElementCursorTest, takesEveryPairInRowOrderAtEveryChunkSize) {
    Pairs expected;
    expectedPairs(_counts, expected);

    for (const size_t chunkSize : _chunkSizes) {
        ChunkVector<size_t> rows;
        ChunkVector<size_t> positions;
        Pairs pairs;
        walk(_counts, chunkSize, true, rows, positions, pairs);

        EXPECT_EQ(pairs, expected) << "chunk size " << chunkSize;
    }
}

TEST_F(ElementCursorTest, takesTheRowsAloneWhereNothingReadsThePositions) {
    Pairs expected;
    expectedPairs(_counts, expected);
    for (std::pair<size_t, size_t>& pair : expected) {
        pair.second = 0;
    }

    for (const size_t chunkSize : _chunkSizes) {
        ChunkVector<size_t> rows;
        ChunkVector<size_t> positions;
        Pairs pairs;
        walk(_counts, chunkSize, false, rows, positions, pairs);

        EXPECT_EQ(pairs, expected) << "chunk size " << chunkSize;
        EXPECT_TRUE(positions.empty());
    }
}

// A loop keeps one pair of buffers for every walk it runs: a walk after a longer one reads
// none of what the longer one left
TEST_F(ElementCursorTest, aWalkReadsNothingAnEarlierOneLeftInTheBuffers) {
    const std::vector<std::vector<size_t>> walks {{70000}, {2, 0, 1}, {0, 0}, {40000, 3}, {1}};

    ChunkVector<size_t> rows;
    ChunkVector<size_t> positions;

    for (const size_t chunkSize : {size_t {5}, size_t {65536}}) {
        for (const std::vector<size_t>& counts : walks) {
            Pairs expected;
            expectedPairs(counts, expected);

            Pairs pairs;
            walk(counts, chunkSize, true, rows, positions, pairs);

            EXPECT_EQ(pairs, expected) << "chunk size " << chunkSize;
        }
    }
}

TEST_F(ElementCursorTest, aSourceOfEmptyCellsIsExhaustedAtOnce) {
    ColumnVector<size_t> source;
    source.getRaw() = {0, 0, 0};

    const NLElementCursor cursor(&source, &countAt);
    EXPECT_TRUE(cursor.exhausted());
}

// A list predicate skips the rest of a row once its answer is known
TEST_F(ElementCursorTest, skipRowDropsWhatIsLeftOfTheOpenRow) {
    ColumnVector<size_t> source;
    source.getRaw() = {4, 0, 3, 2};

    NLElementCursor cursor(&source, &countAt);

    ChunkVector<size_t> rows;
    ChunkVector<size_t> positions;

    cursor.fillChunk(2, rows, &positions);
    EXPECT_EQ(rows, (ChunkVector<size_t> {0, 0}));
    EXPECT_EQ(positions, (ChunkVector<size_t> {0, 1}));
    EXPECT_EQ(cursor.getRow(), 0u);

    cursor.skipRow();
    EXPECT_EQ(cursor.getRow(), 2u);

    cursor.fillChunk(4, rows, &positions);
    EXPECT_EQ(rows, (ChunkVector<size_t> {2, 2, 2, 3}));
    EXPECT_EQ(positions, (ChunkVector<size_t> {0, 1, 2, 0}));

    cursor.fillChunk(4, rows, &positions);
    EXPECT_EQ(rows, (ChunkVector<size_t> {3}));
    EXPECT_EQ(positions, (ChunkVector<size_t> {1}));
    EXPECT_TRUE(cursor.exhausted());
}
