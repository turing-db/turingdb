#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <utility>
#include <vector>

#include "ID.h"
#include "NLDependentBuffer.h"
#include "NLDependentProbeWriter.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

using Pairs = std::vector<std::pair<size_t, size_t>>;

void fillNodes(std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    column.clear();
    for (const uint64_t id : ids) {
        column.push_back(NodeID(id));
    }
}

// A table keyed on one node column that holds, for the keys 7, 3 and 5 in that order, the
// rows {0, 1, 2}, none and {3, 4}
void fillTable(NLDependentBuffer& buffer) {
    NLGroupHashKey key;
    key._keyAppend = NLExecutor::selectKeyAppendFunction(NLChunkKind::NodeID);
    key._packing = NLExecutor::selectKeyPacking(NLChunkKind::NodeID);
    key._shape = NLGroupKeyShape::Fixed;
    buffer.addKey(key);
    buffer.chooseTable();

    ColumnVector<NodeID> column;
    fillNodes({7, 3, 5}, column);
    const Column* keys[] = {&column};
    buffer.enter(std::span<const Column* const> {keys}, column.size());

    fillNodes({7, 7, 7, 5, 5}, column);
    buffer.file(std::span<const Column* const> {keys}, column.size());
    buffer.seal();
}

// Every pair the writer makes for @param slots, written @param chunkSize pairs at a time, and
// the size of each chunk
void collectPairs(NLDependentProbeWriter& writer, const std::vector<uint64_t>& slots, size_t chunkSize, Pairs& pairs, std::vector<size_t>& chunkSizes) {
    std::vector<size_t> probeRows(chunkSize);
    std::vector<size_t> tableRows(chunkSize);

    writer.setSlots(slots);
    while (writer.isValid()) {
        const size_t pairCount = writer.fill(probeRows, tableRows);
        if (pairCount == 0) {
            break;
        }

        chunkSizes.push_back(pairCount);
        for (size_t pair = 0; pair < pairCount; pair++) {
            pairs.emplace_back(probeRows[pair], tableRows[pair]);
        }
    }
}

// The slots of four rows, the keys 7, 3, 5 and 7 again, and their pairs
const std::vector<uint64_t> SLOTS {0, 1, 2, 0};
const Pairs EVERY_PAIR {{0, 0}, {0, 1}, {0, 2}, {2, 3}, {2, 4}, {3, 0}, {3, 1}, {3, 2}};

}

TEST(NLDependentProbeWriterTest, pairsEachRowWithTheRowsOfItsSlotInOrder) {
    NLDependentBuffer buffer;
    fillTable(buffer);

    NLDependentProbeWriter writer(&buffer);
    Pairs pairs;
    std::vector<size_t> chunkSizes;
    collectPairs(writer, SLOTS, 64, pairs, chunkSizes);

    EXPECT_EQ(pairs, EVERY_PAIR);
    EXPECT_EQ(chunkSizes, (std::vector<size_t> {8}));
}

TEST(NLDependentProbeWriterTest, goesOnFromInsideTheRowsOfASlot) {
    NLDependentBuffer buffer;
    fillTable(buffer);

    NLDependentProbeWriter writer(&buffer);

    for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {5}, size_t {7}}) {
        Pairs pairs;
        std::vector<size_t> chunkSizes;
        collectPairs(writer, SLOTS, chunkSize, pairs, chunkSizes);

        EXPECT_EQ(pairs, EVERY_PAIR) << "at " << chunkSize << " pairs a chunk";
        for (size_t chunk = 0; chunk + 1 < chunkSizes.size(); chunk++) {
            EXPECT_EQ(chunkSizes[chunk], chunkSize) << "at " << chunkSize << " pairs a chunk";
        }
    }
}

TEST(NLDependentProbeWriterTest, pairsNoRowWhoseSlotHoldsNone) {
    NLDependentBuffer buffer;
    fillTable(buffer);

    NLDependentProbeWriter writer(&buffer);
    Pairs pairs;
    std::vector<size_t> chunkSizes;
    collectPairs(writer, {1, 1, 1}, 4, pairs, chunkSizes);

    EXPECT_TRUE(pairs.empty());
    EXPECT_FALSE(writer.isValid());
}

TEST(NLDependentProbeWriterTest, startsOverAtEachSetOfSlots) {
    NLDependentBuffer buffer;
    fillTable(buffer);

    NLDependentProbeWriter writer(&buffer);
    std::vector<size_t> probeRows(2);
    std::vector<size_t> tableRows(2);

    const std::vector<uint64_t> first {0};
    writer.setSlots(first);
    ASSERT_EQ(writer.fill(probeRows, tableRows), 2u);

    Pairs pairs;
    std::vector<size_t> chunkSizes;
    collectPairs(writer, {2}, 2, pairs, chunkSizes);

    EXPECT_EQ(pairs, (Pairs {{0, 3}, {0, 4}}));
}
