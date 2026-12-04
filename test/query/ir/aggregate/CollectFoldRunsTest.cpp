#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLValueStore.h"

#include "ID.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"

using namespace db;

namespace {

constexpr size_t GROUP_COUNT = 3;
constexpr size_t ROW_COUNT = 70;

const std::vector<std::set<size_t>> NULL_SHAPES {
    {},
    {0},
    {ROW_COUNT - 1},
    {0, 1, 2, 30, 31, 63, 64, ROW_COUNT - 1},
    {5, 7, 9, 11},
};

void groupsOfRows(std::vector<size_t>& groups) {
    groups.resize(ROW_COUNT);
    for (size_t row = 0; row < ROW_COUNT; row++) {
        groups[row] = row % GROUP_COUNT;
    }
}

void valuesOfGroups(NLCollectedGroups& valueGroups, size_t valueCount, std::vector<std::vector<size_t>>& positions) {
    valueGroups.sort(GROUP_COUNT, valueCount);

    positions.assign(GROUP_COUNT, {});
    for (size_t group = 0; group < GROUP_COUNT; group++) {
        for (size_t index = 0; index < valueGroups.getValueCount(group); index++) {
            positions[group].push_back(valueGroups.getPosition(group, index));
        }
    }
}

void expectedPositionsOf(const std::vector<size_t>& keptRows, std::vector<std::vector<size_t>>& positions) {
    positions.assign(GROUP_COUNT, {});
    for (size_t position = 0; position < keptRows.size(); position++) {
        positions[keptRows[position] % GROUP_COUNT].push_back(position);
    }
}

}

TEST(CollectFoldRunsTest, collectsTheStringsOfPresentRowsIntoTheStore) {
    const NLCollectFoldFunction fold = NLExecutor::selectCollectFold(NLChunkKind::String);
    std::vector<size_t> groups;
    groupsOfRows(groups);

    for (const std::set<size_t>& nullRows : NULL_SHAPES) {
        std::vector<std::string> texts;
        ColumnOptVector<std::string_view> input;
        for (size_t row = 0; row < ROW_COUNT; row++) {
            texts.push_back("a value longer than any small-string buffer, row " + std::to_string(row));
        }
        for (size_t row = 0; row < ROW_COUNT; row++) {
            if (nullRows.contains(row)) {
                input.pushNull();
            } else {
                input.push_back(texts[row]);
            }
        }

        ColumnVector<std::string_view> collected;
        NLCollectedGroups valueGroups;
        NLValueStore store;

        fold(&collected, &input, groups, valueGroups, nullptr, store);

        for (std::string& text : texts) {
            text.assign(text.size(), '#');
        }

        std::vector<size_t> keptRows;
        for (size_t row = 0; row < ROW_COUNT; row++) {
            if (!nullRows.contains(row)) {
                keptRows.push_back(row);
            }
        }

        ASSERT_EQ(collected.size(), keptRows.size());
        for (size_t position = 0; position < keptRows.size(); position++) {
            EXPECT_EQ(collected.getRaw()[position], "a value longer than any small-string buffer, row " + std::to_string(keptRows[position]));
        }

        std::vector<std::vector<size_t>> positions;
        valuesOfGroups(valueGroups, collected.size(), positions);
        std::vector<std::vector<size_t>> expectedPositions;
        expectedPositionsOf(keptRows, expectedPositions);
        EXPECT_EQ(positions, expectedPositions);
    }
}

TEST(CollectFoldRunsTest, collectsEveryListOfAChunkIntoTheStore) {
    NLCollectFoldFunction fold = nullptr;
    NLCollectListEmitFunction listEmit = nullptr;
    NLExecutor::selectCollectContainerHandlers<ListView>(false, fold, listEmit);

    std::vector<size_t> groups;
    groupsOfRows(groups);

    ListBuffer<> source;
    ColumnVector<ListView> input;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        const std::vector<ListBuffer<>::ListItemVariant> elements {static_cast<int64_t>(row), static_cast<int64_t>(row * 2)};
        input.push_back(source.insert(elements));
    }

    ColumnVector<ListView> collected;
    NLCollectedGroups valueGroups;
    NLValueStore store;

    fold(&collected, &input, groups, valueGroups, nullptr, store);

    source.clear();
    const std::vector<ListBuffer<>::ListItemVariant> filler(4 * ROW_COUNT, ListBuffer<>::ListItemVariant {int64_t {-1}});
    source.insert(filler);

    ASSERT_EQ(collected.size(), ROW_COUNT);
    for (size_t row = 0; row < ROW_COUNT; row++) {
        const ListView list = collected.getRaw()[row];
        ASSERT_EQ(list.size(), 2u);
        EXPECT_EQ(list.elements()[0].getAs<int64_t>(), static_cast<int64_t>(row));
        EXPECT_EQ(list.elements()[1].getAs<int64_t>(), static_cast<int64_t>(row * 2));
    }

    std::vector<size_t> keptRows(ROW_COUNT);
    for (size_t row = 0; row < ROW_COUNT; row++) {
        keptRows[row] = row;
    }

    std::vector<std::vector<size_t>> positions;
    valuesOfGroups(valueGroups, collected.size(), positions);
    std::vector<std::vector<size_t>> expectedPositions;
    expectedPositionsOf(keptRows, expectedPositions);
    EXPECT_EQ(positions, expectedPositions);
}

TEST(CollectFoldRunsTest, collectsTheValidIDsOfAChunk) {
    NLCollectFoldFunction fold = nullptr;
    NLCollectListEmitFunction listEmit = nullptr;
    NLExecutor::selectCollectEntityHandlers(NLChunkKind::NodeID, false, fold, listEmit);

    std::vector<size_t> groups;
    groupsOfRows(groups);

    for (const std::set<size_t>& nullRows : NULL_SHAPES) {
        ColumnVector<NodeID> input;
        std::vector<size_t> keptRows;
        for (size_t row = 0; row < ROW_COUNT; row++) {
            if (nullRows.contains(row)) {
                input.push_back(NodeID());
            } else {
                input.push_back(NodeID(row + 100));
                keptRows.push_back(row);
            }
        }

        ColumnVector<NodeID> collected;
        NLCollectedGroups valueGroups;
        NLValueStore store;

        fold(&collected, &input, groups, valueGroups, nullptr, store);

        ASSERT_EQ(collected.size(), keptRows.size());
        for (size_t position = 0; position < keptRows.size(); position++) {
            EXPECT_EQ(collected.getRaw()[position], NodeID(keptRows[position] + 100));
        }

        std::vector<std::vector<size_t>> positions;
        valuesOfGroups(valueGroups, collected.size(), positions);
        std::vector<std::vector<size_t>> expectedPositions;
        expectedPositionsOf(keptRows, expectedPositions);
        EXPECT_EQ(positions, expectedPositions);
    }
}

TEST(CollectFoldRunsTest, growsTheIDBufferGeometricallyOverChunksWithANullEntity) {
    NLCollectFoldFunction fold = nullptr;
    NLCollectListEmitFunction listEmit = nullptr;
    NLExecutor::selectCollectEntityHandlers(NLChunkKind::NodeID, false, fold, listEmit);

    std::vector<size_t> groups;
    groupsOfRows(groups);

    ColumnVector<NodeID> input;
    for (size_t row = 0; row < ROW_COUNT; row++) {
        input.push_back(row == 1 ? NodeID() : NodeID(row));
    }

    ColumnVector<NodeID> collected;
    NLCollectedGroups valueGroups;
    NLValueStore store;

    constexpr size_t CHUNK_COUNT = 1000;
    size_t reallocations = 0;
    for (size_t chunk = 0; chunk < CHUNK_COUNT; chunk++) {
        const size_t capacity = collected.getRaw().capacity();
        fold(&collected, &input, groups, valueGroups, nullptr, store);
        if (collected.getRaw().capacity() != capacity) {
            reallocations++;
        }
    }

    EXPECT_EQ(collected.size(), CHUNK_COUNT * (ROW_COUNT - 1));
    EXPECT_LE(reallocations, 32u);
}
