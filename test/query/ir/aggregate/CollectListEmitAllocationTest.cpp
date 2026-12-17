#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>


#include "NLExecutor.h"
#include "NLProgram.h"

#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t GROUP_COUNT = 100;
constexpr size_t VALUES_PER_GROUP = 3;

}

TEST(CollectListEmitAllocationTest, emitsListsIntoWarmBuffersWithoutAllocating) {
    ColumnVector<int64_t> values;
    NLCollectedGroups valueGroups;
    for (size_t index = 0; index < GROUP_COUNT * VALUES_PER_GROUP; index++) {
        values.push_back(static_cast<int64_t>(index));
        valueGroups.addValue(index % GROUP_COUNT);
    }
    valueGroups.sort(GROUP_COUNT, values.size());

    const NLCollectListEmitFunction emit = NLExecutor::selectCollectListEmit(NLChunkKind::Int64);
    ListBuffer<> listBuffer;
    ColumnVector<ListView> output;

    emit(&values, valueGroups, 0, GROUP_COUNT, listBuffer, &output);
    listBuffer.clear();

    ListBuffer<> freshBuffer;
    const AllocationCounter freshEmit;
    emit(&values, valueGroups, 0, GROUP_COUNT, freshBuffer, &output);
    const size_t freshEmitCount = freshEmit.getCount();

    const AllocationCounter allocations;
    emit(&values, valueGroups, 0, GROUP_COUNT, listBuffer, &output);
    EXPECT_EQ(allocations.getCount(), BUFFERS_KEEP_CHUNKS ? 0 : freshEmitCount);

    ASSERT_EQ(output.size(), GROUP_COUNT);
    for (size_t group = 0; group < GROUP_COUNT; group++) {
        const ListView list = output.getRaw()[group];
        ASSERT_EQ(list.size(), VALUES_PER_GROUP);
        for (size_t index = 0; index < VALUES_PER_GROUP; index++) {
            EXPECT_EQ(list.elements()[index].getAs<int64_t>(), static_cast<int64_t>(index * GROUP_COUNT + group));
        }
    }
}
