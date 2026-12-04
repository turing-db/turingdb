#include <gtest/gtest.h>

#include <stdint.h>

#include <vector>

#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapContainer.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

TEST(ContainerFirstUseTest, aListBufferAllocatesNothingBeforeItsFirstList) {
    const AllocationCounter allocations;
    const ListBuffer<> lists;

    EXPECT_EQ(allocations.getCount(), 0u);
}

TEST(ContainerFirstUseTest, aMapBufferAllocatesNothingBeforeItsFirstMap) {
    const AllocationCounter allocations;
    const MapBuffer<> maps;

    EXPECT_EQ(allocations.getCount(), 0u);
}

TEST(ContainerFirstUseTest, aListContainerAllocatesNothingBeforeItsFirstList) {
    const AllocationCounter allocations;
    const ListContainer lists;

    EXPECT_EQ(allocations.getCount(), 0u);
}

TEST(ContainerFirstUseTest, aMapContainerAllocatesNothingBeforeItsFirstMap) {
    const AllocationCounter allocations;
    const MapContainer maps;

    EXPECT_EQ(allocations.getCount(), 0u);
}

// The list buffer, its first chunk of cells and of views, and the vector of the values it holds
TEST(ContainerFirstUseTest, aListOfIntegersTakesNoBufferForText) {
    ListBuffer<> source;
    const std::vector<ListBuffer<>::ListItemVariant> elements {int64_t {1}, int64_t {2}, int64_t {3}};
    const ListView list = source.insert(elements);

    const AllocationCounter allocations;
    ListContainer lists;
    lists.alloc(list);

    EXPECT_EQ(allocations.getCount(), 4u);
}
