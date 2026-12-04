#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <vector>

#include "DefaultInitAllocator.h"

using namespace db;

namespace {

using UnwrittenVector = std::vector<uint64_t, DefaultInitAllocator<uint64_t>>;

}

// A vector over the allocator keeps the elements it was given when it grows, among elements
// resize added and nothing wrote
TEST(DefaultInitAllocatorTest, keepsWrittenElementsAcrossGrowth) {
    UnwrittenVector values;

    size_t written = 0;
    for (const size_t size : {16, 100, 5000, 200'000}) {
        values.resize(size);

        for (size_t index = written; index < size; index += 3) {
            values[index] = 7 * index;
        }
        written = size + (3 - size % 3) % 3;
    }

    for (size_t index = 0; index < values.size(); index += 3) {
        ASSERT_EQ(values[index], 7 * index) << index;
    }
}

TEST(DefaultInitAllocatorTest, copiesAnElementItIsGiven) {
    UnwrittenVector values;
    for (uint64_t value = 0; value < 1000; value++) {
        values.push_back(value * value);
    }

    const UnwrittenVector copy = values;

    for (uint64_t value = 0; value < 1000; value++) {
        ASSERT_EQ(copy[value], value * value);
    }
}
