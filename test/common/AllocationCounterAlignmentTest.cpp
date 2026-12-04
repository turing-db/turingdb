#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <new>

#include "AllocationCounter.h"

using namespace turing::test;

// The aligned operator new an allocation-counting test replaces allocates at any alignment,
// those under the size of a pointer included, and counts each allocation
TEST(AllocationCounterAlignmentTest, allocatesAtEveryAlignment) {
    for (const size_t alignment : {1, 2, 4, 8, 16, 64, 4096}) {
        SCOPED_TRACE(alignment);

        const AllocationCounter allocations;

        void* memory = ::operator new(24, std::align_val_t {alignment}, std::nothrow);
        ASSERT_NE(memory, nullptr);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(memory) % alignment, 0u);
        EXPECT_EQ(allocations.getCount(), 1u);

        ::operator delete(memory, std::align_val_t {alignment});
    }
}

TEST(AllocationCounterAlignmentTest, throwingNewAllocatesUnderAPointersAlignment) {
    void* memory = ::operator new(3, std::align_val_t {2});
    ASSERT_NE(memory, nullptr);

    ::operator delete(memory, std::align_val_t {2});
}
