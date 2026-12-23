#pragma once

#include <stddef.h>

namespace turing::test {

// The allocations the calling thread made through operator new or the chunk cache since the
// counter was made. Only a test added with add_allocation_counting_test replaces operator new
// to count them.
class AllocationCounter {
public:
    AllocationCounter();
    ~AllocationCounter();

    size_t getCount() const;

    // The blocks of the chunk cache's smallest size or more that reached the throwing operator new.
    // LLVM allocates its buffers through the nothrow one, so a compile does not count here.
    size_t getLargeCount() const;

private:
    size_t _start {0};
    size_t _largeStart {0};
};

}
