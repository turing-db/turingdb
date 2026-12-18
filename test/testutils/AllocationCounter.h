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

private:
    size_t _start {0};
};

}
