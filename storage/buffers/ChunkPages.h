#pragma once

#include <stddef.h>

namespace db {

// The system calls of the chunk cache. Darwin's madvise(MADV_DONTNEED) keeps a range's
// pages, so purge() maps fresh zero pages over the range there.
class ChunkPages {
public:
    // Address space for @param bytes, backed by zero pages once touched
    static void* reserve(size_t bytes);

    // Gives back the pages wholly inside a range and keeps its addresses: the next touch of
    // one reads zeros
    static void purge(void* begin, size_t bytes);

    // Lets the kernel take the pages wholly inside a range when it needs memory; until then a
    // page keeps its bytes. The cache never reads a free block, so a block that comes back
    // holding old bytes or zeros is the same to it.
    static void freeLazily(void* begin, size_t bytes);

    static void release(void* begin, size_t bytes);

    static size_t getPageSize();
    static size_t getPhysicalBytes();
};

}
