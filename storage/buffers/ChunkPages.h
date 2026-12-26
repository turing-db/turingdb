#pragma once

#include <stddef.h>

namespace db {

// The system calls of the chunk cache. Darwin's madvise(MADV_DONTNEED) keeps a range's
// pages, so purge() maps fresh zero pages over the range there.
class ChunkPages {
public:
    // Address space for @param bytes, backed by zero pages once touched
    static void* reserve(size_t bytes);

    // Address space for @param bytes at a multiple of @param alignment, a multiple of the page
    static void* reserveAligned(size_t bytes, size_t alignment);

    // Gives back the pages wholly inside a range and keeps its addresses: the next touch of
    // one reads zeros
    static void purge(void* begin, size_t bytes);

    // Lets the kernel take the pages wholly inside a range when it needs memory; until then a
    // page keeps its bytes, and the cache never reads a free block, so old bytes or zeros are
    // the same to it. False where the kernel refuses, as Linux before 4.5 does: the range is
    // as it was.
    static bool freeLazily(void* begin, size_t bytes);

    static void release(void* begin, size_t bytes);

    static size_t getPageSize();
    static size_t getPhysicalBytes();
};

}
