#pragma once

#include <stddef.h>

#include "ChunkCache.h"

namespace db {

// Hands std::vector its blocks from the chunk cache
template <typename T>
class ChunkAllocator {
public:
    using value_type = T;

    static_assert(alignof(T) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__,
                  "ChunkCache aligns a block under 64 KiB as operator new does");

    ChunkAllocator() {}

    template <typename U>
    ChunkAllocator(const ChunkAllocator<U>&) {}

    T* allocate(size_t count) { return static_cast<T*>(ChunkCache::allocate(count * sizeof(T))); }
    void deallocate(T* values, size_t count) { ChunkCache::deallocate(values, count * sizeof(T)); }

    template <typename U>
    bool operator==(const ChunkAllocator<U>&) const { return true; }
};

}
