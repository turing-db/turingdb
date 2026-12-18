#include "AllocationCounter.h"

#include <stdlib.h>

#include <algorithm>
#include <new>

#include "buffers/ChunkCache.h"

using namespace db;
using namespace turing::test;

namespace {

thread_local size_t allocationCount = 0;
thread_local size_t largeAllocationCount = 0;

void countLarge(size_t size) {
    if (size >= ChunkCache::MIN_BLOCK_BYTES) {
        largeAllocationCount++;
    }
}

void* tryAllocate(size_t size) {
    allocationCount++;

    return malloc(size == 0 ? 1 : size);
}

// posix_memalign takes no alignment under the size of a pointer
void* tryAllocateAligned(size_t size, std::align_val_t alignment) {
    allocationCount++;

    const size_t memoryAlignment = std::max(static_cast<size_t>(alignment), sizeof(void*));

    void* memory = nullptr;
    if (posix_memalign(&memory, memoryAlignment, size == 0 ? 1 : size) != 0) {
        return nullptr;
    }

    return memory;
}

void* allocate(size_t size) {
    countLarge(size);

    void* memory = tryAllocate(size);
    if (!memory) {
        throw std::bad_alloc();
    }

    return memory;
}

void* allocateAligned(size_t size, std::align_val_t alignment) {
    countLarge(size);

    void* memory = tryAllocateAligned(size, alignment);
    if (!memory) {
        throw std::bad_alloc();
    }

    return memory;
}

}

AllocationCounter::AllocationCounter()
    : _start(allocationCount + ChunkCache::getThreadBlockCount()),
    _largeStart(largeAllocationCount)
{
}

AllocationCounter::~AllocationCounter() {
}

size_t AllocationCounter::getCount() const {
    return allocationCount + ChunkCache::getThreadBlockCount() - _start;
}

size_t AllocationCounter::getLargeCount() const {
    return largeAllocationCount - _largeStart;
}

void* operator new(size_t size) {
    return allocate(size);
}

void* operator new[](size_t size) {
    return allocate(size);
}

void* operator new(size_t size, const std::nothrow_t&) noexcept {
    return tryAllocate(size);
}

void* operator new[](size_t size, const std::nothrow_t&) noexcept {
    return tryAllocate(size);
}

void* operator new(size_t size, std::align_val_t alignment) {
    return allocateAligned(size, alignment);
}

void* operator new[](size_t size, std::align_val_t alignment) {
    return allocateAligned(size, alignment);
}

void* operator new(size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return tryAllocateAligned(size, alignment);
}

void* operator new[](size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return tryAllocateAligned(size, alignment);
}

void operator delete(void* memory) noexcept {
    free(memory);
}

void operator delete[](void* memory) noexcept {
    free(memory);
}

void operator delete(void* memory, size_t size) noexcept {
    free(memory);
}

void operator delete[](void* memory, size_t size) noexcept {
    free(memory);
}

void operator delete(void* memory, const std::nothrow_t&) noexcept {
    free(memory);
}

void operator delete[](void* memory, const std::nothrow_t&) noexcept {
    free(memory);
}

void operator delete(void* memory, std::align_val_t alignment) noexcept {
    free(memory);
}

void operator delete[](void* memory, std::align_val_t alignment) noexcept {
    free(memory);
}

void operator delete(void* memory, size_t size, std::align_val_t alignment) noexcept {
    free(memory);
}

void operator delete[](void* memory, size_t size, std::align_val_t alignment) noexcept {
    free(memory);
}

void operator delete(void* memory, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    free(memory);
}

void operator delete[](void* memory, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    free(memory);
}
