#include "ChunkPages.h"

#include <stdint.h>
#include <sys/mman.h>
#include <unistd.h>

#include <new>

#include "BioAssert.h"

using namespace db;

namespace {

#if defined(MAP_NORESERVE)
constexpr int RESERVE_FLAGS = MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE;
#else
constexpr int RESERVE_FLAGS = MAP_PRIVATE | MAP_ANONYMOUS;
#endif

// The cache carves ranges at multiples of a page or of 32 KiB, the smaller, so under pages of
// 64 KiB a range may start or end inside a page another range shares: only the pages wholly
// inside it are its own
bool findWholePages(void* begin, size_t bytes, void*& pages, size_t& pageBytes) {
    static const size_t pageSize = ChunkPages::getPageSize();
    const uintptr_t start = reinterpret_cast<uintptr_t>(begin);
    const uintptr_t firstPage = (start + pageSize - 1) & ~(pageSize - 1);
    const uintptr_t endPage = (start + bytes) & ~(pageSize - 1);
    if (firstPage >= endPage) {
        return false;
    }

    pages = reinterpret_cast<void*>(firstPage);
    pageBytes = endPage - firstPage;

    return true;
}

}

void* ChunkPages::reserve(size_t bytes) {
    void* const begin = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, RESERVE_FLAGS, -1, 0);
    if (begin == MAP_FAILED) {
        throw std::bad_alloc();
    }

    return begin;
}

void* ChunkPages::reserveAligned(size_t bytes, size_t alignment) {
    char* const range = static_cast<char*>(reserve(bytes + alignment));
    const uintptr_t start = reinterpret_cast<uintptr_t>(range);
    char* const aligned = reinterpret_cast<char*>((start + alignment - 1) & ~(alignment - 1));
    const size_t headBytes = static_cast<size_t>(aligned - range);
    const size_t tailBytes = alignment - headBytes;

    if (headBytes != 0) {
        release(range, headBytes);
    }

    if (tailBytes != 0) {
        release(aligned + bytes, tailBytes);
    }

    return aligned;
}

void ChunkPages::purge(void* begin, size_t bytes) {
    void* pages = nullptr;
    size_t pageBytes = 0;
    if (!findWholePages(begin, bytes, pages, pageBytes)) {
        return;
    }

#if defined(__APPLE__)
    void* const replaced = mmap(pages, pageBytes, PROT_READ | PROT_WRITE, RESERVE_FLAGS | MAP_FIXED, -1, 0);
    bioassert(replaced == pages, "ChunkPages::purge: the range could not be mapped again");
#else
    const int status = madvise(pages, pageBytes, MADV_DONTNEED);
    bioassert(status == 0, "ChunkPages::purge: madvise failed");
#endif
}

bool ChunkPages::freeLazily(void* begin, size_t bytes) {
    void* pages = nullptr;
    size_t pageBytes = 0;
    if (!findWholePages(begin, bytes, pages, pageBytes)) {
        return true;
    }

    return madvise(pages, pageBytes, MADV_FREE) == 0;
}

void ChunkPages::release(void* begin, size_t bytes) {
    const int status = munmap(begin, bytes);
    bioassert(status == 0, "ChunkPages::release: munmap failed");
}

size_t ChunkPages::getPageSize() {
    return static_cast<size_t>(sysconf(_SC_PAGESIZE));
}

size_t ChunkPages::getPhysicalBytes() {
    return static_cast<size_t>(sysconf(_SC_PHYS_PAGES)) * getPageSize();
}
