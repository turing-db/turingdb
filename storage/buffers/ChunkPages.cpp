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

}

void* ChunkPages::reserve(size_t bytes) {
    void* const begin = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, RESERVE_FLAGS, -1, 0);
    if (begin == MAP_FAILED) {
        throw std::bad_alloc();
    }

    return begin;
}

void ChunkPages::purge(void* begin, size_t bytes) {
    // Blocks are carved at multiples of 32 KiB, so under pages of 64 KiB a block may start or
    // end inside a page another block shares: only the pages wholly inside the range go
    static const size_t pageSize = getPageSize();
    const uintptr_t start = reinterpret_cast<uintptr_t>(begin);
    const uintptr_t firstPage = (start + pageSize - 1) & ~(pageSize - 1);
    const uintptr_t endPage = (start + bytes) & ~(pageSize - 1);
    if (firstPage >= endPage) {
        return;
    }

    void* const pages = reinterpret_cast<void*>(firstPage);
    const size_t pageBytes = endPage - firstPage;

#if defined(__APPLE__)
    void* const replaced = mmap(pages, pageBytes, PROT_READ | PROT_WRITE, RESERVE_FLAGS | MAP_FIXED, -1, 0);
    bioassert(replaced == pages, "ChunkPages::purge: the range could not be mapped again");
#else
    const int status = madvise(pages, pageBytes, MADV_DONTNEED);
    bioassert(status == 0, "ChunkPages::purge: madvise failed");
#endif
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
