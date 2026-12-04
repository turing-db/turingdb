#pragma once

#include <stddef.h>

#include <algorithm>

#include "BufferChunk.h"

namespace db {

// A linked list of chunks that never move, so a pointer into one stays valid until clear().
// The first reservation allocates N elements, each next chunk twice the last up to 1 MiB, or
// one reservation. clear() keeps every chunk but those past 1 MiB, and the next fills reuse them.
template <typename T, size_t N = 4096>
class RawBuffer {
public:
    RawBuffer();
    ~RawBuffer();

    RawBuffer(const RawBuffer&) = delete;
    RawBuffer(RawBuffer&&) = delete;
    RawBuffer& operator=(const RawBuffer&) = delete;
    RawBuffer& operator=(RawBuffer&&) = delete;

    T* nextPtr() const { return &_last->_buf[_last->_size]; };

    void reserveContiguous(size_t numTs);
    void commit(size_t numElements) { _last->_size += numElements; }
    void clear();

private:
    static constexpr size_t MAX_GROWN_CHUNK_BYTES = 1024 * 1024;
    static constexpr size_t MAX_GROWN_CAPACITY = std::max(N, MAX_GROWN_CHUNK_BYTES / sizeof(T));

    BufferChunk<T>* _first {nullptr};
    BufferChunk<T>* _last {nullptr};

    void allocateNext(size_t capacity);
};

}
