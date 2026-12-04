#pragma once

#include <stddef.h>

#include "BufferChunk.h"

namespace db {

// A linked list of chunks that never move, so a pointer into one stays valid until clear().
// The first chunk holds N elements, each next one twice the last up to 1 MiB, or one reservation.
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
    BufferChunk<T>* _first {nullptr};
    BufferChunk<T>* _last {nullptr};

    void allocateNext(size_t capacity);
};

}
