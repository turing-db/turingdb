#pragma once

#include <stddef.h>

#include <algorithm>

#include "BufferChunk.h"

#include "AddressSanitizer.h"

namespace db {

// Under ASan an emptied buffer frees its chunks, so a view read past the clear reads freed
// memory and is reported, where a kept chunk would hand it the next fill's bytes
#if defined(TURING_ADDRESS_SANITIZER)
inline constexpr bool BUFFERS_KEEP_CHUNKS = false;
#else
inline constexpr bool BUFFERS_KEEP_CHUNKS = true;
#endif

// A linked list of chunks that never move, so a pointer into one stays valid until clear().
// The first chunk holds N elements and each next one twice the last, up to 1 MiB, or the
// reservation it is made for when that is larger; a chunk's capacity then fills the block the
// chunk cache hands out for it. clear() keeps the chunks of up to 1 MiB,
// MAX_KEPT_BYTES of them at most, and the next fills reuse them; it keeps none where
// BUFFERS_KEEP_CHUNKS is false. A buffer holding no chunk points at BufferChunk::empty(),
// which the first reservation replaces.
template <typename T, size_t N = 4096>
class RawBuffer {
public:
    static constexpr size_t MAX_KEPT_BYTES = 16 * 1024 * 1024;

    RawBuffer();
    ~RawBuffer();

    RawBuffer(const RawBuffer&) = delete;
    RawBuffer(RawBuffer&&) = delete;
    RawBuffer& operator=(const RawBuffer&) = delete;
    RawBuffer& operator=(RawBuffer&&) = delete;

    T* nextPtr() const { return _last->_buf + _last->_size; }

    void reserveContiguous(size_t numTs) {
        if (!_last->canFit(numTs)) {
            reserveChunk(numTs);
        }
    }

    void commit(size_t numElements) {
        if (numElements != 0) {
            _last->_size += numElements;
            _committedCount += numElements;
        }
    }
    void clear();

    // The bytes of the elements committed since the last clear
    size_t getByteCount() const { return _committedCount * sizeof(T); }

    // Free every chunk, kept or not
    void release();

    bool holdsChunks() const { return _first != BufferChunk<T>::empty(); }

private:
    static constexpr size_t MAX_GROWN_CHUNK_BYTES = 1024 * 1024;
    static constexpr size_t MAX_GROWN_CAPACITY = std::max(N, (MAX_GROWN_CHUNK_BYTES - sizeof(BufferChunk<T>)) / sizeof(T));
    static constexpr size_t MAX_KEPT_CAPACITY = std::max(N, MAX_KEPT_BYTES / sizeof(T));

    BufferChunk<T>* _first {nullptr};
    BufferChunk<T>* _last {nullptr};
    size_t _committedCount {0};

    void reserveChunk(size_t numTs);
};

}
