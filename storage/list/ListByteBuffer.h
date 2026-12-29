#pragma once

#include <cstddef>
#include <limits>

#include <stdint.h>
#include <stddef.h>

#include "CellTag.h"
#include "CellView.h"

#include "buffers/RawBuffer.h"

namespace db {

/**
 * @brief Stores list elements as a tag, followed by the raw bytes of the value of the
 * element ("tag" in the sense of a "tagged union": storing type information). References
 * are permanently stable.
 *
 * @detail Reference stability is guaranteed via storing elements in a @ref RawBuffer, a
 * linked list of contiguous chunks.
 *
 * @tparam N size (in bytes) of the first chunk.
 */
template <size_t N = 4096>
class ListByteBuffer {
public:
    ListByteBuffer();
    ~ListByteBuffer();

    ListByteBuffer(const ListByteBuffer&) = delete;
    ListByteBuffer(ListByteBuffer&&) = delete;
    ListByteBuffer& operator=(const ListByteBuffer&) = delete;
    ListByteBuffer& operator=(ListByteBuffer&&) = delete;

    static consteval size_t tagSize() { return _tagSize; }

    /**
     * @brief Ensures that after this call is complete, the current chunk
     * contains at least @param numBytes of contiguous free space at the end of its
     * internal buffer.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    void reserveContiguous(size_t numBytes);

    /**
     * @brief Reserves @param numBytes of contiguous space and commits it (advancing the
     * write position past the whole region), returning a writable pointer to its start.
     *
     * Unlike @ref write, which writes at the internal append position, the caller fills the
     * reserved region itself through the returned pointer. Committing up
     * front means a subsequent reservation lands after this region rather than inside it.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    std::byte* reserveAndCommit(size_t numBytes);

    /**
     * @brief Writes the provided @param tag, followed by the bytes of @param val, in the
     * last chunk.
     * @warn Must only be called after an appropriate call to @ref reserveContiguous.
     * @warn Does not perform bounds checking.
     */
    template <typename T>
    CellView write(CellTag tag, const T& val);

    void clear();
    void release();

    size_t getByteCount() const { return _bytes.getByteCount(); }

    bool holdsChunks() const { return _bytes.holdsChunks(); }

private:
    RawBuffer<std::byte, N> _bytes;

    static constexpr size_t _tagSize = sizeof(CellTag);

    static_assert(_tagSize == 1, "Tag size changed");
    static_assert(N != 0);
    static_assert(N < std::numeric_limits<int64_t>::max());
};

}
