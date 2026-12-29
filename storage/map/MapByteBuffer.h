#pragma once

#include <cstddef>
#include <limits>
#include <string_view>

#include <stdint.h>
#include <stddef.h>

#include "CellTag.h"
#include "MapEntryView.h"

#include "buffers/RawBuffer.h"

namespace db {

/**
 * @brief Stores map entries as a key (string_view), followed by a value tag, followed by the
 * raw bytes of the value ("tag" in the sense of a "tagged union": storing type information).
 * References are permanently stable.
 *
 * @detail Reference stability is guaranteed via storing entries in a @ref RawBuffer, a
 * linked list of contiguous chunks.
 *
 * @tparam N size (in bytes) of the first chunk.
 */
template <size_t N = 4096>
class MapByteBuffer {
public:
    MapByteBuffer();
    ~MapByteBuffer();

    MapByteBuffer(const MapByteBuffer&) = delete;
    MapByteBuffer(MapByteBuffer&&) = delete;
    MapByteBuffer& operator=(const MapByteBuffer&) = delete;
    MapByteBuffer& operator=(MapByteBuffer&&) = delete;

    static consteval size_t tagSize() { return _tagSize; }

    /**
     * @brief Ensures that after this call is complete, the current chunk
     * contains at least @param numBytes of contiguous free space at the end of its
     * internal buffer.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    void reserveContiguous(size_t numBytes);

    /**
     * @brief Reserves @param numBytes and commits them (advancing the write position past the
     * whole region), returning a writable pointer to the first byte.
     *
     * Unlike @ref write, which writes at the internal append position, the caller fills the
     * reserved region itself through the returned pointer.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    std::byte* reserveAndCommit(size_t numBytes);

    /**
     * @brief Writes @param key, followed by @param tag, followed by the bytes of @param val,
     * in the last chunk.
     * @warn Must only be called after an appropriate call to @ref reserveContiguous.
     * @warn Does not perform bounds checking.
     */
    template <typename T>
    MapEntryView write(std::string_view key, CellTag tag, const T& val);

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
