#pragma once

#include <limits>

#include <stddef.h>
#include <stdint.h>

#include "MapEntryView.h"

#include "buffers/RawBuffer.h"

namespace db {

/**
 * @brief Stores views into entries of a @ref MapByteBuffer. References are permanently
 * stable.
 *
 * @detail Reference stability is guaranteed via storing entries in a @ref RawBuffer, a
 * linked list of contiguous chunks.
 *
 * @tparam N size (in number of views) of the first chunk.
 */
template <size_t N = 4096>
class MapEntryViewBuffer {
public:
    MapEntryViewBuffer();
    ~MapEntryViewBuffer();

    MapEntryViewBuffer(const MapEntryViewBuffer&) = delete;
    MapEntryViewBuffer(MapEntryViewBuffer&&) = delete;
    MapEntryViewBuffer& operator=(const MapEntryViewBuffer&) = delete;
    MapEntryViewBuffer& operator=(MapEntryViewBuffer&&) = delete;

    /**
     * @brief Ensures that after this call is complete, the current chunk
     * contains at least enough free space at the end of its internal buffer to store
     * @param numViews @ref MapEntryViews.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    void reserveContiguous(size_t numViews);

    /**
     * @brief Writes the provided @param view to the next free available space in the last
     * chunk.
     * @warn Must only be called after an appropriate call to @ref reserveContiguous.
     * @warn Does not perform bounds checking.
     */
    void write(MapEntryView view);

    /**
     * @brief Reserves space for @param numViews views and commits it (advancing the write
     * position past the whole region), returning a writable pointer to the first slot.
     *
     * Unlike @ref write, which writes at the internal append position, the caller fills the
     * reserved slots itself through the returned pointer.
     * @warn Can allocate unbounded amounts of memory; no size check is performed.
     */
    MapEntryView* reserveAndCommit(size_t numViews);

    /// Returns a pointer to the next free available slot in the last buffer
    const MapEntryView* nextPtr() const { return _views.nextPtr(); }

    void clear();
    void release();

    size_t getByteCount() const { return _views.getByteCount(); }

    bool holdsChunks() const { return _views.holdsChunks(); }

private:
    RawBuffer<MapEntryView, N> _views;

    static constexpr size_t _viewSize = sizeof(MapEntryView);

    static_assert(N != 0);
    static_assert(N < std::numeric_limits<int64_t>::max());
    static_assert(_viewSize == 8, "View changed size; class needs updating.");
};

}
