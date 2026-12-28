#include "RawBuffer.h"

#include <stdint.h>

#include <algorithm>
#include <cstddef>

#include "CellView.h"
#include "list/ListTable.h"
#include "map/MapEntryView.h"

using namespace db;

template <typename T, size_t N>
RawBuffer<T, N>::RawBuffer()
    : _first(BufferChunk<T>::empty()),
    _last(_first)
{
}

template <typename T, size_t N>
RawBuffer<T, N>::~RawBuffer() {
    release();
}

template <typename T, size_t N>
void RawBuffer<T, N>::release() {
    if (_first == BufferChunk<T>::empty()) {
        return;
    }

    BufferChunk<T>* chunk = _first;
    while (chunk) {
        BufferChunk<T>* next = chunk->_next;
        BufferChunk<T>::destroy(chunk);
        chunk = next;
    }

    _first = BufferChunk<T>::empty();
    _last = _first;
    _committedCount = 0;
}

// The chunks behind _last are the empty ones clear() kept. The first of them the reservation
// fits moves right behind _last, and a new chunk goes there when none does, so the chunks the
// reservation does not fit stay behind it for the next ones.
template <typename T, size_t N>
void RawBuffer<T, N>::reserveChunk(size_t numTs) {
    if (_first == BufferChunk<T>::empty()) {
        _first = BufferChunk<T>::create(std::max(N, numTs));
        _last = _first;
        return;
    }

    BufferChunk<T>* before = _last;
    while (before->_next && !before->_next->canFit(numTs)) {
        before = before->_next;
    }

    BufferChunk<T>* chunk = before->_next;
    if (chunk) {
        before->_next = chunk->_next;
    } else {
        const size_t grownCapacity = std::min(2 * _last->_capacity, MAX_GROWN_CAPACITY);
        chunk = BufferChunk<T>::create(std::max(numTs, grownCapacity));
    }

    chunk->_next = _last->_next;
    _last->_next = chunk;
    _last = chunk;
}

template <typename T, size_t N>
void RawBuffer<T, N>::clear() {
    _committedCount = 0;

    if (_first == BufferChunk<T>::empty()) {
        return;
    }

    BufferChunk<T>* chunk = _first;
    BufferChunk<T>** keptLink = &_first;
    size_t keptCapacity = 0;

    while (chunk) {
        BufferChunk<T>* next = chunk->_next;

        const bool keepsChunk = BUFFERS_KEEP_CHUNKS
                             && chunk->_capacity <= MAX_GROWN_CAPACITY
                             && keptCapacity + chunk->_capacity <= MAX_KEPT_CAPACITY;

        if (keepsChunk) {
            chunk->_size = 0;
            keptCapacity += chunk->_capacity;

            *keptLink = chunk;
            keptLink = &chunk->_next;
        } else {
            BufferChunk<T>::destroy(chunk);
        }

        chunk = next;
    }

    *keptLink = nullptr;

    if (!_first) {
        _first = BufferChunk<T>::empty();
    }

    _last = _first;
}

namespace db {
template class RawBuffer<char>;
template class RawBuffer<float>;
template class RawBuffer<uint64_t>;
template class RawBuffer<std::byte>;
template class RawBuffer<CellView>;
template class RawBuffer<MapEntryView>;
template class RawBuffer<ListSlot>;
template class RawBuffer<ListTransientSlot>;
}
