#include "RawBuffer.h"

#include <stdint.h>

#include <cstddef>

#include "CellView.h"
#include "map/MapEntryView.h"

using namespace db;

template <typename T, size_t N>
RawBuffer<T, N>::RawBuffer()
    : _first(BufferChunk<T>::create(N)),
    _last(_first)
{
}

template <typename T, size_t N>
RawBuffer<T, N>::~RawBuffer() {
    BufferChunk<T>* chunk = _first;
    while (chunk) {
        BufferChunk<T>* next = chunk->_next;
        BufferChunk<T>::destroy(chunk);
        chunk = next;
    }
}

// The chunks behind _last are the empty ones clear() kept. The first of them the reservation
// fits moves right behind _last, and a new chunk goes there when none does, so the chunks the
// reservation does not fit stay behind it for the next ones.
template <typename T, size_t N>
void RawBuffer<T, N>::reserveContiguous(size_t numTs) {
    while (!_last->canFit(numTs) && _last->_next) {
        _last = _last->_next;
    }

    if (_last->canFit(numTs)) {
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
    BufferChunk<T>* kept = _first;
    kept->_size = 0;

    BufferChunk<T>* chunk = _first->_next;
    while (chunk) {
        BufferChunk<T>* next = chunk->_next;

        if (chunk->_capacity > MAX_GROWN_CAPACITY) {
            BufferChunk<T>::destroy(chunk);
        } else {
            chunk->_size = 0;
            kept->_next = chunk;
            kept = chunk;
        }

        chunk = next;
    }

    kept->_next = nullptr;
    _last = _first;
}

namespace db {
template class RawBuffer<char>;
template class RawBuffer<float>;
template class RawBuffer<uint64_t>;
template class RawBuffer<std::byte>;
template class RawBuffer<CellView>;
template class RawBuffer<MapEntryView>;
}
