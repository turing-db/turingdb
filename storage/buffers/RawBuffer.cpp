#include "RawBuffer.h"

#include <stdint.h>

#include <algorithm>
#include <cstddef>

#include "CellView.h"
#include "map/MapEntryView.h"

using namespace db;

namespace {

constexpr size_t MAX_GROWN_CHUNK_BYTES = 1024 * 1024;

}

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

template <typename T, size_t N>
void RawBuffer<T, N>::allocateNext(size_t capacity) {
    BufferChunk<T>* newChunk = BufferChunk<T>::create(capacity);
    _last->_next = newChunk;
    _last = newChunk;
}

template <typename T, size_t N>
void RawBuffer<T, N>::reserveContiguous(size_t numTs) {
    if (_last->canFit(numTs)) {
        return;
    }

    constexpr size_t MAX_GROWN_CAPACITY = std::max(N, MAX_GROWN_CHUNK_BYTES / sizeof(T));

    const size_t grownCapacity = std::min(2 * _last->_capacity, MAX_GROWN_CAPACITY);
    allocateNext(std::max(numTs, grownCapacity));
}

template <typename T, size_t N>
void RawBuffer<T, N>::clear() {
    BufferChunk<T>* chunk = _first->_next;
    while (chunk) {
        BufferChunk<T>* next = chunk->_next;
        BufferChunk<T>::destroy(chunk);
        chunk = next;
    }

    _first->_next = nullptr;
    _first->_size = 0;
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
