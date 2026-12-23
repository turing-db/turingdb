#include "BufferChunk.h"

#include <stdint.h>

#include <cstddef>
#include <new>

#include "CellView.h"
#include "list/ListTable.h"
#include "map/MapEntryView.h"

using namespace db;

template <typename T>
BufferChunk<T>* BufferChunk<T>::create(size_t capacity) {
    static_assert(sizeof(BufferChunk) % alignof(T) == 0);

    void* memory = ::operator new(sizeof(BufferChunk) + capacity * sizeof(T));

    return new (memory) BufferChunk(capacity);
}

template <typename T>
void BufferChunk<T>::destroy(BufferChunk* chunk) {
    chunk->~BufferChunk();
    ::operator delete(chunk);
}

template <typename T>
BufferChunk<T>* BufferChunk<T>::empty() {
    static BufferChunk chunk(0);

    return &chunk;
}

template <typename T>
BufferChunk<T>::BufferChunk(size_t capacity)
    : _buf(reinterpret_cast<T*>(this + 1)),
    _capacity(capacity)
{
}

template <typename T>
BufferChunk<T>::~BufferChunk() {
}

namespace db {
template class BufferChunk<char>;
template class BufferChunk<float>;
template class BufferChunk<uint64_t>;
template class BufferChunk<std::byte>;
template class BufferChunk<CellView>;
template class BufferChunk<MapEntryView>;
template class BufferChunk<ListSlot>;
template class BufferChunk<ListTransientSlot>;
}
