#include "BufferChunk.h"

#include <stdint.h>

#include <cstddef>
#include <new>

#include "ChunkCache.h"
#include "CellView.h"
#include "list/ListTable.h"
#include "map/MapEntryView.h"

using namespace db;

// The chunk takes all of the block the cache hands out for it, so its capacity can exceed
// @param capacity
template <typename T>
BufferChunk<T>* BufferChunk<T>::create(size_t capacity) {
    static_assert(sizeof(BufferChunk) % alignof(T) == 0);

    const size_t blockBytes = ChunkCache::getBlockBytes(sizeof(BufferChunk) + capacity * sizeof(T));
    const size_t fittedCapacity = (blockBytes - sizeof(BufferChunk)) / sizeof(T);
    void* memory = ChunkCache::allocate(sizeof(BufferChunk) + fittedCapacity * sizeof(T));

    return new (memory) BufferChunk(fittedCapacity);
}

template <typename T>
void BufferChunk<T>::destroy(BufferChunk* chunk) {
    const size_t bytes = sizeof(BufferChunk) + chunk->_capacity * sizeof(T);
    chunk->~BufferChunk();
    ChunkCache::deallocate(chunk, bytes);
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
