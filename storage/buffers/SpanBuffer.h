#pragma once

#include <stddef.h>

#include <span>
#include <type_traits>

#include "RawBuffer.h"

namespace db {

template <typename E, typename V, size_t N = 4096>
class SpanBuffer {
public:
    V insert(std::span<const E> items);

    /// Copies the bytes of whole elements, which may sit at any address, into aligned storage
    V insertBytes(std::span<const std::byte> bytes);

    void clear();
    void release();

    size_t getByteCount() const { return _buf.getByteCount(); }

    bool holdsChunks() const { return _buf.holdsChunks(); }

private:
    friend class StringBuffer;

    RawBuffer<E, N> _buf;

    E* allocUninit(size_t numVs) {
        _buf.reserveContiguous(numVs);
        E* alloced = _buf.nextPtr();
        _buf.commit(numVs);
        return alloced;
    }

    static_assert(std::is_trivially_copyable_v<E>);
    static_assert(std::is_constructible_v<V, E*, size_t>);
};

}
