#include "SpanBuffer.h"

#include <algorithm>
#include <span>
#include <string_view>

#include "PathView.h"

using namespace db;

template <typename E, typename V, size_t N>
V SpanBuffer<E, V, N>::insert(std::span<const E> items) {
    const size_t size = items.size();

    _buf.reserveContiguous(size);

    E* spanStart = _buf.nextPtr();

    std::ranges::copy(items, spanStart);

    _buf.commit(size);

    return V {spanStart, size};
}

template <typename E, typename V, size_t N>
V SpanBuffer<E, V, N>::insertBytes(std::span<const std::byte> bytes) {
    const size_t size = bytes.size() / sizeof(E);

    _buf.reserveContiguous(size);

    E* spanStart = _buf.nextPtr();

    std::ranges::copy(bytes, reinterpret_cast<std::byte*>(spanStart));

    _buf.commit(size);

    return V {spanStart, size};
}

template <typename E, typename V, size_t N>
void SpanBuffer<E, V, N>::clear() {
    _buf.clear();
}

template <typename E, typename V, size_t N>
void SpanBuffer<E, V, N>::release() {
    _buf.release();
}

namespace db {
template class SpanBuffer<char, std::string_view>;
template class SpanBuffer<float, std::span<const float>>;
template class SpanBuffer<uint64_t, PathView>;
}
