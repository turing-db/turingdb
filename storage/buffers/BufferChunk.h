#pragma once

#include <stddef.h>

namespace db {

// A chunk of a RawBuffer: its header, then its capacity elements, in one allocation
template <typename T>
class BufferChunk {
public:
    static BufferChunk* create(size_t capacity);
    static void destroy(BufferChunk* chunk);

    // The chunk every RawBuffer holding nothing points at. It has no room and is never
    // destroyed.
    static BufferChunk* empty();

    BufferChunk(const BufferChunk&) = delete;
    BufferChunk(BufferChunk&&) = delete;
    BufferChunk& operator=(const BufferChunk&) = delete;
    BufferChunk& operator=(BufferChunk&&) = delete;

    [[nodiscard]] bool canFit(size_t numTs) const { return _capacity - _size >= numTs; }

private:
    template <typename U, size_t M>
    friend class RawBuffer;

    T* _buf {nullptr};
    size_t _size {0};
    size_t _capacity {0};

    BufferChunk<T>* _next {nullptr};

    explicit BufferChunk(size_t capacity);
    ~BufferChunk();

    static_assert(alignof(T) <= alignof(max_align_t),
                  "operator new will return unaligned storage for T; use aligned allocation");
};

}
