#include "NLSerializedKey.h"

#include <string.h>

#include <algorithm>

#include "buffers/StringBuffer.h"

#include "BioAssert.h"

using namespace db;

namespace {

constexpr size_t INITIAL_CAPACITY = 64;

}

NLSerializedKey::NLSerializedKey()
    : _ownedBytes(std::make_unique<char[]>(INITIAL_CAPACITY)),
    _bytes(_ownedBytes.get()),
    _capacity(INITIAL_CAPACITY)
{
}

NLSerializedKey::NLSerializedKey(StringBuffer* arena)
    : _arena(arena)
{
}

NLSerializedKey::~NLSerializedKey() {
}

std::string_view NLSerializedKey::keep() {
    if (_size == 0) {
        return {};
    }

    const std::string_view kept = _arena->commit(_size);
    bioassert(kept.data() == _bytes, "Something other than the key wrote into the room it reserved");

    _bytes += _size;
    _capacity -= _size;
    _size = 0;

    return kept;
}

void NLSerializedKey::abandon() {
    _bytes = nullptr;
    _size = 0;
    _capacity = 0;
}

void NLSerializedKey::grow(size_t size) {
    const size_t capacity = std::max({INITIAL_CAPACITY, 2 * _capacity, _size + size});

    if (_arena) {
        char* reserved = _arena->reserve(capacity).data();
        if (reserved != _bytes) {
            std::copy_n(_bytes, _size, reserved);
        }

        _bytes = reserved;
    } else {
        std::unique_ptr<char[]> grown = std::make_unique<char[]>(capacity);
        memcpy(grown.get(), _bytes, _size);

        _ownedBytes.swap(grown);
        _bytes = _ownedBytes.get();
    }

    _capacity = capacity;
}
