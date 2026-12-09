#include "ListMembership.h"

#include <string.h>

#include <algorithm>
#include <bit>
#include <limits>

#include "CellTag.h"

#include "BioAssert.h"

using namespace db;

namespace {

// Whether a cell can equal a value IN looks up by hash: a list, a map, a path or an
// embedding equals none of them
bool holdsAHashedMember(CellTag tag) {
    switch (tag) {
        case CellTag::Int:
        case CellTag::UInt:
        case CellTag::Double:
        case CellTag::Bool:
        case CellTag::String:
        case CellTag::NodeID:
        case CellTag::EdgeID:
        case CellTag::DateTime:
        case CellTag::Duration:
        case CellTag::Point:
            return true;
        break;
        case CellTag::Embedding:
        case CellTag::ListView:
        case CellTag::Null:
        case CellTag::MapView:
        case CellTag::Path:
        case CellTag::LabelID:
        case CellTag::EdgeTypeID:
        case CellTag::PropertyTypeID:
        case CellTag::ValueType:
        case CellTag::INVALID:
            return false;
        break;
    }

    return false;
}

}

ListMembership::ListMembership() {
}

ListMembership::~ListMembership() {
}

bool ListMembership::isOf(ListView list) const {
    const std::span<const CellView> held = _list.elements();
    const std::span<const CellView> elements = list.elements();

    return held.data() == elements.data() && held.size() == elements.size();
}

void ListMembership::build(ListView list) {
    const std::span<const CellView> elements = list.elements();
    bioassert(elements.size() < NO_ELEMENT, "A list holds fewer elements than a slot can number");

    _list = list;
    _holdsNull = false;

    const size_t slotCount = slotCountFor(elements.size());
    _slots.assign(slotCount, Slot {});
    _slotMask = slotCount - 1;

    for (size_t position = 0; position < elements.size(); position++) {
        const CellView element = elements[position];
        const CellTag tag = element.getTag();

        if (tag == CellTag::Null) {
            _holdsNull = true;
        } else if (holdsAHashedMember(tag)) {
            insert(element, static_cast<uint32_t>(position));
        }
    }
}

size_t ListMembership::slotCountFor(size_t elementCount) {
    const size_t sparseCount = std::bit_ceil(std::max(SPARSE_SLOTS_PER_ELEMENT * elementCount, MIN_SLOT_COUNT));
    if (sparseCount <= MAX_SPARSE_SLOT_COUNT) {
        return sparseCount;
    }

    return std::max(MAX_SPARSE_SLOT_COUNT, std::bit_ceil(DENSE_SLOTS_PER_ELEMENT * elementCount));
}

// An integer and a double equal to it are two elements, since an ID finds the first alone:
// only an element equal to one the table holds and of its kind is left out
void ListMembership::insert(CellView element, uint32_t position) {
    const std::span<const CellView> elements = _list.elements();
    const size_t hash = hashOfCell(element);
    const uint32_t hashBits = static_cast<uint32_t>(hash >> 32);

    size_t slotIndex = hash & _slotMask;
    while (_slots[slotIndex]._element != NO_ELEMENT) {
        const Slot slot = _slots[slotIndex];
        const CellView held = elements[slot._element];

        const bool heldAlready = slot._hashBits == hashBits
                              && holdsAnInteger(held) == holdsAnInteger(element)
                              && held == element;
        if (heldAlready) {
            return;
        }

        slotIndex = (slotIndex + 1) & _slotMask;
    }

    _slots[slotIndex] = Slot {._hashBits = hashBits, ._element = position};
}

uint64_t ListMembership::mixBits(uint64_t bits) {
    bits ^= bits >> 33;
    bits *= 0xFF51AFD7ED558CCDull;
    bits ^= bits >> 33;
    bits *= 0xC4CEB9FE1A85EC53ull;
    bits ^= bits >> 33;

    return bits;
}

// The first @param byteCount bytes, fewer than 8, as one word
uint64_t ListMembership::readWord(const char* bytes, size_t byteCount) {
    if (byteCount >= sizeof(uint32_t)) {
        uint32_t first = 0;
        uint32_t last = 0;
        memcpy(&first, bytes, sizeof(uint32_t));
        memcpy(&last, bytes + byteCount - sizeof(uint32_t), sizeof(uint32_t));

        return (static_cast<uint64_t>(first) << 32) | last;
    } else if (byteCount > 0) {
        const uint64_t first = static_cast<unsigned char>(bytes[0]);
        const uint64_t middle = static_cast<unsigned char>(bytes[byteCount / 2]);
        const uint64_t last = static_cast<unsigned char>(bytes[byteCount - 1]);

        return (first << 16) | (middle << 8) | last;
    }

    return 0;
}

// An integer and a double that compare equal hash alike, and so do 0.0 and -0.0
size_t ListMembership::hashOf(types::Double::Primitive value) {
    const double canonical = value != value ? std::numeric_limits<double>::quiet_NaN() : value + 0.0;

    return mixBits(std::bit_cast<uint64_t>(canonical));
}

size_t ListMembership::hashOf(types::String::Primitive value) {
    const char* bytes = value.data();
    size_t byteCount = value.size();
    uint64_t hash = STRING_SEED ^ byteCount;

    while (byteCount >= sizeof(uint64_t)) {
        uint64_t word = 0;
        memcpy(&word, bytes, sizeof(uint64_t));

        hash = mixBits(hash ^ word);
        bytes += sizeof(uint64_t);
        byteCount -= sizeof(uint64_t);
    }

    return mixBits(hash ^ readWord(bytes, byteCount));
}

size_t ListMembership::hashOfCell(CellView element) {
    switch (element.getTag()) {
        case CellTag::Int:
            return hashOf(element.getAs<types::Int64::Primitive>());
        break;
        case CellTag::UInt:
            return hashOf(element.getAs<types::UInt64::Primitive>());
        break;
        case CellTag::Double:
            return hashOf(element.getAs<types::Double::Primitive>());
        break;
        case CellTag::String:
            return hashOf(element.getAs<types::String::Primitive>());
        break;
        case CellTag::NodeID:
            return hashOf(element.getAs<NodeID>());
        break;
        case CellTag::EdgeID:
            return hashOf(element.getAs<EdgeID>());
        break;
        default:
            return hashCell(element);
        break;
    }
}
