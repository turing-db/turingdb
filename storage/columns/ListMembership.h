#pragma once

#include <stddef.h>
#include <stdint.h>

#include <string.h>

#include <bit>
#include <concepts>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "BinaryPredicates.h"
#include "CellView.h"
#include "ID.h"
#include "list/ListHash.h"
#include "list/ListView.h"
#include "metadata/PropertyType.h"

namespace db {

// A value IN can look up by hash: one a cell equals only when it holds that value or a number
// equal to it
template <typename T>
concept HashedMember = std::same_as<T, types::Int64::Primitive>
                    || std::same_as<T, types::UInt64::Primitive>
                    || std::same_as<T, types::Double::Primitive>
                    || std::same_as<T, types::Bool::Primitive>
                    || std::same_as<T, types::String::Primitive>
                    || std::same_as<T, types::DateTime::Primitive>
                    || std::same_as<T, types::Duration::Primitive>
                    || std::same_as<T, types::Point::Primitive>
                    || TypedInternalID<T>;

// The elements of one list in a hash table, so IN finds a value in it with one probe rather
// than a scan, as Postgres hashes the array of a long IN list. The table is open-addressed
// over the positions of the elements in the list: a probe reads one slot of 8 bytes, and an
// element only where the slot holds the hash it is looking for.
class ListMembership {
public:
    // Below this many elements a scan is as quick as a probe
    static constexpr size_t MIN_HASHED_SIZE = 9;

    ListMembership();
    ~ListMembership();

    // Whether the table holds the elements of that very list, at the same address
    bool isOf(ListView list) const;
    void build(ListView list);

    // IN's answer: true when an element equals the value, otherwise null when the list holds a
    // null, otherwise false
    template <HashedMember T>
    std::optional<CustomBool> find(const T& value) const;

private:
    static constexpr uint32_t NO_ELEMENT = UINT32_MAX;

    // A probe for a value the list does not hold ends on the first empty slot it reads. In a
    // sparse table that is the first slot nearly every time, which the branch predictor
    // learns, so the table is sparse while it stays small enough for the cache.
    static constexpr size_t SPARSE_SLOTS_PER_ELEMENT = 8;
    static constexpr size_t DENSE_SLOTS_PER_ELEMENT = 2;
    static constexpr size_t MIN_SLOT_COUNT = 16;
    static constexpr size_t MAX_SPARSE_SLOT_COUNT = size_t {1} << 15;

    static constexpr uint64_t STRING_SEED = 0x9E3779B97F4A7C15ull;
    static constexpr uint64_t NODE_SEED = 0xD6E8FEB86659FD93ull;
    static constexpr uint64_t EDGE_SEED = 0xA0761D6478BD642Full;

    // The high half of an element's hash, which the slot's index does not hold, and the
    // position of the element in the list
    struct Slot {
        uint32_t _hashBits {0};
        uint32_t _element {NO_ELEMENT};
    };

    std::vector<Slot> _slots;
    size_t _slotMask {0};
    ListView _list;
    bool _holdsNull {false};

    // Whether an element of hash @param hash satisfies @param equals
    template <typename Equals>
    bool holds(size_t hash, Equals equals) const;

    void insert(CellView element, uint32_t position);

    static size_t slotCountFor(size_t elementCount);

    // The hash a value is looked up by. A probe pays for it on every row, so a number, a
    // string and an ID are hashed here in a few instructions; hashOfCell gives an element
    // the hash of the value it holds.
    static size_t hashOfCell(CellView element);

    static uint64_t mixBits(uint64_t bits);
    static uint64_t readWord(const char* bytes, size_t byteCount);

    static size_t hashOf(types::Double::Primitive value);
    static size_t hashOf(types::Int64::Primitive value) { return hashOf(static_cast<double>(value)); }
    static size_t hashOf(types::UInt64::Primitive value) { return hashOf(static_cast<double>(value)); }
    static size_t hashOf(types::String::Primitive value);
    static size_t hashOf(NodeID value) { return mixBits(value.getValue() ^ NODE_SEED); }
    static size_t hashOf(EdgeID value) { return mixBits(value.getValue() ^ EDGE_SEED); }

    template <HashedMember T>
    static size_t hashOf(const T& value) { return hashScalar(value); }
};

inline uint64_t ListMembership::mixBits(uint64_t bits) {
    bits ^= bits >> 33;
    bits *= 0xFF51AFD7ED558CCDull;
    bits ^= bits >> 33;
    bits *= 0xC4CEB9FE1A85EC53ull;
    bits ^= bits >> 33;

    return bits;
}

// The first @param byteCount bytes, fewer than 8, as one word
inline uint64_t ListMembership::readWord(const char* bytes, size_t byteCount) {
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
inline size_t ListMembership::hashOf(types::Double::Primitive value) {
    const double canonical = value != value ? std::numeric_limits<double>::quiet_NaN() : value + 0.0;

    return mixBits(std::bit_cast<uint64_t>(canonical));
}

inline size_t ListMembership::hashOf(types::String::Primitive value) {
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

template <typename Equals>
bool ListMembership::holds(size_t hash, Equals equals) const {
    const std::span<const CellView> elements = _list.elements();
    const uint32_t hashBits = static_cast<uint32_t>(hash >> 32);

    for (size_t slotIndex = hash & _slotMask;; slotIndex = (slotIndex + 1) & _slotMask) {
        const Slot slot = _slots[slotIndex];

        if (slot._element == NO_ELEMENT) {
            return false;
        } else if (slot._hashBits == hashBits && equals(elements[slot._element])) {
            return true;
        }
    }
}

template <HashedMember T>
std::optional<CustomBool> ListMembership::find(const T& value) const {
    bool found = holds(hashOf(value), [&value](CellView element) { return element == value; });

    // An ID equals an integer element holding its value as well as an ID element
    if constexpr (TypedInternalID<T>) {
        const types::UInt64::Primitive integer = value.getValue();
        found = found || holds(hashOf(integer), [integer](CellView element) {
            return holdsAnInteger(element) && element == integer;
        });
    }

    if (found) {
        return CustomBool {true};
    } else if (_holdsNull) {
        return std::nullopt;
    }

    return CustomBool {false};
}

}
