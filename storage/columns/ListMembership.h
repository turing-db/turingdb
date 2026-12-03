#pragma once

#include <stddef.h>
#include <stdint.h>

#include <concepts>
#include <optional>
#include <unordered_set>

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

// The elements of one list in a hash set, so IN finds a value in it with one probe rather than
// a scan, as Postgres hashes the array of a long IN list
class ListMembership {
public:
    // Below this many elements a scan is as quick as a probe
    static constexpr size_t MIN_HASHED_SIZE = 9;

    ListMembership();
    ~ListMembership();

    // Whether the set holds the elements of that very list, at the same address
    bool isOf(ListView list) const;
    void build(ListView list);

    // IN's answer: true when an element equals the value, otherwise null when the list holds a
    // null, otherwise false
    template <HashedMember T>
    std::optional<CustomBool> find(const T& value) const;

private:
    // An ID equals an integer element holding its value as well as an ID element
    struct IntegerOfID {
        uint64_t _value {0};
    };

    struct ElementHash {
        using is_transparent = void;

        size_t operator()(CellView element) const { return hashCell(element); }
        size_t operator()(IntegerOfID id) const { return hashScalar(id._value); }

        template <HashedMember T>
        size_t operator()(const T& value) const { return hashScalar(value); }
    };

    struct ElementEqual {
        using is_transparent = void;

        bool operator()(CellView lhs, CellView rhs) const { return lhs == rhs; }
        bool operator()(CellView element, IntegerOfID id) const { return holdsAnInteger(element) && element == id._value; }
        bool operator()(IntegerOfID id, CellView element) const { return (*this)(element, id); }

        template <HashedMember T>
        bool operator()(CellView element, const T& value) const { return element == value; }

        template <HashedMember T>
        bool operator()(const T& value, CellView element) const { return element == value; }
    };

    std::unordered_set<CellView, ElementHash, ElementEqual> _elements;
    ListView _list;
    bool _holdsNull {false};
};

template <HashedMember T>
std::optional<CustomBool> ListMembership::find(const T& value) const {
    bool found = _elements.contains(value);

    if constexpr (TypedInternalID<T>) {
        found = found || _elements.contains(IntegerOfID {value.getValue()});
    }

    if (found) {
        return CustomBool {true};
    } else if (_holdsNull) {
        return std::nullopt;
    }

    return CustomBool {false};
}

}
