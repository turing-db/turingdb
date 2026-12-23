#pragma once

#include <span>

#include "CellView.h"

namespace db {

class ListTable;

/**
 * @brief Non-owning view into a series of contiguously-stored @ref CellViews.
 */
class ListView {
public:
    ListView() = default;

    std::span<const CellView> elements() const { return _elements; }

    auto begin() { return std::begin(_elements); }
    auto end() { return std::end(_elements); }

    auto begin() const { return std::begin(_elements); }
    auto end() const { return std::end(_elements); }

    bool empty() const { return _elements.empty(); }

    size_t size() const { return _elements.size(); }

    CellView front() const { return _elements.front(); }
    CellView back() const { return _elements.back(); }

    /// Returns this list without its first element; an empty list has none to drop.
    ListView tail() const { return empty() ? *this : ListView {_elements.data() + 1, _elements.size() - 1}; }

    /// Returns the run of @param count elements starting at @param from, which the caller
    /// has clamped to this list: the elements are the ones this list already holds.
    ListView slice(size_t from, size_t count) const { return ListView {_elements.data() + from, count}; }

    /// Returns the list of one element that @param element is, viewed where it is stored.
    static ListView singleton(const CellView& element) { return ListView {&element, 1}; }
    static ListView singleton(const CellView&&) = delete;

    explicit operator bool() { return _elements.data() != nullptr; }

private:
    template <size_t N>
    friend class ListBuffer;
    friend ListTable;

    ListView(const CellView* data, size_t size)
        : _elements({data, size})
    {
    }

    std::span<const CellView> _elements;
};

bool operator==(ListView lhs, ListView rhs);

}
