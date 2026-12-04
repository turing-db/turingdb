#pragma once

#include <stddef.h>
#include <cstddef>
#include <utility>

#include "ListByteBuffer.h"
#include "CellViewBuffer.h"

#include "CellTag.h"

#include "ListView.h"
#include "ListWriteCursor.h"

#include "map/MapView.h"

#include "ID.h"
#include "PathView.h"

#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

#include "TypeUtils.h"

namespace {
using ListableTypesImpl =
    std::tuple<db::types::Int64::Primitive, db::types::UInt64::Primitive,
               db::types::Double::Primitive, db::types::String::Primitive,
               db::types::Bool::Primitive, db::types::Embedding::Primitive, db::ListView,
               db::PropertyNull, db::NodeID, db::EdgeID, db::types::DateTime::Primitive, db::MapView,
               db::types::Duration::Primitive, db::PathView, db::types::Point::Primitive,
               db::LabelID, db::EdgeTypeID, db::PropertyTypeID, db::ValueType>;
}

namespace db {

/**
 * @brief Container to store heterogeneous lists. Guarantees elements that are
 * inserted as a result of a single call to @ref insert are contiguous. References are
 * permamently stable.
 *
 * @detail Stores list elements (in @ref _elements) alongside a non-owning view for each
 * element (in @ref CellViewBuffer).
 *
 * @tparam N size {in bytes, in elements} of each chunk of the underlying
 * {@ref ListByteBuffer, @ref CellViewBuffer}.
 */
template <size_t N = 4096>
class ListBuffer {
public:
    using ListableTypes = ListableTypesImpl;
    using ListItemVariant = TypeUtils::tuple_to_variant_t<ListableTypes>;

    /**
     * @brief Given the provided @param elements, stores those elements in contiguous,
     * stable memory, and returns a stable @ref ListView into each stored element.
     */
    ListView insert(std::span<const ListItemVariant> elements);

    /// Stores @param element as one cell, in no list, and returns a stable view of it
    CellView insertCell(const ListItemVariant& element);

    /// Stores a copy of the bytes of @param element, a cell that holds its value, in no list,
    /// and returns a stable view of the copy
    CellView copyCell(CellView element);

    /**
     * @brief Reserves contiguous storage for a list of @param numElements elements whose
     * values occupy @param valueBytes bytes in total, commits it, and returns a
     * @ref ListWriteCursor over it.
     *
     * For streaming decoders: reserve once up front, then fill the region by copying each
     * element through the cursor's write pointers as it arrives. Reserving guarantees the
     * element bytes and the views stay put, so the cursor's @ref ListView is valid
     * immediately and the raw writes only fill it in.
     */
    ListWriteCursor reserveList(size_t numElements, size_t valueBytes);

    /**
     * @brief Stores the elements of @param a followed by those of @param b as one new list
     * in contiguous storage and returns a @ref ListView over it.
     */
    ListView concatenate(ListView a, ListView b);

    /**
     * @brief Stores the elements of @param list in reverse order as one new list in
     * contiguous storage and returns a @ref ListView over it.
     */
    ListView reverse(ListView list);

    /**
     * @brief Stores @param elements, which may come from several lists, in their order as
     * one new list in contiguous storage and returns a @ref ListView over it.
     */
    ListView gather(std::span<const CellView> elements);

    /**
     * @brief Stores the elements of @param list - the elements of a nested list among them
     * - as one new list in this buffer and returns a @ref ListView over the copy.
     *
     * For a value that has to outlive the buffer it was built in. A string or embedding
     * element keeps only a view of its payload, which is copied no more than the source
     * list is: the copy stands as long as those payloads do.
     */
    ListView copy(ListView list);

    /**
     * @brief Stores @param element - the elements of a nested list among them - in this
     * buffer and returns a view of the copy, which stands as long as @ref copy(ListView)'s.
     */
    CellView copy(CellView element);

    void clear();

private:
    /// Container of raw bytes for each element
    ListByteBuffer<N> _elements;
    /// Container of @ref CellView, for each element in @ref _elements
    CellViewBuffer<N> _views;

    /// Returns the value @param element holds, a nested list copied into this buffer
    ListItemVariant ownedItem(CellView element);

    template <typename Elements>
    ListView writeElements(const Elements& elements);
};

// Default size; alias to avoid ugly empty template
using QueryListBuffer = ListBuffer<>;

template <typename T>
concept Listable = TypeConcepts::InTuple<T, ListableTypesImpl>;

// Ensure we have a type tag for each listable type
static_assert(std::tuple_size_v<ListableTypesImpl>
              == std::to_underlying(CellTag::INVALID));
}
