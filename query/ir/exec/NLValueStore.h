#pragma once

#include <stddef.h>
#include <string.h>

#include <concepts>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>

#include "buffers/StringBuffer.h"
#include "columns/ColumnOperatorDispatcher.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "columns/InternalKind.h"
#include "list/EncodedList.h"
#include "list/ListContainer.h"
#include "list/ListTable.h"
#include "CellOrder.h"
#include "CellView.h"
#include "ID.h"
#include "list/ListView.h"
#include "map/EncodedMap.h"
#include "map/MapView.h"
#include "PathView.h"
#include "metadata/LabelSet.h"
#include "metadata/PropertyType.h"
#include "OptionalTraits.h"
#include "views/NodeView.h"

namespace db {

class Column;

template <typename T>
concept NLViewElement = std::same_as<T, types::String::Primitive>
                     || std::same_as<T, types::Embedding::Primitive>
                     || std::same_as<T, ListView>
                     || std::same_as<T, MapView>
                     || std::same_as<T, PathView>
                     || std::same_as<T, CellView>
                     || std::same_as<T, ListRef>;

// Whether two views hold one value, tag for tag and byte for byte, so that one copy serves
// both. It answers false for two paths, which are copied each time.
template <typename Element>
bool viewSameValue(const Element& first, const Element& second) {
    constexpr bool COMPARES_STRUCTURALLY = std::same_as<Element, CellView>
                                        || std::same_as<Element, ListView>
                                        || std::same_as<Element, MapView>
                                        || std::same_as<Element, types::Embedding::Primitive>;

    if constexpr (COMPARES_STRUCTURALLY) {
        return structurallyEqual(first, second);
    } else if constexpr (std::same_as<Element, types::String::Primitive>) {
        return first == second;
    } else {
        return false;
    }
}

// Invoke handler with a column whose rows are views - strings, lists, maps, embeddings, paths,
// list or map cells, present or nullable - typed on its container, when handler takes that
// container. A column of values is left alone.
template <typename Handler>
class NLViewColumnVisitor {
public:
    explicit NLViewColumnVisitor(Handler& handler)
        : _handler(handler)
    {
    }

    template <template <typename> typename Container, typename ElementType>
    void operator()(const Container<ElementType>* column) {
        constexpr bool holdsViews = NLViewElement<OptionalTraits::unwrap_optional_t<ElementType>>;

        if constexpr (holdsViews) {
            if constexpr (std::invocable<Handler&, const Container<ElementType>*>) {
                _handler(column);
            }
        }
    }

private:
    Handler& _handler;
};

template <typename Handler>
void dispatchViewColumn(const Column* column, Handler&& handler) {
    using Visitor = NLViewColumnVisitor<Handler>;

    Visitor visitor(handler);
    ColumnSingleDispatcher<InternalKind::Types::Tuple, Visitor>::dispatch(column, visitor);
}

// Whether a row of a column of views holds the very view the row before it holds, or is null
// as that row is. Every view is a span or a pointer, so two equal in every byte are one value.
template <typename Element>
bool repeatsRowBefore(const ColumnVector<Element>& column, size_t row) {
    static_assert(std::is_trivially_copyable_v<Element>);

    const auto& rows = column.getRaw();
    return std::memcmp(&rows[row], &rows[row - 1], sizeof(Element)) == 0;
}

template <typename Element>
bool repeatsRowBefore(const ColumnOptVector<Element>& column, size_t row) {
    static_assert(std::is_trivially_copyable_v<Element>);

    const bool valid = column.isValid(row);
    if (valid != column.isValid(row - 1)) {
        return false;
    } else if (!valid) {
        return true;
    }

    const auto& values = column.getValues();
    return std::memcmp(&values[row], &values[row - 1], sizeof(Element)) == 0;
}

// Owns the copies of the values an op keeps past the step that built them. A string, list,
// map, embedding or path built per row lives in a buffer its op empties when it runs again, so
// an op holding rows across steps - a sort, a join, an aggregate - keeps them in here.
// Most stores hold values of one kind or none, so each buffer is created on first use.
class NLValueStore {
public:
    NLValueStore();
    ~NLValueStore();

    types::String::Primitive own(types::String::Primitive text);
    types::Embedding::Primitive own(types::Embedding::Primitive embedding);
    ListView own(ListView list);
    MapView own(MapView map);
    PathView own(PathView path);
    CellView own(CellView element);

    // The handle standing for a list handle in the run table, or in this store's slots
    ListRef own(ListRef handle);

    // A store whose buffer lives for the run owns the list handles it keeps in the run table.
    // Any other one owns them in slots emptied with it, which live as long as the step block of
    // its buffer once the translator sets their interval.
    void setRunTable(ListTable* table) { _runTable = table; }
    void setHandleInterval(size_t begin, size_t end);

    // A list or map a change holds encoded, decoded into this store
    ListView decode(const EncodedList& list);
    MapView decode(const EncodedMap& map);

    // The copy of an item staged for a list, and of a tagged cell holding it
    ListBuffer<>::ListItemVariant ownItem(const ListBuffer<>::ListItemVariant& item);
    CellView ownCell(ListBuffer<>::ListItemVariant& item);

    // A tagged cell holding the item, its list, map or text left where the item views it: the
    // cell is valid for as long as what the item views is
    CellView cellOf(const ListBuffer<>::ListItemVariant& item);

    // Copy the views of rows [firstRow, end) of a column in, whatever its kind: a constant
    // is copied whole, and a column of values is left as it is
    void ownColumnRows(Column* column, size_t firstRow);

    // The copy of a column element: a view is copied in, and any other value is its own
    // copy already
    template <typename ElementType>
    ElementType ownElement(const ElementType& element) {
        if constexpr (NLViewElement<ElementType>) {
            return own(element);
        } else {
            return element;
        }
    }

    // Copy in the view a row of a column of views holds, if it holds one
    template <typename ColumnType>
    void ownRow(ColumnType* column, size_t row) {
        if constexpr (ColumnType::IS_NULLABLE) {
            if (column->isValid(row)) {
                column->set(row, own(column->getValue(row)));
            }
        } else {
            column->set(row, own((*column)[row]));
        }
    }

    // A row holding the very view an earlier row of the run held shares that row's copy: a
    // hop or a filter repeats a row's views, and nothing they point into changes meanwhile
    template <typename ColumnType>
    void ownRows(ColumnType* column, size_t firstRow) {
        OwnedRun<typename ColumnType::UnwrappedType> run;
        ownRowsOfRun(column, firstRow, run);
    }

    // ownRows for rows appended behind rows this store owns: the first of them shares the
    // copy of the row before it when the two hold one value
    template <typename ColumnType>
    void ownAppendedRows(ColumnType* column, size_t firstRow) {
        OwnedRun<typename ColumnType::UnwrappedType> run;

        if constexpr (ColumnType::IS_NULLABLE) {
            if (firstRow > 0 && column->isValid(firstRow - 1)) {
                run.continueFrom(column->getValues()[firstRow - 1]);
            }
        } else if (firstRow > 0) {
            run.continueFrom(column->getRaw()[firstRow - 1]);
        }

        ownRowsOfRun(column, firstRow, run);
    }

    // The copy of the last view owned, which the next row reuses when it holds the same view.
    // Every view is a span or a pointer, so two equal in every byte are one value in one place.
    template <typename ElementType>
    class OwnedRun {
    public:
        // The copy the rows before the run end with. The run's first view takes it when the
        // two hold one value, wherever the view sits: the chunks of one fill that carry one
        // value then hold one copy, and rows drained in another order still repeat one view.
        void continueFrom(const ElementType& lastCopy) {
            _copy = lastCopy;
            _continues = true;
        }

        ElementType own(NLValueStore& store, const ElementType& view) {
            if constexpr (!NLViewElement<ElementType>) {
                return view;
            } else {
                static_assert(std::is_trivially_copyable_v<ElementType>);

                const bool repeats = _owned && std::memcmp(&_source, &view, sizeof(ElementType)) == 0;
                if (!repeats) {
                    const bool takesLastCopy = _continues && !_owned && viewSameValue(_copy, view);
                    if (!takesLastCopy) {
                        _copy = store.ownElement(view);
                    }

                    _source = view;
                    _owned = true;
                }

                return _copy;
            }
        }

    private:
        ElementType _source {};
        ElementType _copy {};
        bool _owned {false};
        bool _continues {false};
    };

    // The values copied in since the last clear
    size_t getValueCount() const { return _valueCount; }

    // The bytes of the values copied in since the last clear
    size_t getByteCount() const;

    void clear();

    // Empty the store as clear() does, then free what it holds
    void release();

    const ListSlotStorage& getHandles() const { return _handles; }

private:
    size_t _valueCount {0};
    std::unique_ptr<StringBuffer> _strings;
    std::unique_ptr<ListContainer::EmbeddingBuffer> _embeddings;
    std::unique_ptr<ListContainer::PathBuffer> _paths;
    std::unique_ptr<ListContainer> _lists;
    ListTable* _runTable {nullptr};
    size_t _runTableByteCount {0};
    ListSlotStorage _handles;

    StringBuffer& getStrings();
    ListContainer::EmbeddingBuffer& getEmbeddings();
    ListContainer::PathBuffer& getPaths();
    ListContainer& getLists();

    template <typename ColumnType>
    void ownRowsOfRun(ColumnType* column, size_t firstRow, OwnedRun<typename ColumnType::UnwrappedType>& run) {
        const size_t rowCount = column->size();

        if constexpr (ColumnType::IS_NULLABLE) {
            auto& values = column->getValues();

            for (size_t row = firstRow; row < rowCount; row++) {
                if (column->isValid(row)) {
                    values[row] = run.own(*this, values[row]);
                }
            }
        } else {
            auto& rowValues = column->getRaw();

            for (size_t row = firstRow; row < rowCount; row++) {
                rowValues[row] = run.own(*this, rowValues[row]);
            }
        }
    }
};

// The two stores a running value is copied into - a min/max extreme, a reduce
// accumulator. A replaced value leaves its copy behind in the active store; once the
// copies outnumber twice the live values, the live ones are copied into the spare store,
// emptied first, and the stores flip, so memory follows the values kept rather than the
// rows folded.
class NLCompactingValueStore {
public:
    NLValueStore& getActive() { return _stores[_active]; }

    bool needsCompaction(size_t liveCount) const;

    NLValueStore& getSpare();

    // Empty the active store and make the spare one active
    void flip();

    void clear();

    std::span<NLValueStore, 2> getStores() { return _stores; }

private:
    NLValueStore _stores[2];
    size_t _active {0};
};

}
