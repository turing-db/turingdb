#pragma once

#include <stddef.h>
#include <memory>
#include <span>
#include <vector>

#include "ListBuffer.h"
#include "ListView.h"

#include "buffers/SpanBuffer.h"
#include "buffers/StringBuffer.h"

#include "metadata/PropertyType.h"

#include "PathView.h"

namespace db {

class DataPartMerger;
class MapContainer;

/**
 * @brief Owning store of list values, holding one @ref ListView per stored list.
 *
 * A @ref ListBuffer on its own does not own a list: a string or embedding element keeps
 * only a view of its payload, and a list handed over by a query points into buffers that
 * query frees. Everything that enters here is copied into buffers this container owns -
 * payloads into @ref _strings, @ref _embeddings and @ref _paths, nested lists recursively - so the
 * views it hands out stay valid for as long as it does, as @ref StringContainer's and
 * @ref EmbeddingContainer's do for theirs.
 */
class ListContainer {
public:
    friend DataPartMerger;

    using ListItemVariant = ListBuffer<>::ListItemVariant;
    using ViewVector = std::vector<ListView>;
    using EmbeddingBuffer = SpanBuffer<float, types::Embedding::Primitive>;
    using PathBuffer = SpanBuffer<uint64_t, PathView>;

    ListContainer();
    ~ListContainer();

    ListContainer(const ListContainer&) = delete;
    ListContainer& operator=(const ListContainer&) = delete;
    ListContainer(ListContainer&& other) noexcept;
    ListContainer& operator=(ListContainer&& other) noexcept;

    /// Copies @param list into this container and stores it as the next value
    void alloc(ListView list);

    /**
     * @brief Copies @param elements into this container and returns a view of them,
     * without storing that view as a value of its own.
     *
     * String and embedding payloads are copied in; a nested @ref ListView element must
     * already have been returned by this container, and a @ref MapView element by
     * @ref getMaps, so build a list depth-first.
     */
    ListView insert(std::span<const ListItemVariant> elements);

    /// As @ref insert, leaving the payloads where the elements view them: the view returned
    /// is valid for as long as they are, which this container's own buffers are
    ListView insertOwned(std::span<const ListItemVariant> elements);

    /// As @ref insert, for one element stored as a cell in no list
    CellView insertCell(const ListItemVariant& element);

    /// As @ref insertOwned, for one element stored as a cell in no list
    CellView insertOwnedCell(const ListItemVariant& element);

    /// Stores an already-owned view, as returned by @ref insert, as the next value
    void append(ListView list);

    /// Copies @param list into this container and returns a view of the copy, without
    /// storing that view as a value of its own
    ListView copy(ListView list);

    /// Copies @param element into this container and returns a view of the copy
    CellView copy(CellView element);

    /// The store the map elements of this container's lists live in, created on first use
    MapContainer& getMaps();

    StringBuffer& getStrings();
    EmbeddingBuffer& getEmbeddings();
    PathBuffer& getPaths();

    const ListView& getView(size_t index) const { return _views[index]; }

    size_t size() const { return _views.size(); }

    const ViewVector& get() const { return _views; }

    ViewVector::const_iterator begin() const { return _views.begin(); }
    ViewVector::const_iterator end() const { return _views.end(); }

    void clear();

    // The bytes of every value the container holds, its views included
    size_t getByteCount() const;

private:
    std::unique_ptr<ListBuffer<>> _lists;
    std::unique_ptr<StringBuffer> _strings;
    std::unique_ptr<EmbeddingBuffer> _embeddings;
    std::unique_ptr<PathBuffer> _paths;
    std::unique_ptr<MapContainer> _maps;
    ViewVector _views;

    ListBuffer<>& getListBuffer();

    ListItemVariant own(const ListItemVariant& element);
    ListItemVariant ownedItem(CellView element);
};

}
