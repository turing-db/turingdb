#include "ListContainer.h"

#include <algorithm>
#include <variant>

#include "CellView.h"
#include "CellUtils.h"

#include "map/MapContainer.h"

using namespace db;

namespace {

void writeElement(ListWriteCursor& cursor, const ListBuffer<>::ListItemVariant& element) {
    const auto write = [&cursor](const auto& value) {
        using T = std::decay_t<decltype(value)>;

        cursor.writeValue(TypeToCellTag<T>::Tag, value);
    };

    std::visit(write, element);
}

// Whether a copy takes a cell as the bytes it holds. A null is written afresh instead: the
// byte behind its tag may come raw from a decoded value, and a copy would carry it on.
bool copiesAsItsBytes(CellView element) {
    const CellTag tag = element.getTag();

    return tag != CellTag::Null && holdsItsValue(tag);
}

}

ListContainer::ListContainer()
{
}

ListContainer::~ListContainer() {
}

ListContainer::ListContainer(ListContainer&& other) noexcept
    : _lists(std::move(other._lists)),
    _strings(std::move(other._strings)),
    _embeddings(std::move(other._embeddings)),
    _paths(std::move(other._paths)),
    _maps(std::move(other._maps)),
    _views(std::move(other._views))
{
}

ListContainer& ListContainer::operator=(ListContainer&& other) noexcept {
    _lists = std::move(other._lists);
    _strings = std::move(other._strings);
    _embeddings = std::move(other._embeddings);
    _paths = std::move(other._paths);
    _maps = std::move(other._maps);
    _views = std::move(other._views);
    return *this;
}

void ListContainer::alloc(ListView list) {
    append(copy(list));
}

ListView ListContainer::insert(std::span<const ListItemVariant> elements) {
    const auto sizeOf = [](const auto& value) -> size_t { return sizeof(value); };

    size_t valueBytes = 0;
    for (const ListItemVariant& element : elements) {
        valueBytes += std::visit(sizeOf, element);
    }

    ListWriteCursor cursor = getListBuffer().reserveList(elements.size(), valueBytes);
    for (const ListItemVariant& element : elements) {
        writeElement(cursor, own(element));
    }

    return cursor.getView();
}

ListView ListContainer::insertOwned(std::span<const ListItemVariant> elements) {
    return getListBuffer().insert(elements);
}

CellView ListContainer::insertCell(const ListItemVariant& element) {
    return getListBuffer().insertCell(own(element));
}

CellView ListContainer::insertOwnedCell(const ListItemVariant& element) {
    return getListBuffer().insertCell(element);
}

void ListContainer::append(ListView list) {
    _views.push_back(list);
}

void ListContainer::clear() {
    if (_lists) {
        _lists->clear();
    }
    if (_strings) {
        _strings->clear();
    }
    if (_embeddings) {
        _embeddings->clear();
    }
    if (_paths) {
        _paths->clear();
    }
    if (_maps) {
        _maps->clear();
    }
    _views.clear();
}

size_t ListContainer::getByteCount() const {
    size_t bytes = _views.size() * sizeof(ListView);

    if (_lists) {
        bytes += _lists->getByteCount();
    }
    if (_strings) {
        bytes += _strings->getByteCount();
    }
    if (_embeddings) {
        bytes += _embeddings->getByteCount();
    }
    if (_paths) {
        bytes += _paths->getByteCount();
    }
    if (_maps) {
        bytes += _maps->getByteCount();
    }

    return bytes;
}

MapContainer& ListContainer::getMaps() {
    if (!_maps) {
        _maps = std::make_unique<MapContainer>();
    }

    return *_maps;
}

ListView ListContainer::copy(ListView list) {
    if (std::ranges::all_of(list, copiesAsItsBytes)) {
        return getListBuffer().gather(list.elements());
    }

    size_t valueBytes = 0;
    for (const CellView element : list) {
        valueBytes += elementValueSize(element);
    }

    ListWriteCursor cursor = getListBuffer().reserveList(list.size(), valueBytes);
    for (const CellView element : list) {
        writeElement(cursor, own(ownedItem(element)));
    }

    return cursor.getView();
}

CellView ListContainer::copy(CellView element) {
    if (copiesAsItsBytes(element)) {
        return getListBuffer().copyCell(element);
    }

    return insertCell(ownedItem(element));
}

ListContainer::ListItemVariant ListContainer::ownedItem(CellView element) {
    const auto asVariant = [this]<typename T>(const CellView view) -> ListItemVariant {
        if constexpr (std::same_as<T, ListView>) {
            return copy(view.getAs<ListView>());
        } else if constexpr (std::same_as<T, MapView>) {
            return getMaps().copy(view.getAs<MapView>());
        } else {
            return view.getAs<T>();
        }
    };

    const CellTagDispatcher dispatcher {element.getTag()};

    return dispatcher.execute(asVariant, element);
}

StringBuffer& ListContainer::getStrings() {
    if (!_strings) {
        _strings = std::make_unique<StringBuffer>();
    }

    return *_strings;
}

ListContainer::EmbeddingBuffer& ListContainer::getEmbeddings() {
    if (!_embeddings) {
        _embeddings = std::make_unique<EmbeddingBuffer>();
    }

    return *_embeddings;
}

ListContainer::PathBuffer& ListContainer::getPaths() {
    if (!_paths) {
        _paths = std::make_unique<PathBuffer>();
    }

    return *_paths;
}

ListBuffer<>& ListContainer::getListBuffer() {
    if (!_lists) {
        _lists = std::make_unique<ListBuffer<>>();
    }

    return *_lists;
}

ListContainer::ListItemVariant ListContainer::own(const ListItemVariant& element) {
    const auto copyPayload = [this](const auto& value) -> ListItemVariant {
        using T = std::decay_t<decltype(value)>;

        if constexpr (std::same_as<T, types::String::Primitive>) {
            return getStrings().insert(value);
        } else if constexpr (std::same_as<T, types::Embedding::Primitive>) {
            return getEmbeddings().insert(value);
        } else if constexpr (std::same_as<T, PathView>) {
            return getPaths().insert(value.getIDs());
        } else {
            return value;
        }
    };

    return std::visit(copyPayload, element);
}
