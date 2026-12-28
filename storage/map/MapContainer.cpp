#include "MapContainer.h"

#include <algorithm>
#include <string_view>
#include <variant>

#include "MapEntryView.h"
#include "CellUtils.h"

using namespace db;

namespace {

void writeEntry(MapWriteCursor& cursor, const MapBuffer<>::MapKeyValuePair& entry) {
    const auto write = [&cursor](const auto& value) {
        using T = std::decay_t<decltype(value)>;

        cursor.writeValue(TypeToCellTag<T>::Tag, value);
    };

    cursor.writeKey(entry.key);
    std::visit(write, entry.value);
}

}

MapContainer::MapContainer()
{
}

MapContainer::~MapContainer() {
}

MapContainer::MapContainer(MapContainer&& other) noexcept
    : _maps(std::move(other._maps)),
    _strings(std::move(other._strings)),
    _embeddings(std::move(other._embeddings)),
    _paths(std::move(other._paths)),
    _lists(std::move(other._lists)),
    _views(std::move(other._views))
{
}

MapContainer& MapContainer::operator=(MapContainer&& other) noexcept {
    _maps = std::move(other._maps);
    _strings = std::move(other._strings);
    _embeddings = std::move(other._embeddings);
    _paths = std::move(other._paths);
    _lists = std::move(other._lists);
    _views = std::move(other._views);
    return *this;
}

void MapContainer::alloc(MapView map) {
    append(copy(map));
}

MapView MapContainer::insert(std::span<const MapKeyValuePair> entries) {
    std::vector<MapKeyValuePair> owned;
    owned.reserve(entries.size());

    for (const MapKeyValuePair& entry : entries) {
        owned.push_back(own(entry));
    }

    return insertOwned(owned);
}

MapView MapContainer::insertOwned(std::span<MapKeyValuePair> entries) {
    const auto byKey = [](const MapKeyValuePair& lhs, const MapKeyValuePair& rhs) {
        return lhs.key < rhs.key;
    };

    if (!std::is_sorted(entries.begin(), entries.end(), byKey)) {
        std::stable_sort(entries.begin(), entries.end(), byKey);
    }

    return getMapBuffer().insert(entries);
}

void MapContainer::append(MapView map) {
    _views.push_back(map);
}

void MapContainer::clear() {
    if (_maps) {
        _maps->clear();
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
    _lists.clear();
    _views.clear();
}

size_t MapContainer::getByteCount() const {
    size_t bytes = _views.size() * sizeof(MapView) + _lists.getByteCount();

    if (_maps) {
        bytes += _maps->getByteCount();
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

    return bytes;
}

MapView MapContainer::copy(MapView map) {
    bool sorted = true;
    size_t valueBytes = 0;
    std::string_view previousKey;

    for (const MapEntryView entry : map) {
        const std::string_view key = entry.getKey();
        sorted = sorted && previousKey <= key;
        previousKey = key;

        valueBytes += elementValueSize(entry.getValue());
    }

    if (!sorted) {
        std::vector<MapKeyValuePair> entries;
        entries.reserve(map.size());

        for (const MapEntryView entry : map) {
            entries.push_back(own(ownedEntry(entry)));
        }

        return insertOwned(entries);
    }

    MapWriteCursor cursor = getMapBuffer().reserveMap(map.size(), valueBytes);
    for (const MapEntryView entry : map) {
        writeEntry(cursor, own(ownedEntry(entry)));
    }

    return cursor.getView();
}

MapContainer::MapKeyValuePair MapContainer::ownedEntry(MapEntryView entry) {
    const auto asVariant = [this]<typename T>(const CellView value) -> MapBuffer<>::MapItemVariant {
        if constexpr (std::same_as<T, MapView>) {
            return copy(value.getAs<MapView>());
        } else if constexpr (std::same_as<T, ListView>) {
            return _lists.copy(value.getAs<ListView>());
        } else {
            return value.getAs<T>();
        }
    };

    const CellView value = entry.getValue();

    return {entry.getKey(), CellTagDispatcher {value.getTag()}.execute(asVariant, value)};
}

StringBuffer& MapContainer::getStrings() {
    if (!_strings) {
        _strings = std::make_unique<StringBuffer>();
    }

    return *_strings;
}

MapContainer::EmbeddingBuffer& MapContainer::getEmbeddings() {
    if (!_embeddings) {
        _embeddings = std::make_unique<EmbeddingBuffer>();
    }

    return *_embeddings;
}

MapContainer::PathBuffer& MapContainer::getPaths() {
    if (!_paths) {
        _paths = std::make_unique<PathBuffer>();
    }

    return *_paths;
}

MapBuffer<>& MapContainer::getMapBuffer() {
    if (!_maps) {
        _maps = std::make_unique<MapBuffer<>>();
    }

    return *_maps;
}

MapContainer::MapKeyValuePair MapContainer::own(const MapKeyValuePair& entry) {
    const auto copyPayload = [this](const auto& value) -> MapBuffer<>::MapItemVariant {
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

    return {getStrings().insert(entry.key), std::visit(copyPayload, entry.value)};
}
