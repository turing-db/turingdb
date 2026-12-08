#include "EncodedMap.h"

#include <string.h>

#include <algorithm>

#include "CellTag.h"
#include "MapContainer.h"
#include "MapEntryView.h"

#include "ID.h"
#include "PathView.h"
#include "list/EncodedList.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

#include "CorruptEncodingException.h"
#include "FatalException.h"

using namespace db;

namespace {

void appendBytes(std::vector<std::byte>& out, const void* data, size_t size) {
    const std::byte* first = static_cast<const std::byte*>(data);
    out.insert(out.end(), first, first + size);
}

template <typename T>
void appendValue(std::vector<std::byte>& out, const T& value) {
    appendBytes(out, &value, sizeof(T));
}

void encodeMap(MapView map, std::vector<std::byte>& out);

void encodeValue(MapEntryView entry, std::vector<std::byte>& out) {
    const CellTag tag = entry.getValue().getTag();
    appendValue(out, tag);

    switch (tag) {
        case CellTag::Int:
            appendValue(out, entry.getValue().getAs<types::Int64::Primitive>());
        break;
        case CellTag::UInt:
            appendValue(out, entry.getValue().getAs<types::UInt64::Primitive>());
        break;
        case CellTag::Double:
            appendValue(out, entry.getValue().getAs<types::Double::Primitive>());
        break;
        case CellTag::Bool:
            appendValue(out, entry.getValue().getAs<types::Bool::Primitive>());
        break;
        case CellTag::NodeID:
            appendValue(out, entry.getValue().getAs<NodeID>());
        break;
        case CellTag::EdgeID:
            appendValue(out, entry.getValue().getAs<EdgeID>());
        break;
        case CellTag::DateTime:
            appendValue(out, entry.getValue().getAs<types::DateTime::Primitive>());
        break;
        case CellTag::Duration:
            appendValue(out, entry.getValue().getAs<types::Duration::Primitive>());
        break;
        case CellTag::Point:
            appendValue(out, entry.getValue().getAs<types::Point::Primitive>());
        break;
        case CellTag::LabelID:
            appendValue(out, entry.getValue().getAs<LabelID>());
        break;
        case CellTag::EdgeTypeID:
            appendValue(out, entry.getValue().getAs<EdgeTypeID>());
        break;
        case CellTag::PropertyTypeID:
            appendValue(out, entry.getValue().getAs<PropertyTypeID>());
        break;
        case CellTag::ValueType:
            appendValue(out, entry.getValue().getAs<ValueType>());
        break;
        case CellTag::Null:
        break;
        case CellTag::String: {
            const types::String::Primitive value = entry.getValue().getAs<types::String::Primitive>();
            appendValue<uint64_t>(out, value.size());
            appendBytes(out, value.data(), value.size());
        }
        break;
        case CellTag::Embedding: {
            const types::Embedding::Primitive value = entry.getValue().getAs<types::Embedding::Primitive>();
            appendValue<uint64_t>(out, value.size());
            appendBytes(out, value.data(), value.size_bytes());
        }
        break;
        case CellTag::ListView: {
            const EncodedList list(entry.getValue().getAs<ListView>());
            appendValue<uint64_t>(out, list.byteSize());
            appendBytes(out, list.bytes().data(), list.byteSize());
        }
        break;
        case CellTag::MapView:
            encodeMap(entry.getValue().getAs<MapView>(), out);
        break;
        case CellTag::Path: {
            const std::span<const uint64_t> ids = entry.getValue().getAs<PathView>().getIDs();
            appendValue<uint64_t>(out, ids.size());
            appendBytes(out, ids.data(), ids.size_bytes());
        }
        break;
        case CellTag::INVALID:
            throw FatalException("Cannot encode a map entry with an invalid type tag");
        break;
    }
}

void encodeEntries(std::span<const MapEntryView> entries, std::vector<std::byte>& out) {
    appendValue<uint64_t>(out, entries.size());

    for (const MapEntryView entry : entries) {
        const std::string_view key = entry.getKey();
        appendValue<uint64_t>(out, key.size());
        appendBytes(out, key.data(), key.size());

        encodeValue(entry, out);
    }
}

void encodeMap(MapView map, std::vector<std::byte>& out) {
    const auto keyLess = [](const MapEntryView lhs, const MapEntryView rhs) {
        return lhs.getKey() < rhs.getKey();
    };

    const std::span<const MapEntryView> entries = map.entries();
    if (std::ranges::is_sorted(entries, keyLess)) {
        encodeEntries(entries, out);
    } else {
        std::vector<MapEntryView> sorted(entries.begin(), entries.end());
        std::ranges::stable_sort(sorted, keyLess);

        encodeEntries(sorted, out);
    }
}

/**
 * @brief Reads back what the functions above wrote, storing every map it walks - the
 * nested ones first - in the container the entries of the enclosing map then reference.
 */
class MapDecoder {
public:
    MapDecoder(std::span<const std::byte> bytes, MapContainer& container)
        : _bytes(bytes),
        _container(container)
    {
    }

    MapView decode() {
        const MapView map = decodeMap();
        throwIfUnread();

        return map;
    }

    MapView decodeMap() {
        const uint64_t count = readCount(MIN_ENTRY_SIZE);

        std::vector<MapContainer::MapKeyValuePair> entries;
        entries.reserve(count);

        for (uint64_t i = 0; i < count; i++) {
            const std::string_view key = decodeString();
            entries.push_back({key, decodeValue()});
        }

        return _container.insertOwned(entries);
    }

private:
    std::span<const std::byte> _bytes;
    MapContainer& _container;
    size_t _offset {0};

    static constexpr size_t MIN_ENTRY_SIZE = sizeof(uint64_t) + sizeof(CellTag);

    [[noreturn]] static void throwCorrupt() {
        throw CorruptEncodingException("Corrupt encoded map");
    }

    size_t getRemainingBytes() const {
        return _bytes.size() - _offset;
    }

    void throwIfUnread() const {
        if (getRemainingBytes() != 0) {
            throwCorrupt();
        }
    }

    uint64_t readCount(size_t itemSize) {
        const uint64_t count = read<uint64_t>();
        if (count > getRemainingBytes() / itemSize) {
            throwCorrupt();
        }

        return count;
    }

    template <typename T>
    T read() {
        T value {};
        readBytes(&value, sizeof(T));
        return value;
    }

    void readBytes(void* destination, size_t size) {
        if (size > getRemainingBytes()) {
            throwCorrupt();
        }

        memcpy(destination, _bytes.data() + _offset, size);
        _offset += size;
    }

    std::span<const std::byte> readPayload(size_t size) {
        if (size > getRemainingBytes()) {
            throwCorrupt();
        }

        const std::span<const std::byte> payload = _bytes.subspan(_offset, size);
        _offset += size;
        return payload;
    }

    MapBuffer<>::MapItemVariant decodeValue() {
        const CellTag tag = read<CellTag>();

        switch (tag) {
            case CellTag::Int:
                return read<types::Int64::Primitive>();
            break;
            case CellTag::UInt:
                return read<types::UInt64::Primitive>();
            break;
            case CellTag::Double:
                return read<types::Double::Primitive>();
            break;
            case CellTag::Bool:
                return readBool();
            break;
            case CellTag::NodeID:
                return read<NodeID>();
            break;
            case CellTag::EdgeID:
                return read<EdgeID>();
            break;
            case CellTag::DateTime:
                return read<types::DateTime::Primitive>();
            break;
            case CellTag::Duration:
                return read<types::Duration::Primitive>();
            break;
            case CellTag::Point:
                return read<types::Point::Primitive>();
            break;
            case CellTag::LabelID:
                return read<LabelID>();
            break;
            case CellTag::EdgeTypeID:
                return read<EdgeTypeID>();
            break;
            case CellTag::PropertyTypeID:
                return read<PropertyTypeID>();
            break;
            case CellTag::ValueType:
                return read<ValueType>();
            break;
            case CellTag::Null:
                return PropertyNull {};
            break;
            case CellTag::String:
                return decodeString();
            break;
            case CellTag::Embedding:
                return decodeEmbedding();
            break;
            case CellTag::ListView:
                return decodeList();
            break;
            case CellTag::MapView:
                return decodeMap();
            break;
            case CellTag::Path:
                return decodePath();
            break;
            case CellTag::INVALID:
            break;
        }

        throwCorrupt();
    }

    types::Bool::Primitive readBool() {
        static_assert(sizeof(types::Bool::Primitive) == sizeof(uint8_t));

        const uint8_t byte = read<uint8_t>();
        if (byte > 1) {
            throwCorrupt();
        }

        return types::Bool::Primitive {byte == 1};
    }

    types::String::Primitive decodeString() {
        const uint64_t size = read<uint64_t>();
        const std::span<const std::byte> payload = readPayload(size);
        const std::string_view string {reinterpret_cast<const char*>(payload.data()), size};

        StringBuffer& strings = _container.getStrings();

        return strings.insert(string);
    }

    types::Embedding::Primitive decodeEmbedding() {
        const uint64_t count = readCount(sizeof(float));
        const std::span<const std::byte> payload = readPayload(count * sizeof(float));

        MapContainer::EmbeddingBuffer& embeddings = _container.getEmbeddings();

        return embeddings.insertBytes(payload);
    }

    PathView decodePath() {
        const uint64_t count = readCount(sizeof(uint64_t));
        const std::span<const std::byte> payload = readPayload(count * sizeof(uint64_t));

        MapContainer::PathBuffer& paths = _container.getPaths();

        return paths.insertBytes(payload);
    }

    ListView decodeList() {
        const uint64_t size = read<uint64_t>();
        const EncodedList list(readPayload(size));

        return list.decodeInto(_container.getLists());
    }
};

}

EncodedMap::EncodedMap() {
}

EncodedMap::EncodedMap(MapView map) {
    encodeMap(map, _bytes);
}

EncodedMap::EncodedMap(std::span<const std::byte> bytes)
    : _bytes(bytes.begin(), bytes.end())
{
}

EncodedMap::~EncodedMap() {
}

EncodedMap::EncodedMap(const EncodedMap& other)
    : _bytes(other._bytes)
{
}

EncodedMap::EncodedMap(EncodedMap&& other) noexcept
    : _bytes(std::move(other._bytes))
{
}

EncodedMap& EncodedMap::operator=(const EncodedMap& other) {
    _bytes = other._bytes;
    return *this;
}

EncodedMap& EncodedMap::operator=(EncodedMap&& other) noexcept {
    _bytes = std::move(other._bytes);
    return *this;
}

MapView EncodedMap::decodeInto(MapContainer& container) const {
    MapDecoder decoder(_bytes, container);
    return decoder.decode();
}

bool db::operator==(const EncodedMap& lhs, const EncodedMap& rhs) {
    return lhs.bytes().size() == rhs.bytes().size()
        && memcmp(lhs.bytes().data(), rhs.bytes().data(), lhs.bytes().size()) == 0;
}
