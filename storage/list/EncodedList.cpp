#include "EncodedList.h"

#include <string.h>

#include "CellTag.h"
#include "ListContainer.h"
#include "CellView.h"

#include "map/EncodedMap.h"
#include "map/MapContainer.h"

#include "ID.h"
#include "PathView.h"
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

void encodeList(ListView list, std::vector<std::byte>& out);

void encodeElement(CellView element, std::vector<std::byte>& out) {
    const CellTag tag = element.getTag();
    appendValue(out, tag);

    switch (tag) {
        case CellTag::Int:
            appendValue(out, element.getAs<types::Int64::Primitive>());
        break;
        case CellTag::UInt:
            appendValue(out, element.getAs<types::UInt64::Primitive>());
        break;
        case CellTag::Double:
            appendValue(out, element.getAs<types::Double::Primitive>());
        break;
        case CellTag::Bool:
            appendValue(out, element.getAs<types::Bool::Primitive>());
        break;
        case CellTag::NodeID:
            appendValue(out, element.getAs<NodeID>());
        break;
        case CellTag::EdgeID:
            appendValue(out, element.getAs<EdgeID>());
        break;
        case CellTag::DateTime:
            appendValue(out, element.getAs<types::DateTime::Primitive>());
        break;
        case CellTag::Duration:
            appendValue(out, element.getAs<types::Duration::Primitive>());
        break;
        case CellTag::Point:
            appendValue(out, element.getAs<types::Point::Primitive>());
        break;
        case CellTag::LabelID:
            appendValue(out, element.getAs<LabelID>());
        break;
        case CellTag::EdgeTypeID:
            appendValue(out, element.getAs<EdgeTypeID>());
        break;
        case CellTag::PropertyTypeID:
            appendValue(out, element.getAs<PropertyTypeID>());
        break;
        case CellTag::ValueType:
            appendValue(out, element.getAs<ValueType>());
        break;
        case CellTag::Null:
        break;
        case CellTag::String: {
            const types::String::Primitive value = element.getAs<types::String::Primitive>();
            appendValue<uint64_t>(out, value.size());
            appendBytes(out, value.data(), value.size());
        }
        break;
        case CellTag::Embedding: {
            const types::Embedding::Primitive value = element.getAs<types::Embedding::Primitive>();
            appendValue<uint64_t>(out, value.size());
            appendBytes(out, value.data(), value.size_bytes());
        }
        break;
        case CellTag::ListView:
            encodeList(element.getAs<ListView>(), out);
        break;
        case CellTag::MapView: {
            const EncodedMap map(element.getAs<MapView>());
            appendValue<uint64_t>(out, map.byteSize());
            appendBytes(out, map.bytes().data(), map.byteSize());
        }
        break;
        case CellTag::Path: {
            const std::span<const uint64_t> ids = element.getAs<PathView>().getIDs();
            appendValue<uint64_t>(out, ids.size());
            appendBytes(out, ids.data(), ids.size_bytes());
        }
        break;
        case CellTag::INVALID:
            throw FatalException("Cannot encode a list element with an invalid type tag");
        break;
    }
}

void encodeList(ListView list, std::vector<std::byte>& out) {
    appendValue<uint64_t>(out, list.size());

    for (const CellView element : list) {
        encodeElement(element, out);
    }
}

/**
 * @brief Reads back what the functions above wrote, storing every list it walks - the
 * nested ones first - in the container the elements of the enclosing list then reference.
 */
class ListDecoder {
public:
    ListDecoder(std::span<const std::byte> bytes, ListContainer& container)
        : _bytes(bytes),
        _container(container)
    {
    }

    ListView decode() {
        const ListView list = decodeList();
        throwIfUnread();

        return list;
    }

    ListView decodeList() {
        const uint64_t count = readCount(MIN_ELEMENT_SIZE);

        std::vector<ListContainer::ListItemVariant> elements;
        elements.reserve(count);

        for (uint64_t i = 0; i < count; i++) {
            elements.push_back(decodeElement());
        }

        return _container.insertOwned(elements);
    }

private:
    std::span<const std::byte> _bytes;
    ListContainer& _container;
    size_t _offset {0};

    static constexpr size_t MIN_ELEMENT_SIZE = sizeof(CellTag);

    [[noreturn]] static void throwCorrupt() {
        throw CorruptEncodingException("Corrupt encoded list");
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

    /// Hands back a span of the encoded bytes themselves, which the element's decode copies
    /// into the container's buffers
    std::span<const std::byte> readPayload(size_t size) {
        if (size > getRemainingBytes()) {
            throwCorrupt();
        }

        const std::span<const std::byte> payload = _bytes.subspan(_offset, size);
        _offset += size;
        return payload;
    }

    ListContainer::ListItemVariant decodeElement() {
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

        ListContainer::EmbeddingBuffer& embeddings = _container.getEmbeddings();

        return embeddings.insertBytes(payload);
    }

    PathView decodePath() {
        const uint64_t count = readCount(sizeof(uint64_t));
        const std::span<const std::byte> payload = readPayload(count * sizeof(uint64_t));

        ListContainer::PathBuffer& paths = _container.getPaths();

        return paths.insertBytes(payload);
    }

    MapView decodeMap() {
        const uint64_t size = read<uint64_t>();
        const EncodedMap map(readPayload(size));

        return map.decodeInto(_container.getMaps());
    }
};

}

EncodedList::EncodedList() {
}

EncodedList::EncodedList(ListView list) {
    encodeList(list, _bytes);
}

EncodedList::EncodedList(std::span<const std::byte> bytes)
    : _bytes(bytes.begin(), bytes.end())
{
}

EncodedList::~EncodedList() {
}

EncodedList::EncodedList(const EncodedList& other)
    : _bytes(other._bytes)
{
}

EncodedList::EncodedList(EncodedList&& other) noexcept
    : _bytes(std::move(other._bytes))
{
}

EncodedList& EncodedList::operator=(const EncodedList& other) {
    _bytes = other._bytes;
    return *this;
}

EncodedList& EncodedList::operator=(EncodedList&& other) noexcept {
    _bytes = std::move(other._bytes);
    return *this;
}

ListView EncodedList::decodeInto(ListContainer& container) const {
    ListDecoder decoder(_bytes, container);
    return decoder.decode();
}

bool db::operator==(const EncodedList& lhs, const EncodedList& rhs) {
    return lhs.bytes().size() == rhs.bytes().size()
        && memcmp(lhs.bytes().data(), rhs.bytes().data(), lhs.bytes().size()) == 0;
}
