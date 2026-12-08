#include "PropertyContainerLoader.h"

#include <string.h>
#include <algorithm>

#include "DumpConfig.h"
#include "GraphDumpHelper.h"

#include "CorruptEncodingException.h"
#include "list/EncodedList.h"
#include "map/EncodedMap.h"

using namespace db;

template <CollectionSupportedType T>
CollectionPropertyContainerLoader<T>::CollectionPropertyContainerLoader(fs::FilePageReader& reader)
    : _reader(reader)
{
}

template <CollectionSupportedType T>
CollectionPropertyContainerLoader<T>::~CollectionPropertyContainerLoader() {
}

template <CollectionSupportedType T>
DumpResult<std::unique_ptr<PropertyContainer>> CollectionPropertyContainerLoader<T>::load() {
    Profile profile("CollectionPropertyContainerLoader::load");

    _reader.nextPage();

    if (_reader.errorOccured()) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS, _reader.error().value());
    }

    auto it = _reader.begin();

    if (it.remainingBytes() != DumpConfig::PAGE_SIZE) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
    }

    if (auto res = GraphDumpHelper::checkFileHeader(it); !res) {
        return res.get_unexpected();
    }

    const ValueType valueType = it.get<ValueType>();
    const uint64_t propCount = it.get<uint64_t>();
    const uint64_t totalBytes = it.get<uint64_t>();
    const uint64_t idPageCount = it.get<uint64_t>();
    const uint64_t bytePageCount = it.get<uint64_t>();
    const uint64_t nullCount = it.get<uint64_t>();
    const uint64_t nullPageCount = it.get<uint64_t>();

    if (valueType != T::_valueType) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
    }

    std::unique_ptr<TypedPropertyContainer<T>> container = std::make_unique<TypedPropertyContainer<T>>();

    if (auto res = GraphDumpHelper::loadPages(_reader, idPageCount, propCount, container->_ids, DumpErrorType::COULD_NOT_READ_PROPS); !res) {
        return res.get_unexpected();
    }

    std::vector<std::byte> stream;

    if (auto res = GraphDumpHelper::loadPages(_reader, bytePageCount, totalBytes, stream, DumpErrorType::COULD_NOT_READ_PROPS); !res) {
        return res.get_unexpected();
    }

    auto& values = container->_values;
    size_t recordOffset = 0;

    for (size_t i = 0; i < propCount; i++) {
        if (sizeof(uint64_t) > stream.size() - recordOffset) {
            return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
        }

        uint64_t length = 0;
        memcpy(&length, stream.data() + recordOffset, sizeof(uint64_t));
        recordOffset += sizeof(uint64_t);

        if (length > stream.size() - recordOffset) {
            return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
        }

        const typename T::OwningPrimitive encoded(std::span<const std::byte> {stream.data() + recordOffset, length});

        try {
            values.append(encoded.decodeInto(values));
        } catch (const CorruptEncodingException&) {
            return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
        }

        recordOffset += length;
    }

    if (recordOffset != stream.size()) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_PROPS);
    }

    if (auto res = GraphDumpHelper::loadPages(_reader, nullPageCount, nullCount, container->_nullIds, DumpErrorType::COULD_NOT_READ_PROPS); !res) {
        return res.get_unexpected();
    }

    // Reconstruct the entity ID -> index map; it is not dumped. Nulls go in after the
    // values, as sort() does, so a null wins for an ID carrying both
    auto& entityIndexMap = container->_entityIndexMap;
    const auto& ids = container->_ids;
    const auto& nullIds = container->_nullIds;
    entityIndexMap.reserve(ids.size() + nullIds.size());
    for (size_t i = 0; i < ids.size(); i++) {
        entityIndexMap[ids[i]] = i;
    }

    for (const EntityID id : nullIds) {
        entityIndexMap[id] = container->NULL_INDEX;
    }

    container->_sorted = std::is_sorted(ids.begin(), ids.end());

    return {std::unique_ptr<PropertyContainer> {container.release()}};
}

template class db::CollectionPropertyContainerLoader<types::List>;
template class db::CollectionPropertyContainerLoader<types::Map>;
