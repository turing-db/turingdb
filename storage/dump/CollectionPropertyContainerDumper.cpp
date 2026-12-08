#include "PropertyContainerDumper.h"

#include <stdint.h>
#include <algorithm>
#include <span>

#include "GraphDumpHelper.h"
#include "PropertyContainerDumpConstants.h"

#include "list/EncodedList.h"
#include "map/EncodedMap.h"

using namespace db;

template <CollectionSupportedType T>
CollectionPropertyContainerDumper<T>::CollectionPropertyContainerDumper(fs::FilePageWriter& writer)
    : _writer(writer)
{
}

template <CollectionSupportedType T>
CollectionPropertyContainerDumper<T>::~CollectionPropertyContainerDumper() {
}

template <CollectionSupportedType T>
DumpResult<void> CollectionPropertyContainerDumper<T>::dump(const TypedPropertyContainer<T>& props) {
    Profile profile("CollectionPropertyContainerDumper::dump");

    const uint64_t propCount = props.size();

    // A list or a map has no fixed width, so the values go out as one byte stream of
    // [length][encoded value] records rather than as a strided array. The stream is built
    // up front because its total size is part of the metadata page, which is written
    // first.
    std::vector<std::byte> stream;
    for (const typename T::Primitive value : props.all()) {
        const typename T::OwningPrimitive encoded(value);
        const std::span<const std::byte> bytes = encoded.bytes();

        const uint64_t length = bytes.size();
        const std::byte* lengthBytes = reinterpret_cast<const std::byte*>(&length);
        stream.insert(stream.end(), lengthBytes, lengthBytes + sizeof(length));
        stream.insert(stream.end(), bytes.begin(), bytes.end());
    }

    const uint64_t totalBytes = stream.size();

    const size_t idStride = sizeof(EntityID::Type);
    const size_t headerStride = sizeof(uint64_t);
    const size_t idCountPerPage = (DumpConfig::PAGE_SIZE - headerStride) / idStride;
    const size_t bytesPerPage = DumpConfig::PAGE_SIZE - headerStride;

    const uint64_t idPageCount = GraphDumpHelper::getPageCountForItems(propCount, idCountPerPage);
    const uint64_t bytePageCount = GraphDumpHelper::getPageCountForItems(totalBytes, bytesPerPage);
    const uint64_t nullCount = props.nullIds().size();
    const uint64_t nullPageCount = GraphDumpHelper::getPageCountForItems(nullCount, idCountPerPage);

    GraphDumpHelper::writeFileHeader(_writer);
    _writer.writeToCurrentPage(T::_valueType);
    _writer.writeToCurrentPage(propCount);
    _writer.writeToCurrentPage(totalBytes);
    _writer.writeToCurrentPage(idPageCount);
    _writer.writeToCurrentPage(bytePageCount);
    _writer.writeToCurrentPage(nullCount);
    _writer.writeToCurrentPage(nullPageCount);

    {
        // IDs
        const size_t remainder = propCount % idCountPerPage;
        const auto& ids = props.ids();

        // See the TrivialPropertyContainerDumper IDs section: pages of IDs are written
        // straight from the ID array, layout pinned in PropertyContainerDumpConstants.h.
        const uint8_t* idBytes = reinterpret_cast<const uint8_t*>(ids.data());

        size_t offset = 0;
        for (size_t i = 0; i < idPageCount; i++) {
            _writer.nextPage();

            const bool isLastPage = (i == idPageCount - 1);
            const size_t countInPage = isLastPage
                                         ? (remainder == 0 ? idCountPerPage : remainder)
                                         : idCountPerPage;

            _writer.writeToCurrentPage(countInPage);
            _writer.writeToCurrentPage(std::span {idBytes + offset * idStride, countInPage * idStride});

            offset += countInPage;
        }
    }

    {
        // Encoded values
        const size_t remainder = totalBytes % bytesPerPage;

        size_t offset = 0;
        for (size_t i = 0; i < bytePageCount; i++) {
            _writer.nextPage();

            const bool isLastPage = (i == bytePageCount - 1);
            const size_t countInPage = isLastPage
                                         ? (remainder == 0 ? bytesPerPage : remainder)
                                         : bytesPerPage;

            _writer.writeToCurrentPage(countInPage);
            _writer.writeToCurrentPage(std::span {reinterpret_cast<const uint8_t*>(stream.data()) + offset, countInPage});

            offset += countInPage;
        }
    }

    GraphDumpHelper::writeEntityIDPages(_writer, props.nullIds(), idCountPerPage);

    _writer.finish();

    if (_writer.errorOccured()) {
        return DumpError::result(DumpErrorType::COULD_NOT_WRITE_PROPS, _writer.error().value());
    }

    return {};
}

template class db::CollectionPropertyContainerDumper<types::List>;
template class db::CollectionPropertyContainerDumper<types::Map>;
