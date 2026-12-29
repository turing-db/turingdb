#include "MapByteBuffer.h"

#include <string_view>
#include <type_traits>

#include "MapEntryView.h"
#include "MapView.h"
#include "ID.h"
#include "PathView.h"
#include "list/ListView.h"

#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

using namespace db;

template <size_t N>
MapByteBuffer<N>::MapByteBuffer() {
}

template <size_t N>
MapByteBuffer<N>::~MapByteBuffer() {
}

template <size_t N>
void MapByteBuffer<N>::reserveContiguous(size_t numBytes) {
    _bytes.reserveContiguous(numBytes);
}

template <size_t N>
std::byte* MapByteBuffer<N>::reserveAndCommit(size_t numBytes) {
    _bytes.reserveContiguous(numBytes);

    std::byte* startPtr = _bytes.nextPtr();
    _bytes.commit(numBytes);

    return startPtr;
}

template <size_t N>
template <typename T>
MapEntryView MapByteBuffer<N>::write(std::string_view key, CellTag tag, const T& val) {
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(std::is_trivially_copyable_v<std::string_view>);
    static_assert(_tagSize == 1, "Tag size changed");

    constexpr size_t keySize = sizeof(std::string_view);

    std::byte* startPtr = _bytes.nextPtr();

    std::memcpy(startPtr, &key, keySize);
    std::memcpy(startPtr + keySize, &tag, _tagSize);
    std::memcpy(startPtr + keySize + _tagSize, &val, sizeof(val));
    _bytes.commit(keySize + _tagSize + sizeof(val));

    return MapEntryView {startPtr};
}

template <size_t N>
void MapByteBuffer<N>::clear() {
    _bytes.clear();
}

template <size_t N>
void MapByteBuffer<N>::release() {
    _bytes.release();
}

namespace db {
template class MapByteBuffer<>;
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Int64::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::UInt64::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Double::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Bool::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::String::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Embedding::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const ListView&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const MapView&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const PropertyNull&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const NodeID&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const EdgeID&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::DateTime::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Duration::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const PathView&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const types::Point::Primitive&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const LabelID&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const EdgeTypeID&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const PropertyTypeID&);
template MapEntryView MapByteBuffer<>::write(std::string_view, CellTag, const ValueType&);
}
