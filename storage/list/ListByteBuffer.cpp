#include "ListByteBuffer.h"

#include <type_traits>

#include "CellView.h"
#include "PathView.h"
#include "ListView.h"
#include "map/MapView.h"

#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

using namespace db;

template <size_t N>
ListByteBuffer<N>::ListByteBuffer() {
}

template <size_t N>
ListByteBuffer<N>::~ListByteBuffer() {
}

template <size_t N>
void ListByteBuffer<N>::reserveContiguous(size_t numBytes) {
    _bytes.reserveContiguous(numBytes);
}

template <size_t N>
std::byte* ListByteBuffer<N>::reserveAndCommit(size_t numBytes) {
    _bytes.reserveContiguous(numBytes);

    std::byte* startPtr = _bytes.nextPtr();
    _bytes.commit(numBytes);

    return startPtr;
}

template <size_t N>
template <typename T>
CellView ListByteBuffer<N>::write(CellTag tag, const T& val) {
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(_tagSize == 1, "Tag size changed");

    std::byte* startPtr = _bytes.nextPtr();

    std::memcpy(startPtr, &tag, _tagSize);
    std::memcpy(startPtr + _tagSize, &val, sizeof(val));
    _bytes.commit(_tagSize + sizeof(val));

    return CellView {startPtr};
}

template <size_t N>
void ListByteBuffer<N>::clear() {
    _bytes.clear();
}

template <size_t N>
void ListByteBuffer<N>::release() {
    _bytes.release();
}

namespace db {
template class ListByteBuffer<>;
template CellView ListByteBuffer<>::write(CellTag, const types::Int64::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::UInt64::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::Double::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::Bool::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::String::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::Embedding::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const ListView&);
template CellView ListByteBuffer<>::write(CellTag, const PropertyNull&);
template CellView ListByteBuffer<>::write(CellTag, const NodeID&);
template CellView ListByteBuffer<>::write(CellTag, const EdgeID&);
template CellView ListByteBuffer<>::write(CellTag, const types::DateTime::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const types::Duration::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const MapView&);
template CellView ListByteBuffer<>::write(CellTag, const PathView&);
template CellView ListByteBuffer<>::write(CellTag, const types::Point::Primitive&);
template CellView ListByteBuffer<>::write(CellTag, const LabelID&);
template CellView ListByteBuffer<>::write(CellTag, const EdgeTypeID&);
template CellView ListByteBuffer<>::write(CellTag, const PropertyTypeID&);
template CellView ListByteBuffer<>::write(CellTag, const ValueType&);
}
