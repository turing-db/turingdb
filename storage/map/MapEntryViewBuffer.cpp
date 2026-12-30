#include "MapEntryViewBuffer.h"

using namespace db;

template <size_t N>
MapEntryViewBuffer<N>::MapEntryViewBuffer() {
}

template <size_t N>
MapEntryViewBuffer<N>::~MapEntryViewBuffer() {
}

template <size_t N>
void MapEntryViewBuffer<N>::reserveContiguous(size_t numViews) {
    _views.reserveContiguous(numViews);
}

template <size_t N>
void MapEntryViewBuffer<N>::write(MapEntryView view) {
    *_views.nextPtr() = view;
    _views.commit(1);
}

template <size_t N>
MapEntryView* MapEntryViewBuffer<N>::reserveAndCommit(size_t numViews) {
    _views.reserveContiguous(numViews);

    MapEntryView* startPtr = _views.nextPtr();
    _views.commit(numViews);

    return startPtr;
}

template <size_t N>
void MapEntryViewBuffer<N>::clear() {
    _views.clear();
}

template <size_t N>
void MapEntryViewBuffer<N>::release() {
    _views.release();
}

namespace db {
template class MapEntryViewBuffer<>;
}
