#include "CellViewBuffer.h"

using namespace db;

template <size_t N>
CellViewBuffer<N>::CellViewBuffer() {
}

template <size_t N>
CellViewBuffer<N>::~CellViewBuffer() {
}

template <size_t N>
void CellViewBuffer<N>::reserveContiguous(size_t numViews) {
    _views.reserveContiguous(numViews);
}

template <size_t N>
void CellViewBuffer<N>::write(CellView view) {
    *_views.nextPtr() = view;
    _views.commit(1);
}

template <size_t N>
CellView* CellViewBuffer<N>::reserveAndCommit(size_t numViews) {
    _views.reserveContiguous(numViews);

    CellView* startPtr = _views.nextPtr();
    _views.commit(numViews);

    return startPtr;
}

template <size_t N>
void CellViewBuffer<N>::clear() {
    _views.clear();
}

template <size_t N>
void CellViewBuffer<N>::release() {
    _views.release();
}

namespace db {
template class CellViewBuffer<>;
}
