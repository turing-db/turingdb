#pragma once

#include <stddef.h>

#include "columns/ColumnVector.h"

namespace db {

template <typename T>
T* takeChunkRows(ColumnVector<T>* column, size_t kept, size_t rows) {
    if (column == nullptr) {
        return nullptr;
    }

    ChunkVector<T>& values = column->getRaw();
    values.truncate(kept);
    values.appendUninitialized(rows - kept);
    return values.data();
}

template <typename T>
void keepChunkRows(ColumnVector<T>* column, size_t rows) {
    if (column == nullptr) {
        return;
    }

    ChunkVector<T>& values = column->getRaw();
    values.truncate(rows);
}

}
