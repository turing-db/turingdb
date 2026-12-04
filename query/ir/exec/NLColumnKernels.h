#pragma once

#include <span>

#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "columns/ColumnOperand.h"

#include "NLProgram.h"
#include "NLRuntimeProperty.h"

namespace db {

template <typename T>
void resetForRowWrites(ColumnVector<T>* column, size_t size) {
    resizeForRowWrites(column, size);
}

template <typename T>
void resetForRowWrites(ColumnOptVector<T>* column, size_t size) {
    column->clear();
    resizeForRowWrites(column, size);
}

// As resetForRowWrites, for a caller that writes every row: the values are left as they were,
// not cleared to T {}, until the caller overwrites them
template <typename T>
void resetValidityForRowWrites(ColumnVector<T>* column, size_t size) {
    column->resize(size);
}

template <typename T>
void resetValidityForRowWrites(ColumnOptVector<T>* column, size_t size) {
    column->getValues().resize(size);
    column->assignValidityOverZeroedNulls(nullptr, nullptr);
}

// Gather rows of a carried column by applying indices
template <typename ElementType>
void gatherColumn(const Column* input,
                  std::span<const size_t> indices,
                  Column* output) {
    const ColumnVector<ElementType>* typedInput = static_cast<const ColumnVector<ElementType>*>(input);
    ColumnVector<ElementType>* typedOutput = static_cast<ColumnVector<ElementType>*>(output);

    typedOutput->resize(indices.size());
    auto& typedInputRaw = typedInput->getRaw();
    auto& typedOutputRaw = typedOutput->getRaw();

    for (size_t row = 0; row < indices.size(); row++) {
        typedOutputRaw[row] = typedInputRaw[indices[row]];
    }
}

inline void appendCollectedChunk(const NLSortCollectData::Append& append, NLValueStore& values) {
    if (append._appendOwned) {
        append._appendOwned(append._input, append._buffer, values);
    } else {
        append._append(append._input, append._buffer);
    }
}

inline void writeCell(Column* result,
                      size_t resultRow,
                      const NLCellWrite& write,
                      const Column* value,
                      size_t valueRow,
                      NLStepBuffers* stepBuffers,
                      NLValueStore& values) {
    if (write._write) {
        write._write(result, resultRow, value, valueRow);
        return;
    }

    ListBuffer<>::ListItemVariant item = write._taggedRead(value, valueRow, stepBuffers);
    static_cast<ColumnVector<CellView>*>(result)->getRaw()[resultRow] = values.ownCell(item);
}

}
