#include "NLDependentBuffer.h"

#include <stdint.h>

#include <algorithm>
#include <type_traits>

#include "columns/Column.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "metadata/PropertyType.h"

#include "BioAssert.h"

using namespace db;

namespace {

constexpr size_t NO_BATCH_POSITION = SIZE_MAX;

template <typename T>
void appendValue(T value, NLDependentBuffer::ConditionColumn& column) {
    if constexpr (std::is_same_v<T, types::Bool::Primitive>) {
        column._flags.push_back(value._boolean);
    } else {
        column._integers.push_back(value);
    }
}

template <typename T>
void fillFromColumn(const Column* source, std::span<const size_t> rows, NLDependentBuffer::ConditionColumn& column) {
    const ChunkVector<T>& values = static_cast<const ColumnVector<T>*>(source)->getRaw();

    for (const size_t row : rows) {
        appendValue(values[row], column);
    }

    column._valid.resize(column._valid.size() + rows.size(), 1);
}

template <typename T>
void fillFromNullableColumn(const Column* source, std::span<const size_t> rows, NLDependentBuffer::ConditionColumn& column) {
    const ColumnOptVector<T>* nullable = static_cast<const ColumnOptVector<T>*>(source);
    const ChunkVector<T>& values = nullable->getValues();

    for (const size_t row : rows) {
        appendValue(values[row], column);
        column._valid.push_back(nullable->isValid(row));
    }
}

}

NLDependentBuffer::NLDependentBuffer() {
}

NLDependentBuffer::~NLDependentBuffer() {
}

void NLDependentBuffer::addColumnBuffer(Column* buffer, size_t rowBytes) {
    _columnBuffers.push_back(buffer);
    _rowBytes += rowBytes;
}

void NLDependentBuffer::reset() {
    _keyTable.clear();

    for (Column* buffer : _columnBuffers) {
        buffer->clear();
    }

    for (ConditionColumn& column : _conditionColumns) {
        column._integers.clear();
        column._flags.clear();
        column._valid.clear();
    }

    _values.clear();
    _runs.clear();
    _rowOrder.clear();
    _held.clear();
    _keyRowsToCompute.clear();
    _knownRowCount = 0;
    _unnumberedRowCount = 0;
    _bufferRowCount = 0;
    _keepsChunk = false;
    _full = false;
    _batchSlots.clear();
    _batchPositions.clear();
    _pendingSlots.clear();
}

bool NLDependentBuffer::holdsChunks() const {
    const bool conditionsHoldChunks = std::ranges::any_of(_conditionColumns, [](const ConditionColumn& column) {
        return column._integers.capacity() != 0 || column._flags.capacity() != 0 || column._valid.capacity() != 0;
    });

    const bool rowsHoldChunks = _runs.capacity() != 0 || _rowOrder.capacity() != 0 || _held.capacity() != 0;
    const bool batchHoldsChunks = _keyRowsToCompute.capacity() != 0
                               || _batchSlots.capacity() != 0
                               || _batchPositions.capacity() != 0
                               || _pendingSlots.capacity() != 0
                               || _slotPositions.capacity() != 0;

    return _keyTable.holdsChunks() || conditionsHoldChunks || rowsHoldChunks || batchHoldsChunks;
}

void NLDependentBuffer::enter(std::span<const Column* const> keyColumns, size_t rowCount) {
    const size_t knownSlotCount = _runs.size();

    if (_full) {
        _keyTable.find(keyColumns, rowCount);
    } else {
        _keyTable.assign(keyColumns, rowCount);
    }

    const size_t slotCount = _keyTable.getGroupCount();
    _runs.resize(slotCount);
    _held.resize(slotCount, false);
    _batchPositions.resize(slotCount, NO_BATCH_POSITION);

    const std::span<const size_t> slots = _keyTable.getRowGroups();
    _keyRowsToCompute.clear();
    _unnumberedRowCount = 0;
    _keepsChunk = true;

    for (size_t row = 0; row < rowCount; row++) {
        const size_t slot = slots[row];
        if (slot == NLGroupAssignment::NO_GROUP) {
            _unnumberedRowCount++;
        } else if (!_held[slot] && _batchPositions[slot] == NO_BATCH_POSITION) {
            _batchPositions[slot] = _batchSlots.size();
            _batchSlots.push_back(slot);
            _keyRowsToCompute.push_back(row);
        }
    }

    _knownRowCount = rowCount - (slotCount - knownSlotCount) - _unnumberedRowCount;

    if (exceedsCap()) {
        _full = true;
    }
}

void NLDependentBuffer::abandonBatch() {
    for (const size_t slot : _batchSlots) {
        _batchPositions[slot] = NO_BATCH_POSITION;
    }

    _bufferRowCount += _pendingSlots.size();
    _pendingSlots.clear();
    _batchSlots.clear();
    _keyRowsToCompute.clear();
    _keepsChunk = false;
}

void NLDependentBuffer::file(std::span<const Column* const> keyColumns, size_t rowCount) {
    _keyTable.assign(keyColumns, rowCount);
    bioassert(_keyTable.getNewGroupRows().empty(), "A dependent factor's body files rows under keys an enter numbered");

    const std::span<const size_t> slots = _keyTable.getRowGroups();
    for (size_t row = 0; row < rowCount; row++) {
        bioassert(_batchPositions[slots[row]] != NO_BATCH_POSITION, "A dependent factor's body files rows under the keys of the open batch");
    }

    _pendingSlots.insert(_pendingSlots.end(), slots.begin(), slots.begin() + rowCount);
}

void NLDependentBuffer::seal() {
    if (_batchSlots.empty()) {
        return;
    }

    const size_t batchSlotCount = _batchSlots.size();
    const size_t firstPosition = _rowOrder.size();
    const size_t firstPendingRow = _bufferRowCount;

    _slotPositions.assign(batchSlotCount, 0);
    for (const size_t slot : _pendingSlots) {
        _slotPositions[_batchPositions[slot]]++;
    }

    size_t position = firstPosition;
    for (size_t batchPosition = 0; batchPosition < batchSlotCount; batchPosition++) {
        const size_t slot = _batchSlots[batchPosition];
        const size_t size = _slotPositions[batchPosition];
        _runs[slot] = Run {position, size};
        _held[slot] = true;
        _slotPositions[batchPosition] = position;
        position += size;
    }

    _rowOrder.resize(position);
    for (size_t pending = 0; pending < _pendingSlots.size(); pending++) {
        size_t& slotPosition = _slotPositions[_batchPositions[_pendingSlots[pending]]];
        _rowOrder[slotPosition] = firstPendingRow + pending;
        slotPosition++;
    }

    const std::span<const size_t> sealedRows = std::span<const size_t>(_rowOrder).subspan(firstPosition);
    for (ConditionColumn& column : _conditionColumns) {
        column._fill(_columnBuffers[column._column], sealedRows, column);
    }

    for (const size_t slot : _batchSlots) {
        _batchPositions[slot] = NO_BATCH_POSITION;
    }

    _bufferRowCount += _pendingSlots.size();
    _batchSlots.clear();
    _pendingSlots.clear();
}

NLDependentBuffer::ConditionColumnFill NLDependentBuffer::selectIntegerFill(bool nullable) {
    return nullable ? &fillFromNullableColumn<types::Int64::Primitive> : &fillFromColumn<types::Int64::Primitive>;
}

NLDependentBuffer::ConditionColumnFill NLDependentBuffer::selectBooleanFill(bool nullable) {
    return nullable ? &fillFromNullableColumn<types::Bool::Primitive> : &fillFromColumn<types::Bool::Primitive>;
}

size_t NLDependentBuffer::getByteCount() const {
    size_t conditionBytes = 0;
    for (const ConditionColumn& column : _conditionColumns) {
        conditionBytes += column._integers.size() * sizeof(int64_t) + column._flags.size() + column._valid.size();
    }

    const size_t rowBytes = getRowCount() * _rowBytes + (_rowOrder.size() + _pendingSlots.size()) * sizeof(size_t);
    const size_t slotBytes = getSlotCount() * (sizeof(Run) + sizeof(size_t)) + _keyTable.getByteCount();

    return rowBytes + conditionBytes + slotBytes + _values.getByteCount();
}

bool NLDependentBuffer::fits(size_t rowCount) const {
    const size_t addedBytes = rowCount * (_rowBytes + 2 * sizeof(size_t));

    return getByteCount() + addedBytes <= _maxByteCount;
}

size_t NLDependentBuffer::addConditionColumn(size_t column, ConditionColumnFill fill) {
    for (size_t index = 0; index < _conditionColumns.size(); index++) {
        if (_conditionColumns[index]._column == column) {
            return index;
        }
    }

    ConditionColumn& added = _conditionColumns.emplace_back();
    added._column = column;
    added._fill = fill;

    return _conditionColumns.size() - 1;
}
