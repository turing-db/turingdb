#include "NLDependentBuffer.h"

#include <stdint.h>

#include <algorithm>

#include "columns/Column.h"

#include "BioAssert.h"

using namespace db;

namespace {

constexpr size_t NO_BATCH_POSITION = SIZE_MAX;

}

NLDependentBuffer::NLDependentBuffer() {
}

NLDependentBuffer::~NLDependentBuffer() {
}

void NLDependentBuffer::reset() {
    _keyTable.clear();

    for (Column* buffer : _columnBuffers) {
        buffer->clear();
    }

    _values.clear();
    _runs.clear();
    _rowOrder.clear();
    _held.clear();
    _keyRowsToCompute.clear();
    _knownRowCount = 0;
    _batchSlots.clear();
    _batchPositions.clear();
    _pendingSlots.clear();
}

void NLDependentBuffer::enter(std::span<const Column* const> keyColumns, size_t rowCount) {
    const size_t knownSlotCount = _runs.size();

    _keyTable.assign(keyColumns, rowCount);

    const size_t slotCount = _keyTable.getGroupCount();
    _runs.resize(slotCount);
    _held.resize(slotCount, false);
    _batchPositions.resize(slotCount, NO_BATCH_POSITION);

    const std::vector<size_t>& slots = _keyTable.getRowGroups();
    _keyRowsToCompute.clear();
    _knownRowCount = 0;

    for (size_t row = 0; row < rowCount; row++) {
        const size_t slot = slots[row];
        if (slot < knownSlotCount) {
            _knownRowCount++;
        }

        if (!_held[slot] && _batchPositions[slot] == NO_BATCH_POSITION) {
            _batchPositions[slot] = _batchSlots.size();
            _batchSlots.push_back(slot);
            _keyRowsToCompute.push_back(row);
        }
    }
}

void NLDependentBuffer::abandonBatch() {
    bioassert(_pendingSlots.empty(), "A dependent join keeps the rows of a batch it abandons");

    for (const size_t slot : _batchSlots) {
        _batchPositions[slot] = NO_BATCH_POSITION;
    }

    _batchSlots.clear();
    _keyRowsToCompute.clear();
}

void NLDependentBuffer::file(std::span<const Column* const> keyColumns, size_t rowCount) {
    _keyTable.assign(keyColumns, rowCount);
    bioassert(_keyTable.getNewGroupRows().empty(), "A dependent factor's body files rows under keys an enter numbered");

    const std::vector<size_t>& slots = _keyTable.getRowGroups();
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
    const size_t firstPendingRow = firstPosition;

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

    for (const size_t slot : _batchSlots) {
        _batchPositions[slot] = NO_BATCH_POSITION;
    }

    _batchSlots.clear();
    _pendingSlots.clear();
}

NLDependentSite::NLDependentSite(NLDependentBuffer* shared, NLDependentBuffer* scratch)
    : _shared(shared),
    _scratch(scratch),
    _target(shared)
{
}

NLDependentSite::~NLDependentSite() {
}
