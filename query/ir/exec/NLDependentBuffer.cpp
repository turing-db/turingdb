#include "NLDependentBuffer.h"

#include <algorithm>

#include "columns/Column.h"

#include "BioAssert.h"

using namespace db;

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
    _batchOpen = false;
    _batchFirstSlot = 0;
    _pendingSlots.clear();
}

void NLDependentBuffer::enter(std::span<const Column* const> keyColumns, size_t rowCount) {
    if (!_batchOpen) {
        _batchOpen = true;
        _batchFirstSlot = _runs.size();
    }

    _keyTable.assign(keyColumns, rowCount);
    _runs.resize(_keyTable.getGroupCount());
}

void NLDependentBuffer::file(std::span<const Column* const> keyColumns, size_t rowCount) {
    bioassert(_batchOpen, "A dependent factor's body files rows for the keys an enter opened");

    _keyTable.assign(keyColumns, rowCount);
    bioassert(_keyTable.getNewGroupRows().empty(), "A dependent factor's body files rows under keys an enter numbered");

    const std::vector<size_t>& slots = _keyTable.getRowGroups();
    for (size_t row = 0; row < rowCount; row++) {
        bioassert(slots[row] >= _batchFirstSlot, "A dependent factor's body files rows under the keys of the open batch");
    }

    _pendingSlots.insert(_pendingSlots.end(), slots.begin(), slots.begin() + rowCount);
}

void NLDependentBuffer::seal() {
    if (!_batchOpen) {
        return;
    }

    const size_t slotCount = _runs.size();
    const size_t batchSlotCount = slotCount - _batchFirstSlot;
    const size_t firstPosition = _rowOrder.size();
    const size_t firstPendingRow = firstPosition;

    _slotPositions.assign(batchSlotCount, 0);
    for (const size_t slot : _pendingSlots) {
        _slotPositions[slot - _batchFirstSlot]++;
    }

    size_t position = firstPosition;
    for (size_t batchSlot = 0; batchSlot < batchSlotCount; batchSlot++) {
        const size_t size = _slotPositions[batchSlot];
        _runs[_batchFirstSlot + batchSlot] = Run {position, size};
        _slotPositions[batchSlot] = position;
        position += size;
    }

    _rowOrder.resize(position);
    for (size_t pending = 0; pending < _pendingSlots.size(); pending++) {
        size_t& slotPosition = _slotPositions[_pendingSlots[pending] - _batchFirstSlot];
        _rowOrder[slotPosition] = firstPendingRow + pending;
        slotPosition++;
    }

    _pendingSlots.clear();
    _batchOpen = false;
}
