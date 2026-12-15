#include "NLDependentProbeWriter.h"

#include <algorithm>
#include <vector>

#include "NLDependentBuffer.h"
#include "NLDependentCondition.h"

using namespace db;

NLDependentProbeWriter::NLDependentProbeWriter(const NLDependentBuffer* buffer)
    : _buffer(buffer)
{
}

NLDependentProbeWriter::~NLDependentProbeWriter() {
}

void NLDependentProbeWriter::setSlots(std::span<const uint64_t> slots) {
    _slots = slots;
    _row = 0;
    _runPosition = 0;
}

size_t NLDependentProbeWriter::fill(std::span<size_t> probeRows, std::span<size_t> tableRows) {
    if (_condition) {
        return fillTested(probeRows, tableRows);
    }

    const size_t rowCount = _slots.size();
    const size_t maxCount = probeRows.size();
    const std::vector<size_t>& order = _buffer->getRowOrder();
    size_t pairCount = 0;

    while (_row < rowCount && pairCount < maxCount) {
        const NLDependentBuffer::Run run = _buffer->getRun(_slots[_row]);
        const size_t taken = std::min(run._size - _runPosition, maxCount - pairCount);
        const auto runRows = order.begin() + static_cast<std::ptrdiff_t>(run._begin + _runPosition);

        std::fill_n(probeRows.begin() + static_cast<std::ptrdiff_t>(pairCount), taken, _row);
        std::copy_n(runRows, taken, tableRows.begin() + static_cast<std::ptrdiff_t>(pairCount));
        pairCount += taken;
        _runPosition += taken;

        if (_runPosition == run._size) {
            _row++;
            _runPosition = 0;
        }
    }

    return pairCount;
}

size_t NLDependentProbeWriter::fillTested(std::span<size_t> probeRows, std::span<size_t> tableRows) {
    const size_t rowCount = _slots.size();
    const size_t maxCount = probeRows.size();
    const std::vector<size_t>& order = _buffer->getRowOrder();
    size_t pairCount = 0;

    while (_row < rowCount && pairCount < maxCount) {
        const NLDependentBuffer::Run run = _buffer->getRun(_slots[_row]);
        if (_runPosition == run._size) {
            _row++;
            _runPosition = 0;
            continue;
        }

        const size_t tested = std::min(run._size - _runPosition, maxCount);
        const size_t firstPosition = run._begin + _runPosition;
        const std::span<const uint8_t> holds = _condition->test(_row, firstPosition, tested);

        // A pair is written where it would go, and kept by moving past it
        const size_t room = maxCount - pairCount;
        size_t kept = 0;
        size_t position = 0;
        for (; position < tested && kept < room; position++) {
            tableRows[pairCount + kept] = order[firstPosition + position];
            kept += holds[position];
        }

        std::fill_n(probeRows.begin() + static_cast<std::ptrdiff_t>(pairCount), kept, _row);
        pairCount += kept;
        _runPosition += position;
    }

    return pairCount;
}
