#include "NLDependentProbeWriter.h"

#include <algorithm>
#include <vector>

#include "NLDependentBuffer.h"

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
