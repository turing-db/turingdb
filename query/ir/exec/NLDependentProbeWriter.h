#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>

namespace db {

class NLDependentBuffer;

// Writes the pairs of a dependent join's probe a chunk at a time: each row of a step, in
// order, beside each row its slot holds in the table, in the order the factor's body made
// them. A chunk may end partway through the rows of one slot, and the next goes on from there.
class NLDependentProbeWriter {
public:
    explicit NLDependentProbeWriter(const NLDependentBuffer* buffer);
    ~NLDependentProbeWriter();

    // Starts over at the first of the rows whose slots are @param slots
    void setSlots(std::span<const uint64_t> slots);

    // Whether a row is left to pair
    bool isValid() const { return _row < _slots.size(); }

    // Writes as many pairs as @param probeRows and @param tableRows hold, or as are left: the
    // row of the step and the row of the table of each. Returns how many it wrote.
    size_t fill(std::span<size_t> probeRows, std::span<size_t> tableRows);

private:
    const NLDependentBuffer* _buffer {nullptr};
    std::span<const uint64_t> _slots;
    size_t _row {0};
    size_t _runPosition {0};
};

}
