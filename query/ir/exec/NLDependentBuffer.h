#pragma once

#include <stddef.h>

#include <span>
#include <vector>

#include "NLGroupHashTable.h"
#include "NLValueStore.h"

namespace db {

class Column;

// The table of one dependent factor: the keys its joins brought, each numbered by a slot, and
// the rows its body made for each key, kept for the whole run. The group table numbers the
// keys. The rows are kept in the order the body filed them, and the rows of one slot are one
// run of the row order: where it begins and how many. A batch of new keys is sealed once the
// body has run over them, which is when their runs are laid out.
class NLDependentBuffer {
public:
    struct Run {
        size_t _begin {0};
        size_t _size {0};
    };

    NLDependentBuffer();
    ~NLDependentBuffer();

    void addKey(const NLGroupHashKey& key) { _keyTable.addKey(key); }
    void chooseTable() { _keyTable.chooseTable(); }
    const std::vector<NLGroupHashKey>& getKeys() const { return _keyTable.getKeys(); }

    // One buffer per column the factor adds, row-aligned, appended by the caller beside each
    // file
    void addColumnBuffer(Column* buffer) { _columnBuffers.push_back(buffer); }
    const std::vector<Column*>& getColumnBuffers() const { return _columnBuffers; }

    // The values the column buffers hold, copied in as a hash join's build side copies them
    NLValueStore& values() { return _values; }

    // Forget every key and row, keeping the column buffers' capacity
    void reset();

    // Number the @param rowCount rows of @param keyColumns, one chunk per key column. A key
    // not seen before takes the next slot and joins the batch the body runs over next.
    void enter(std::span<const Column* const> keyColumns, size_t rowCount);

    // The slot of each row the last enter numbered, and the rows that brought a new key, in
    // the order they appear. A file numbers rows too, so these hold until the next file.
    const std::vector<size_t>& getRowSlots() const { return _keyTable.getRowGroups(); }
    const std::vector<size_t>& getNewKeyRows() const { return _keyTable.getNewGroupRows(); }

    // File the @param rowCount rows the body made, each under the slot of its key in
    // @param keyColumns: a key of the open batch, as the body left it
    void file(std::span<const Column* const> keyColumns, size_t rowCount);

    // Lay out the runs of the open batch's slots, each holding its rows in the order they
    // were filed. A slot the body made no row for holds an empty run.
    void seal();

    size_t getSlotCount() const { return _runs.size(); }
    Run getRun(size_t slot) const { return _runs[slot]; }

    // The rows of the column buffers, in run order
    const std::vector<size_t>& getRowOrder() const { return _rowOrder; }

    // The rows filed, sealed or not
    size_t getRowCount() const { return _rowOrder.size() + _pendingSlots.size(); }

private:
    NLGroupHashTable _keyTable;
    std::vector<Column*> _columnBuffers;
    NLValueStore _values;

    std::vector<Run> _runs;
    std::vector<size_t> _rowOrder;

    // The open batch: its first slot, and the slot of each row filed since it opened
    bool _batchOpen {false};
    size_t _batchFirstSlot {0};
    std::vector<size_t> _pendingSlots;

    // The rows each slot of the batch holds, then where its run begins, while it is sealed
    std::vector<size_t> _slotPositions;
};

}
