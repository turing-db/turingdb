#pragma once

#include <stddef.h>
#include <stdint.h>

#include <limits>
#include <span>
#include <vector>

#include "NLGroupHashTable.h"
#include "NLValueStore.h"
#include "buffers/ChunkVector.h"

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

    struct ConditionColumn;
    using ConditionColumnFill = void (*)(const Column* source, std::span<const size_t> rows, ConditionColumn& column);

    // A column of the table the conditions of its joins read, held again in run order as plain
    // values beside a validity byte each: a test over the rows of a key is a loop over two
    // arrays. Integers fill _integers and booleans _flags.
    struct ConditionColumn {
        size_t _column {0};
        ConditionColumnFill _fill {nullptr};
        ChunkVector<int64_t> _integers;
        ChunkVector<uint8_t> _flags;
        ChunkVector<uint8_t> _valid;
    };

    NLDependentBuffer();
    ~NLDependentBuffer();

    void addKey(const NLGroupHashKey& key) { _keyTable.addKey(key); }
    void chooseTable() { _keyTable.chooseTable(); }
    const std::vector<NLGroupHashKey>& getKeys() const { return _keyTable.getKeys(); }

    // One buffer per column the factor adds, row-aligned, appended by the caller beside each
    // file, each row of which takes @param rowBytes
    void addColumnBuffer(Column* buffer, size_t rowBytes);
    const std::vector<Column*>& getColumnBuffers() const { return _columnBuffers; }

    // The values the column buffers hold, copied in as a hash join's build side copies them
    NLValueStore& values() { return _values; }

    static ConditionColumnFill selectIntegerFill(bool nullable);
    static ConditionColumnFill selectBooleanFill(bool nullable);

    // Keeps column @param column of the table as a condition column too, filled by @param fill
    // as the runs are laid out. Returns the index conditions name it by, the one it already
    // has where a condition reads it already.
    size_t addConditionColumn(size_t column, ConditionColumnFill fill);
    const ConditionColumn& getConditionColumn(size_t index) const { return _conditionColumns[index]; }

    // Forget every key and row, keeping the column buffers' capacity
    void reset();

    // Whether the table holds chunks a table just made does not, the column buffers aside
    bool holdsChunks() const;

    // The bytes the table may hold, as getByteCount counts them
    void setMaxByteCount(size_t bytes) { _maxByteCount = bytes; }

    // Number the @param rowCount rows of @param keyColumns, one chunk per key column. A key
    // not seen before takes the next slot, unless the table is full. A table that numbering a
    // chunk's keys takes past its cap is full from then on. A full table numbers no key, and a
    // row whose key it has not numbered is in no slot. A numbered key whose rows the table does
    // not hold, new or not, joins the batch the body runs over next. The chunk is kept until
    // the batch is abandoned.
    void enter(std::span<const Column* const> keyColumns, size_t rowCount);

    // The slot of each row the last enter numbered, and the first row of each key the body
    // runs over, in the order they appear. A file numbers rows too, so the slots hold until
    // the next file.
    std::span<const size_t> getRowSlots() const { return _keyTable.getRowGroups(); }
    const ChunkVector<size_t>& getKeyRowsToCompute() const { return _keyRowsToCompute; }

    // The rows of the last enter whose key an earlier row numbered, in this chunk or an
    // earlier one: the rows whose body the table saves once it keeps their keys
    size_t getKnownRowCount() const { return _knownRowCount; }

    // Whether the table holds the rows of every key the last enter brought
    bool holdsEveryKey() const { return _keyRowsToCompute.empty() && _unnumberedRowCount == 0; }

    // Drop the open batch and the rows filed under it: its keys stay numbered, the table holds
    // no row of theirs, and the chunk entered last is not kept
    void abandonBatch();

    // Whether the table keeps the rows of the chunk entered last
    bool keepsChunk() const { return _keepsChunk; }

    // A full table takes no new key: it reached its cap
    bool isFull() const { return _full; }
    void markFull() { _full = true; }

    // File the @param rowCount rows the body made, each under the slot of its key in
    // @param keyColumns: a key of the open batch, as the body left it
    void file(std::span<const Column* const> keyColumns, size_t rowCount);

    // Lay out the runs of the open batch's slots, each holding its rows in the order they
    // were filed. A slot the body made no row for holds an empty run.
    void seal();

    size_t getSlotCount() const { return _runs.size(); }
    Run getRun(size_t slot) const { return _runs[slot]; }

    // The rows of the column buffers, in run order
    const ChunkVector<size_t>& getRowOrder() const { return _rowOrder; }

    // The rows the column buffers hold: sealed, filed under the open batch, or left by a batch
    // abandoned partway
    size_t getRowCount() const { return _bufferRowCount + _pendingSlots.size(); }

    // The bytes the table holds: its rows in the column buffers, in its row order and filed under
    // the open batch, its condition columns, the run and the key of each slot, and the values its
    // store owns
    size_t getByteCount() const;

    // Whether the table can take @param rowCount more rows within its cap, the values they
    // own aside, which are counted once the store has copied them
    bool fits(size_t rowCount) const;

    bool exceedsCap() const { return getByteCount() > _maxByteCount; }

private:
    NLGroupHashTable _keyTable;
    std::vector<Column*> _columnBuffers;
    std::vector<ConditionColumn> _conditionColumns;
    NLValueStore _values;

    std::vector<Run> _runs;
    ChunkVector<size_t> _rowOrder;
    std::vector<bool> _held;
    ChunkVector<size_t> _keyRowsToCompute;
    size_t _knownRowCount {0};
    size_t _unnumberedRowCount {0};
    size_t _bufferRowCount {0};
    size_t _rowBytes {0};
    size_t _maxByteCount {std::numeric_limits<size_t>::max()};
    bool _keepsChunk {false};
    bool _full {false};

    // The open batch: its slots, the position of each slot in it, and the slot of each row
    // filed since it opened
    ChunkVector<size_t> _batchSlots;
    ChunkVector<size_t> _batchPositions;
    ChunkVector<size_t> _pendingSlots;

    // The rows each slot of the batch holds, then where its run begins, while it is sealed
    ChunkVector<size_t> _slotPositions;
};

}
