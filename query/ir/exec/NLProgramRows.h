#pragma once

#include <stddef.h>
#include <stdint.h>
#include <deque>
#include <span>
#include <vector>

#include "EntityIDSet.h"
#include "ID.h"
#include "NLGroupHashTable.h"
#include "NLRowTagOrder.h"
#include "NLValueStore.h"
#include "buffers/ChunkVector.h"
#include "columns/ColumnVector.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"
#include "list/PathTrie.h"

#include "NLFunctionData.h"
#include "NLHolderRelease.h"
#include "NLLimitState.h"
#include "NLColumnFunctions.h"
#include "NLProgramExpressions.h"

namespace db {

// nl.each_row loop data: the step's chunks and a one-row output per chunk, each filled
// through the gather an edge hop uses, over an index column holding the one row the step
// is at. A plain source over the step's rows, so a downstream LIMIT can bound it.
class NLEachRowLoopData : public NLFunctionData {
public:
    using Columns = std::vector<NLCarriedColumn>;

    const Columns& columns() const { return _columns; }

    void addColumn(const NLCarriedColumn& column) { _columns.push_back(column); }

    ColumnVector<size_t>* getIndices() { return &_indices; }

    NLLimitState* getLimit() const { return _limit; }
    void setLimit(NLLimitState* limit) { _limit = limit; }

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

private:
    Columns _columns;
    ColumnVector<size_t> _indices;
    NLLimitState* _limit {nullptr};
    NLStmtContainer _stmts;
};

// nl.all_rows loop data: the chunk the step's row count is read from. The loop variables
// are the step's own columns, so the one step copies nothing.
class NLAllRowsLoopData : public NLFunctionData {
public:
    NLAllRowsLoopData(const Column* rows, NLLimitState* limit);

    const Column* getRows() const { return _rows; }
    const NLLimitState* getLimit() const { return _limit; }

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

private:
    const Column* _rows {nullptr};
    NLLimitState* _limit {nullptr};
    NLStmtContainer _stmts;
};

// nl.limit data: resets a counter to its budget each time the block it lives in
// runs - once at function scope for a top-level LIMIT, or per enclosing step for
// a nested one. The budget is the count the query spells, or the one held by the
// constant column bound to it, read at each reset.
class NLLimitInitData : public NLFunctionData {
public:
    NLLimitInitData(NLLimitState* state, size_t count, const Column* boundCount);

    NLLimitState* getState() const { return _state; }
    size_t getCount() const { return _count; }
    const Column* getBoundCount() const { return _boundCount; }

private:
    NLLimitState* _state {nullptr};
    size_t _count {0};
    const Column* _boundCount {nullptr};
};

// nl.limit_remaining data: resets a counter to the budget another one has left each
// time the block it lives in runs.
class NLLimitRemainingData : public NLFunctionData {
public:
    NLLimitRemainingData(NLLimitState* state, const NLLimitState* source);

    NLLimitState* getState() const { return _state; }
    const NLLimitState* getSource() const { return _source; }

private:
    NLLimitState* _state {nullptr};
    const NLLimitState* _source {nullptr};
};

// nl.limit_update data: the counter to charge and the representative column
// whose row count is charged against it (the same column nl.output emits).
class NLLimitUpdateData : public NLFunctionData {
public:
    NLLimitUpdateData(NLLimitState* state, const Column* rows);

    NLLimitState* getState() const { return _state; }
    const Column* getRows() const { return _rows; }

private:
    NLLimitState* _state {nullptr};
    const Column* _rows {nullptr};
};

// nl.limit_truncate data: the counter whose emitThisStep sizes the copy and the
// columns to cut. Each NLCopiedColumn pairs an input chunk with its fresh output
// chunk and the range copy of its prefix [0, emitThisStep). It never mutates the
// counter (nl.limit_update does).
class NLLimitTruncateData : public NLFunctionData {
public:
    NLLimitTruncateData(NLLimitState* state);

    NLLimitState* getState() const { return _state; }

    const std::vector<NLCopiedColumn>& columns() const { return _columns; }

    void addColumn(const NLCopiedColumn& column) {
        _columns.push_back(column);
    }

private:
    NLLimitState* _state {nullptr};
    std::vector<NLCopiedColumn> _columns;
};

// nl.skip data: resets a counter to the number of rows to drop each time the
// block it lives in runs - once at function scope for a top-level SKIP. The skip
// sibling of NLLimitInitData.
class NLSkipInitData : public NLFunctionData {
public:
    NLSkipInitData(NLSkipState* state, size_t count, const Column* boundCount);

    NLSkipState* getState() const { return _state; }
    size_t getCount() const { return _count; }
    const Column* getBoundCount() const { return _boundCount; }

private:
    NLSkipState* _state {nullptr};
    size_t _count {0};
    const Column* _boundCount {nullptr};
};

// nl.skip_update data: the counter to charge and the representative column whose
// row count is charged against it (the same column the consumer reads). The skip
// sibling of NLLimitUpdateData.
class NLSkipUpdateData : public NLFunctionData {
public:
    NLSkipUpdateData(NLSkipState* state, const Column* rows);

    NLSkipState* getState() const { return _state; }
    const Column* getRows() const { return _rows; }

private:
    NLSkipState* _state {nullptr};
    const Column* _rows {nullptr};
};

// nl.skip_truncate data: the counter whose skipThisStep/emitThisStep size the copy
// and the columns to cut. Each NLCopiedColumn pairs an input chunk with its fresh
// output chunk and the range copy that lifts the surviving suffix
// [skipThisStep, skipThisStep + emitThisStep) into it. It never mutates the counter
// (nl.skip_update does). The skip sibling of NLLimitTruncateData.
class NLSkipTruncateData : public NLFunctionData {
public:
    using SkipColumns = std::vector<NLCopiedColumn>;

    NLSkipTruncateData(NLSkipState* state);

    NLSkipState* getState() const { return _state; }

    const SkipColumns& columns() const { return _columns; }

    void addColumn(const NLCopiedColumn& column) {
        _columns.push_back(column);
    }

private:
    NLSkipState* _state {nullptr};
    SkipColumns _columns;
};

// Type of handle that appends one input chunk's rows to a growing sort buffer of
// the same element type. One per column kind / value type, selected during
// translation, the same way the gather and broadcast families are.
using NLAppendFunction = void (*)(const Column* input, Column* buffer);

// Appends a chunk of views onto the tail of a buffer, copying each value into @param values
// so the buffer owns what it holds rather than viewing the buffer the chunk was built in
using NLOwnedAppendFunction = void (*)(const Column* input, Column* buffer, NLValueStore& values);

// Type of handle that 3-way compares two rows of one sort key column: negative
// if row a sorts before row b, positive if after, zero if they tie on this key.
// Direction (ascending vs descending) is applied by the caller, so the function
// itself is direction-free; it is selected per key from the column's element type.
using NLCompareFunction = int (*)(const Column* column, size_t a, size_t b);

// Runtime state of one ORDER BY: the growing per-column row buffers, the sort
// keys (each a buffer column, a direction and a 3-way comparator), and the row
// permutation computed once when the emit loop first steps. nl.sort_buffer
// resets it, nl.sort_collect appends one chunk to every buffer, and the nl.for
// over nl.sort sorts it (once) and reads the rows in permutation order. The
// buffer columns are borrowed: the translator pool-allocates them in the same
// arena as the loop columns; the state only records the pointers.
//
// A bounded accumulator (the fused ORDER BY ... LIMIT k) keeps only the best k
// rows: nl.sort_collect appends a chunk then calls trimIfNeeded, which selects
// the best k and reclaims the rest, so memory stays O(k) and the final sort runs
// over O(k) rows rather than every row.
class NLSortState {
public:
    // One sort key: the buffer column it orders by, its direction (true =
    // ascending), and the 3-way comparator for that column's element type.
    struct Key {
        const Column* _buffer {nullptr};
        bool _ascending {true};
        NLCompareFunction _compare {nullptr};
    };

    // Bound the accumulator to the best topK rows (the fused top-K form). Left
    // unbounded, it keeps every collected row.
    void setTopK(size_t topK) {
        _topK = topK;
        _bounded = true;
    }

    // Record one column: its buffer, the scratch a trim gathers the survivors into (null when
    // unbounded), the gather that fills one from the other and the swap that makes the scratch
    // the buffer. A bounded column of views is appended as views and copied in only for the
    // rows a trim keeps, through reownRows.
    void addColumnBuffer(Column* buffer,
                         Column* temp,
                         NLGatherFunction gather,
                         NLSwapFunction swap,
                         NLReownRowsFunction reownRows) {
        _buffers.push_back(buffer);
        _tempBuffers.push_back(temp);
        _gathers.push_back(gather);
        _swaps.push_back(swap);
        _reownRows.push_back(reownRows);
    }

    const std::vector<Column*>& buffers() const { return _buffers; }
    Column* buffer(size_t index) const { return _buffers[index]; }

    void addKey(const Key& key) { _keys.push_back(key); }

    // Clear every buffer and drop the computed order, so the accumulator is empty
    // again. Runs each time nl.sort_buffer's block runs (once at function scope).
    void reset();

    // Empty the accumulator as reset() does, then free what it keeps for the next rows, the
    // buffers aside
    void release();

    // For a bounded accumulator, once the buffers have grown well past the bound,
    // drop all but the best topK rows so memory stays O(topK). A no-op when
    // unbounded or still within the bound. Then copy into the store the views of
    // the rows this step appended from @param firstNewRow on that are still held.
    void trimIfNeeded(size_t firstNewRow);

    size_t getRowCount() const { return _buffers.empty() ? 0 : _buffers.front()->size(); }

    // Compute the row permutation that orders the buffers by the keys, stable so
    // rows equal on every key keep their collected order; for a bounded
    // accumulator the permutation is then capped to the best topK. Idempotent:
    // the first emit step sorts, later calls are no-ops.
    void sort();

    const ColumnVector<size_t>& permutation() const { return _permutation; }

    // The values the buffers hold. A collected view is copied in here, because the views a
    // chunk carries point into the buffers the producing step built them in, and that step
    // comes round again long before the emit loop reads them.
    NLValueStore& values() { return _values; }

private:
    // Strict-weak-ordering row comparison by the keys, most significant first;
    // each key's direction flips the sign. Shared by sort() and the trim.
    bool rowLess(size_t leftRow, size_t rightRow) const;

    // Select the best topK rows into _keptIndices and compact every buffer to
    // them, reclaiming the rest. Called by trimIfNeeded once the buffers overflow.
    void trimToTopK(size_t rowCount);

    void ownAppendedRows(size_t firstNewRow, bool trimmed);

    // One buffer per collected column, row-aligned, grown by nl.sort_collect.
    std::vector<Column*> _buffers;

    // Per-buffer compaction scratch and gather, used only by a bounded trim.
    std::vector<Column*> _tempBuffers;
    std::vector<NLGatherFunction> _gathers;
    std::vector<NLSwapFunction> _swaps;
    std::vector<NLReownRowsFunction> _reownRows;
    ChunkVector<size_t> _appendedRows;

    // The sort keys, most significant first.
    std::vector<Key> _keys;

    // Row order computed by sort(); read by the emit loop in chunk-sized slices.
    ColumnVector<size_t> _permutation;

    // The kept-row indices a trim selects, fed to the per-buffer gather.
    ColumnVector<size_t> _keptIndices;

    NLValueStore _values;

    // The top-K bound (valid only when _bounded); 0 with _bounded means keep none.
    size_t _topK {0};
    bool _bounded {false};

    bool _sorted {false};
};

// nl.sort_buffer data: resets an accumulator to empty each time the block it
// lives in runs - once at function scope for a top-level ORDER BY. A top-K bound
// to a constant column is read at each reset.
class NLSortResetData : public NLFunctionData {
public:
    NLSortResetData(NLSortState* state, const Column* boundTopK);

    NLSortState* getState() const { return _state; }
    const Column* getBoundTopK() const { return _boundTopK; }

private:
    NLSortState* _state {nullptr};
    const Column* _boundTopK {nullptr};
};

// nl.sort_collect data: appends the current chunk of every column to the matching
// buffer of the accumulator. Each entry pairs the loop's input chunk with the
// buffer it grows and the append that copies one into the other.
class NLSortCollectData : public NLFunctionData {
public:
    struct Append {
        const Column* _input {nullptr};
        Column* _buffer {nullptr};
        NLAppendFunction _append {nullptr};

        // Set in place of _append for a column of views, which the accumulator takes a
        // copy of rather than a view of
        NLOwnedAppendFunction _appendOwned {nullptr};
    };

    NLSortCollectData(NLSortState* state);

    NLSortState* getState() const { return _state; }

    const std::vector<Append>& appends() const { return _appends; }

    void addAppend(const Append& append) {
        _appends.push_back(append);
    }

private:
    NLSortState* _state {nullptr};
    std::vector<Append> _appends;
};

// nl.for over nl.sort data: the emit phase of an ORDER BY. Holds the accumulator
// (sorted on the first step), and per column the buffer to read, the loop
// variable to fill and the gather that copies a chunk of rows by index - reusing
// the same NLCarriedColumn (input, output, gather) shape the edge loops use. The
// indices scratch holds the permutation slice of the current emit step.
class NLSortLoopData : public NLFunctionData {
public:
    NLSortLoopData(NLSortState* state);

    NLSortState* getState() const { return _state; }

    const std::vector<NLCarriedColumn>& columns() const { return _columns; }

    void addColumn(const NLCarriedColumn& column) {
        _columns.push_back(column);
    }

    NLLimitState* getLimit() const { return _limit; }
    void setLimit(NLLimitState* limit) { _limit = limit; }

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

private:
    NLSortState* _state {nullptr};
    NLLimitState* _limit {nullptr};
    std::vector<NLCarriedColumn> _columns;
    NLStmtContainer _stmts;
};

// How a DISTINCT keeps the keys of the rows it has emitted: the IDs of its one node or edge
// ID column in an ID set, or any other key in a group hash table
enum class NLDistinctKeying {
    HashTable,
    IDs,
};

// Runtime state of one DISTINCT: the keys of the rows already emitted, each made of every
// column of the row. nl.distinct resets it (once at function scope for a top-level or mid-query
// DISTINCT), and nl.distinct_filter is the sole reader and mutator - a row whose key is new
// is the first with it, so it survives. The streaming sibling of NLSortState: it filters
// rows as they arrive rather than accumulating them, so it holds only the keys, not the row
// values (a survivor is emitted from the incoming chunk it appeared in, never rebuilt).
class NLDistinctState {
public:
    NLDistinctState();
    ~NLDistinctState();

    NLDistinctKeying getKeying() const { return _keying; }
    void setKeying(NLDistinctKeying keying) { _keying = keying; }

    NLGroupHashTable& hashTable() { return _hashTable; }
    EntityIDSet& getIDs() { return _ids; }

    // Whether no null came before this one, under the IDs keying
    bool insertNull();

    // Drop every key, so DISTINCT starts fresh. Runs each time nl.distinct's block
    // runs (once at function scope for a top-level / mid-query DISTINCT).
    void reset();

    // Drop every key, then free what the hash table keeps for the next keys, the ID set aside
    void release();

private:
    NLDistinctKeying _keying {NLDistinctKeying::HashTable};
    NLGroupHashTable _hashTable;
    EntityIDSet _ids;
    bool _holdsNull {false};
};

// Type of handle that inserts the IDs of a node or edge ID chunk into a DISTINCT's ID set and
// appends to newRows the rows whose ID, or whose null, it did not hold, in order. One per chunk
// type, selected during translation.
using NLDistinctIDCollectFunction = void (*)(const Column* ids,
                                             NLDistinctState* state,
                                             ChunkVector<size_t>& newRows);

// nl.distinct data: resets a DISTINCT's keys to empty each time the block it
// lives in runs - once at function scope for a top-level DISTINCT. The distinct
// sibling of NLSortResetData.
class NLDistinctResetData : public NLFunctionData {
public:
    NLDistinctResetData(NLDistinctState* state);

    NLDistinctState* getState() const { return _state; }

private:
    NLDistinctState* _state {nullptr};
};

// nl.distinct_filter data: the DISTINCT whose state keys each row, and per column
// its input chunk, the fresh output chunk to fill, and the gather that copies the
// surviving rows into the output. All columns together form each row's key; the
// surviving rows are gathered from the incoming chunk (reusing the NLGatherFunction the
// edge loops use), so no row values are stored. Under the IDs keying, the collect handle
// finds this step's surviving rows and the new-rows scratch holds them.
class NLDistinctFilterData : public NLFunctionData {
public:
    struct FilterColumn {
        const Column* _input {nullptr};
        Column* _output {nullptr};
        NLGatherFunction _gather {nullptr};
    };

    NLDistinctFilterData(NLDistinctState* state);

    NLDistinctState* getState() const { return _state; }

    const std::vector<FilterColumn>& columns() const { return _columns; }
    const std::vector<const Column*>& getKeyColumns() const { return _keyColumns; }

    void addColumn(const FilterColumn& column) {
        _columns.push_back(column);
        _keyColumns.push_back(column._input);
    }

    NLDistinctIDCollectFunction getCollectIDs() const { return _collectIDs; }
    void setCollectIDs(NLDistinctIDCollectFunction collectIDs) { _collectIDs = collectIDs; }

    ChunkVector<size_t>& getNewRows() { return _newRows; }

private:
    NLDistinctState* _state {nullptr};
    std::vector<FilterColumn> _columns;
    std::vector<const Column*> _keyColumns;
    NLDistinctIDCollectFunction _collectIDs {nullptr};
    ChunkVector<size_t> _newRows;
};

class NLFilterData : public NLFunctionData {
public:
    struct FilterColumn {
        const Column* _input {nullptr};
        Column* _output {nullptr};
        NLGatherFunction _gather {nullptr};
    };

    NLFilterData(const Column* mask, NLMaskSurvivorFunction survivors);

    const Column* getMask() const { return _mask; }
    NLMaskSurvivorFunction getSurvivors() const { return _survivors; }

    const std::vector<FilterColumn>& columns() const { return _columns; }

    void addColumn(const FilterColumn& column) {
        _columns.push_back(column);
    }

    ColumnVector<size_t>* getIndices() { return &_indices; }

private:
    const Column* _mask {nullptr};
    NLMaskSurvivorFunction _survivors {nullptr}; // handles nullable vs non-nullable masks
    std::vector<FilterColumn> _columns;

    // Scratch for this step's surviving row indices, fed to gather
    ColumnVector<size_t> _indices;
};

// nl.gather data: the positions, and each column to fetch with the kernel that moves its rows
class NLGatherData : public NLFunctionData {
public:
    struct GatherColumn {
        const Column* _input {nullptr};
        Column* _output {nullptr};
        NLGatherFunction _gather {nullptr};
    };

    explicit NLGatherData(const ColumnVector<uint64_t>* positions);

    const ColumnVector<uint64_t>* getPositions() const { return _positions; }

    void addColumn(const GatherColumn& column) { _columns.push_back(column); }
    const std::vector<GatherColumn>& getColumns() const { return _columns; }

    ChunkVector<size_t>* getIndices() { return &_indices; }

private:
    const ColumnVector<uint64_t>* _positions {nullptr};
    std::vector<GatherColumn> _columns;

    // This step's positions as the indices the kernels take
    ChunkVector<size_t> _indices;
};

// nl.output data
class NLOutputData : public NLFunctionData {
public:
    using OutputColumns = std::vector<const Column*>;

    // A path chunk emitted as the list of edge IDs each handle stands for
    struct PathExpansion {
        const ColumnVector<PathRef>* _paths {nullptr};
        ColumnVector<ListView>* _lists {nullptr};
    };

    const OutputColumns& outputs() const { return _columns; }

    const std::vector<PathExpansion>& pathExpansions() const { return _pathExpansions; }

    // The sink receives the expanded lists; the row count is still read off the handles
    void addExpandedPathColumn(const ColumnVector<PathRef>* paths,
                               ColumnVector<ListView>* lists,
                               bool carriesRows) {
        _columns.push_back(lists);
        _pathExpansions.push_back({paths, lists});

        if (carriesRows) {
            _rowCountColumns.push_back(paths);
        }
    }

    const PathTrie* getTrie() const { return _trie; }
    void setTrie(const PathTrie* trie) { _trie = trie; }

    // Holds the expanded lists of one emission and is emptied before the next
    QueryListBuffer& pathListBuffer() { return _pathListBuffer; }

    // The columns a step's row count is read off. A constant column holds one value
    // standing for every row of the step, so it cannot say how many there are: only a
    // projection made of constants alone is sized by them.
    const OutputColumns& rowCountColumns() const { return _rowCountColumns.empty() ? _columns : _rowCountColumns; }

    void addOutputColumn(const Column* col, bool carriesRows) {
        _columns.push_back(col);

        if (carriesRows) {
            _rowCountColumns.push_back(col);
        }
    }

    // The governing limit counter, or null for a limit-oblivious output. When
    // set (the folded terminal-LIMIT form), output emits only its
    // getEmitThisStep() prefix; it never mutates the counter.
    NLLimitState* getLimit() const { return _limit; }
    void setLimit(NLLimitState* limit) { _limit = limit; }

    // The governing skip counter, or null for a skip-oblivious output. When set
    // (the folded terminal-SKIP form), output emits the surviving suffix at
    // offset getSkipThisStep() for getEmitThisStep() rows; it never mutates the
    // counter. A folded output carries at most one of limit/skip.
    NLSkipState* getSkip() const { return _skip; }
    void setSkip(NLSkipState* skip) { _skip = skip; }

    const Column* getCardinality() const { return _cardinality; }

    void setCardinality(const Column* cardinality) { _cardinality = cardinality; }

private:
    std::vector<const Column*> _columns;
    std::vector<const Column*> _rowCountColumns;
    std::vector<PathExpansion> _pathExpansions;
    const PathTrie* _trie {nullptr};
    QueryListBuffer _pathListBuffer;
    NLLimitState* _limit {nullptr};
    NLSkipState* _skip {nullptr};
    // Column which may define the cardinality of the output
    const Column* _cardinality {nullptr};
};

// Runtime state of one row accumulator: one growing buffer per column, which every
// nl.row_collect appends to and each nl.for over an nl.row_drain reads back in collected
// order. The buffer columns are borrowed: the translator pool-allocates
// them in the same arena as the loop columns. An accumulator whose collects name a row
// tag holds the tag of every row too, and is read back in the order of the tags.
class NLRowState {
public:
    void addBuffer(Column* buffer) { _buffers.push_back(buffer); }

    const std::vector<Column*>& buffers() const { return _buffers; }
    Column* buffer(size_t index) const { return _buffers[index]; }

    size_t getRowCount() const;

    bool isTagged() const { return _tagged; }
    void setTagged() { _tagged = true; }

    // The tags of the rows a collect has just appended to the buffers
    void appendTags(std::span<const uint64_t> tags) { _tagOrder.append(tags); }

    // The collected rows in the order of their tags, the rows of one tag in the order they
    // were collected. Empty when that is the order they were collected in.
    std::span<const size_t> rowsByTag();

    // Clear every buffer; runs each time nl.row_buffer's block runs
    void reset();

    // Clear every buffer, then free what the accumulator keeps for the next rows, the buffers
    // aside
    void release();

    // The values the buffers hold, copied in as NLSortState::values' are
    NLValueStore& values() { return _values; }

private:
    std::vector<Column*> _buffers;
    NLValueStore _values;
    NLRowTagOrder _tagOrder;
    bool _tagged {false};
};

// nl.row_tags data: the chunk whose rows are numbered and the tag chunk holding their
// positions
class NLRowTagsData : public NLFunctionData {
public:
    NLRowTagsData(const Column* rows, ColumnVector<uint64_t>* tag);

    const Column* getRows() const { return _rows; }
    ColumnVector<uint64_t>* getTag() const { return _tag; }

private:
    const Column* _rows {nullptr};
    ColumnVector<uint64_t>* _tag {nullptr};
};

// The release after a loop the function body runs once: what the ops inside it hold, emptied
// and freed, since the loop does not run again in this run
class NLReleaseData : public NLFunctionData {
public:
    NLReleaseData();
    ~NLReleaseData() override;

    void addRelease(const NLHolderRelease& release) { _releases.push_back(release); }

    const std::vector<NLHolderRelease>& getReleases() const { return _releases; }

private:
    std::vector<NLHolderRelease> _releases;
};

// nl.row_buffer data: resets an accumulator to empty each time its block runs
class NLRowResetData : public NLFunctionData {
public:
    NLRowResetData(NLRowState* state);

    NLRowState* getState() const { return _state; }

private:
    NLRowState* _state {nullptr};
};

// nl.row_collect data: appends the current chunk of every column to the matching buffer
// of the accumulator, in NLSortCollectData's append shape
class NLRowCollectData : public NLFunctionData {
public:
    NLRowCollectData(NLRowState* state);

    NLRowState* getState() const { return _state; }

    const std::vector<NLSortCollectData::Append>& appends() const { return _appends; }

    void addAppend(const NLSortCollectData::Append& append) {
        _appends.push_back(append);
    }

    const ColumnVector<uint64_t>* getTag() const { return _tag; }
    void setTag(const ColumnVector<uint64_t>* tag) { _tag = tag; }

private:
    NLRowState* _state {nullptr};
    std::vector<NLSortCollectData::Append> _appends;
    const ColumnVector<uint64_t>* _tag {nullptr};
};

// nl.for over nl.row_drain data: the emit phase of a row accumulator, which copies the
// collected rows chunk by chunk into the loop variables. Rows read back in the order of
// their tags are gathered instead, by the function of each column.
class NLRowLoopData : public NLFunctionData {
public:
    NLRowLoopData(NLRowState* state);

    NLRowState* getState() const { return _state; }

    const std::vector<NLCopiedColumn>& columns() const { return _columns; }

    void addColumn(const NLCopiedColumn& column) {
        _columns.push_back(column);
    }

    const std::vector<NLGatherFunction>& gathers() const { return _gathers; }

    void addGather(NLGatherFunction gather) {
        _gathers.push_back(gather);
    }

    NLLimitState* getLimit() const { return _limit; }
    void setLimit(NLLimitState* limit) { _limit = limit; }

    bool yieldsEveryRowAtOnce() const { return _yieldsEveryRowAtOnce; }
    void setYieldsEveryRowAtOnce(bool yieldsEveryRowAtOnce) { _yieldsEveryRowAtOnce = yieldsEveryRowAtOnce; }

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

private:
    NLRowState* _state {nullptr};
    NLLimitState* _limit {nullptr};
    bool _yieldsEveryRowAtOnce {false};
    std::vector<NLCopiedColumn> _columns;
    std::vector<NLGatherFunction> _gathers;
    NLStmtContainer _stmts;
};

// Whether the nl.lazy_fill naming a slot has computed its values in this run of the slot's
// block, and the copies of the values it keeps whose views would not last that run
class NLLazyState {
public:
    NLLazyState();
    ~NLLazyState();

    bool isFilled() const { return _filled; }
    void reset();
    void fill() { _filled = true; }

    NLValueStore& values() { return _values; }

private:
    bool _filled {false};
    NLValueStore _values;
};

// nl.lazy_slot data: empties a slot each time its block runs
class NLLazySlotData : public NLFunctionData {
public:
    NLLazySlotData(NLLazyState* state);

    NLLazyState* getState() const { return _state; }

private:
    NLLazyState* _state {nullptr};
};

// One value an nl.lazy_fill keeps: the row its region yields, the constant column it is kept
// in, the read copying the one into the other, and the store owning what the constant views,
// null where the view lasts as long as the slot
class NLLazyValue {
public:
    NLLazyValue(const Column* row, Column* constant, NLUnaryFn read, NLValueStore* store);

    const Column* getRow() const { return _row; }
    Column* getConstant() const { return _constant; }
    NLUnaryFn getRead() const { return _read; }
    NLValueStore* getStore() const { return _store; }

private:
    const Column* _row {nullptr};
    Column* _constant {nullptr};
    NLUnaryFn _read {nullptr};
    NLValueStore* _store {nullptr};
};

// nl.if data: the condition, read once per step, and the statements of each region
class NLIfData : public NLFunctionData {
public:
    explicit NLIfData(const bool* condition);
    ~NLIfData() override;

    const bool* getCondition() const { return _condition; }

    NLStmtContainer* getThenStmts() { return &_thenStmts; }
    const NLStmtContainer* getThenStmts() const { return &_thenStmts; }
    NLStmtContainer* getElseStmts() { return &_elseStmts; }
    const NLStmtContainer* getElseStmts() const { return &_elseStmts; }

private:
    const bool* _condition {nullptr};
    NLStmtContainer _thenStmts;
    NLStmtContainer _elseStmts;
};

// nl.subroutine data: the statements of its body, which each nl.call of it runs, the columns
// its chunk arguments stand for, and the subroutine each of its subroutine arguments stands
// for during a call
class NLSubroutineData : public NLFunctionData {
public:
    NLSubroutineData();
    ~NLSubroutineData() override;

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

    void addArgument(Column* argument) { _arguments.push_back(argument); }
    const std::vector<Column*>& getArguments() const { return _arguments; }

    // Where a call of this subroutine reads which subroutine to run
    NLSubroutineData* const* getCell() const { return &_self; }

    // Adds an argument standing for a subroutine. A call of that argument reads the returned
    // cell, which each call of this subroutine fills.
    NLSubroutineData* const* addSubroutineArgument();
    void bindSubroutineArgument(size_t index, NLSubroutineData* subroutine) { _subroutineArguments[index] = subroutine; }

    // The states its limit counter arguments are, each standing for a caller's counter
    // during a call
    void addLimitArgument(NLLimitState* argument) { _limitArguments.push_back(argument); }
    const std::vector<NLLimitState*>& getLimitArguments() const { return _limitArguments; }

private:
    NLStmtContainer _stmts;
    std::vector<Column*> _arguments;
    std::deque<NLSubroutineData*> _subroutineArguments;
    std::vector<NLLimitState*> _limitArguments;
    NLSubroutineData* _self {this};
};

// nl.call data: where to read the subroutine it runs, and what it binds each argument to. A
// chunk argument takes the rows of its chunk by a swap, undone once the body has run. A chunk
// bound to an earlier argument too is copied from that argument, which holds its rows by then.
// A limit counter argument stands for the counter passed, until the body has run.
class NLCallData : public NLFunctionData {
public:
    struct ChunkBinding {
        size_t _argument {0};
        Column* _chunk {nullptr};
        NLSwapFunction _swap {nullptr};
        size_t _boundArgument {0};
    };

    struct SubroutineBinding {
        size_t _argument {0};
        NLSubroutineData* const* _subroutine {nullptr};
    };

    struct LimitBinding {
        size_t _argument {0};
        NLLimitState* _counter {nullptr};
    };

    explicit NLCallData(NLSubroutineData* const* subroutine);
    ~NLCallData() override;

    NLSubroutineData* getSubroutine() const { return *_subroutine; }

    void addChunkBinding(const ChunkBinding& binding) { _chunkBindings.push_back(binding); }
    const std::vector<ChunkBinding>& getChunkBindings() const { return _chunkBindings; }

    void addSubroutineBinding(const SubroutineBinding& binding) { _subroutineBindings.push_back(binding); }
    const std::vector<SubroutineBinding>& getSubroutineBindings() const { return _subroutineBindings; }

    void addLimitBinding(const LimitBinding& binding) { _limitBindings.push_back(binding); }
    const std::vector<LimitBinding>& getLimitBindings() const { return _limitBindings; }

private:
    NLSubroutineData* const* _subroutine {nullptr};
    std::vector<ChunkBinding> _chunkBindings;
    std::vector<SubroutineBinding> _subroutineBindings;
    std::vector<LimitBinding> _limitBindings;
};

// nl.lazy_fill data: the slot, the chunk whose rows say whether a row reaches the op, the
// statements of its region and the values they compute
class NLLazyFillData : public NLFunctionData {
public:
    NLLazyFillData(NLLazyState* state, const Column* rows);
    ~NLLazyFillData() override;

    NLLazyState* getState() const { return _state; }
    const Column* getRows() const { return _rows; }

    NLStmtContainer* getStmts() { return &_stmts; }
    const NLStmtContainer* getStmts() const { return &_stmts; }

    const std::vector<NLLazyValue>& getValues() const { return _values; }
    void addValue(const NLLazyValue& value) { _values.push_back(value); }

private:
    NLLazyState* _state {nullptr};
    const Column* _rows {nullptr};
    NLStmtContainer _stmts;
    std::vector<NLLazyValue> _values;
};

}
