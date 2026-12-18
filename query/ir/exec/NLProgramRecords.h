#pragma once

#include <stddef.h>
#include <stdint.h>
#include <memory>
#include <string_view>
#include <vector>

#include "NLColumnFunctions.h"
#include "NLFunctionData.h"
#include "NLProgramLists.h"
#include "NLProgramRows.h"
#include "NLValueStore.h"
#include "buffers/ChunkVector.h"

namespace db {

class Column;
class NLStepBuffers;

// The records of one type a program keeps for a whole run: a column per field and a row per
// record, appended by every nl.keep_records of the type and read by handle, the number of
// the row. Row 0 holds null in every field: it is the row a missing handle reads.
class NLRecordTable {
public:
    struct Field {
        Column* _column {nullptr};
        NLFillNullFunction _fillNull {nullptr};
    };

    NLRecordTable();
    ~NLRecordTable();

    NLRecordTable(const NLRecordTable&) = delete;
    NLRecordTable& operator=(const NLRecordTable&) = delete;

    void addField(const Field& field);

    const std::vector<Field>& fields() const { return _fields; }
    Column* column(size_t fieldIndex) const { return _fields[fieldIndex]._column; }

    size_t getRowCount() const;

    // The values the columns hold, copied in as NLRowState::values' are
    NLValueStore& values() { return _values; }

    // Empties every column and writes the null row again
    void reset();

private:
    std::vector<Field> _fields;
    NLValueStore _values;
};

// Empties the record tables of a program, once at the start of the run
class NLRecordTablesResetData : public NLFunctionData {
public:
    explicit NLRecordTablesResetData(const std::vector<std::unique_ptr<NLRecordTable>>* tables);
    ~NLRecordTablesResetData() override;

    const std::vector<std::unique_ptr<NLRecordTable>>& tables() const { return *_tables; }

private:
    const std::vector<std::unique_ptr<NLRecordTable>>* _tables {nullptr};
};

// nl.keep_records data: the append of each field chunk onto its column of the table, and the
// chunk the handles of the rows written go to
class NLKeepRecordsData : public NLFunctionData {
public:
    NLKeepRecordsData(NLRecordTable* table, ColumnVector<uint64_t>* handles);
    ~NLKeepRecordsData() override;

    NLRecordTable* getTable() const { return _table; }
    ColumnVector<uint64_t>* getHandles() const { return _handles; }

    const std::vector<NLSortCollectData::Append>& appends() const { return _appends; }
    void addAppend(const NLSortCollectData::Append& append);

private:
    NLRecordTable* _table {nullptr};
    ColumnVector<uint64_t>* _handles {nullptr};
    std::vector<NLSortCollectData::Append> _appends;
};

// The rows of its table a chunk of handles names, a row holding no handle naming row 0. One
// per column a chunk of handles rides, selected during translation.
using NLHandleRowsFunction = void (*)(const Column* handles, ChunkVector<size_t>& rows);

// nl.record_field data over handles: the field's column of the table, gathered at the rows
// the handles name
class NLRecordFieldData : public NLFunctionData {
public:
    NLRecordFieldData(const Column* handles,
                      NLHandleRowsFunction handleRows,
                      const Column* fieldColumn,
                      NLGatherFunction gather,
                      Column* result);
    ~NLRecordFieldData() override;

    const Column* getHandles() const { return _handles; }
    NLHandleRowsFunction getHandleRows() const { return _handleRows; }
    const Column* getFieldColumn() const { return _fieldColumn; }
    NLGatherFunction getGather() const { return _gather; }
    Column* getResult() const { return _result; }
    ChunkVector<size_t>& rows() { return _rows; }

private:
    const Column* _handles {nullptr};
    NLHandleRowsFunction _handleRows {nullptr};
    const Column* _fieldColumn {nullptr};
    NLGatherFunction _gather {nullptr};
    Column* _result {nullptr};
    ChunkVector<size_t> _rows;
};

// Writes, for every row of a chunk of maps, the value its map holds under @param key into
// @param result: null where the row holds no map. One per map column and result column,
// selected during translation.
using NLMapFieldFunction = void (*)(const Column* maps, std::string_view key, Column* result);

// nl.record_field data over records built as maps
class NLRecordMapFieldData : public NLFunctionData {
public:
    NLRecordMapFieldData(const Column* maps, std::string_view key, NLMapFieldFunction read, Column* result);
    ~NLRecordMapFieldData() override;

    const Column* getMaps() const { return _maps; }
    std::string_view getKey() const { return _key; }
    NLMapFieldFunction getRead() const { return _read; }
    Column* getResult() const { return _result; }

private:
    const Column* _maps {nullptr};
    std::string_view _key;
    NLMapFieldFunction _read {nullptr};
    Column* _result {nullptr};
};

class NLRecordToMapData;

// Builds the maps of a chunk of handles, or of lists of handles, into @param result. One per
// operand column, selected during translation.
using NLRecordToMapFunction = void (*)(const NLRecordToMapData* data);

// nl.record_to_map data: the table the handles name rows of, how each field of a row is read
// into a map, and the buffers the maps and the lists holding them are built in
class NLRecordToMapData : public NLFunctionData {
public:
    struct Entry {
        std::string_view _key;
        const Column* _column {nullptr};
        NLMapValueReadFunction _read {nullptr};
    };

    NLRecordToMapData(const Column* records, Column* result, NLRecordToMapFunction build, NLStepBuffers* stepBuffers);
    ~NLRecordToMapData() override;

    const Column* getRecords() const { return _records; }
    Column* getResult() const { return _result; }
    NLRecordToMapFunction getBuild() const { return _build; }
    NLStepBuffers* getStepBuffers() const { return _stepBuffers; }

    const std::vector<Entry>& entries() const { return _entries; }
    void addEntry(const Entry& entry);

private:
    const Column* _records {nullptr};
    Column* _result {nullptr};
    NLRecordToMapFunction _build {nullptr};
    NLStepBuffers* _stepBuffers {nullptr};
    std::vector<Entry> _entries;
};

}
