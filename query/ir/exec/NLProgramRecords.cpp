#include "NLProgramRecords.h"

#include "columns/Column.h"

using namespace db;

NLRecordTable::NLRecordTable() {
}

NLRecordTable::~NLRecordTable() {
}

void NLRecordTable::addField(const Field& field) {
    _fields.push_back(field);
}

size_t NLRecordTable::getRowCount() const {
    if (_fields.empty()) {
        return 0;
    }

    return _fields.front()._column->size();
}

void NLRecordTable::reset() {
    _values.clear();

    for (const Field& field : _fields) {
        field._column->clear();
        field._fillNull(field._column, 1);
    }
}

NLRecordTablesResetData::NLRecordTablesResetData(const std::vector<std::unique_ptr<NLRecordTable>>* tables)
    : _tables(tables)
{
}

NLRecordTablesResetData::~NLRecordTablesResetData() {
}

NLKeepRecordsData::NLKeepRecordsData(NLRecordTable* table, ColumnVector<uint64_t>* handles)
    : _table(table),
    _handles(handles)
{
}

NLKeepRecordsData::~NLKeepRecordsData() {
}

void NLKeepRecordsData::addAppend(const NLSortCollectData::Append& append) {
    _appends.push_back(append);
}

NLRecordFieldData::NLRecordFieldData(const Column* handles,
                                     NLHandleRowsFunction handleRows,
                                     const Column* fieldColumn,
                                     NLGatherFunction gather,
                                     Column* result)
    : _handles(handles),
    _handleRows(handleRows),
    _fieldColumn(fieldColumn),
    _gather(gather),
    _result(result)
{
}

NLRecordFieldData::~NLRecordFieldData() {
}

NLRecordMapFieldData::NLRecordMapFieldData(const Column* maps, std::string_view key, NLMapFieldFunction read, Column* result)
    : _maps(maps),
    _key(key),
    _read(read),
    _result(result)
{
}

NLRecordMapFieldData::~NLRecordMapFieldData() {
}

NLRecordToMapData::NLRecordToMapData(const Column* records, Column* result, NLRecordToMapFunction build, NLStepBuffers* stepBuffers)
    : _records(records),
    _result(result),
    _build(build),
    _stepBuffers(stepBuffers)
{
}

NLRecordToMapData::~NLRecordToMapData() {
}

void NLRecordToMapData::addEntry(const Entry& entry) {
    _entries.push_back(entry);
}
