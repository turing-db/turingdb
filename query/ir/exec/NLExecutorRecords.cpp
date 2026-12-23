#include "NLExecutor.h"

#include <stdint.h>
#include <algorithm>
#include <numeric>
#include <optional>
#include <string_view>
#include <vector>

#include "ID.h"
#include "CellUtils.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

#include "NLColumnKernels.h"
#include "NLProgram.h"
#include "NLStepBuffers.h"

#include "IRException.h"
#include "BioAssert.h"

using namespace db;

namespace {

void plainHandleRows(const Column* handles, std::vector<size_t>& rows) {
    const std::vector<uint64_t>& handlesRaw = static_cast<const ColumnVector<uint64_t>*>(handles)->getRaw();

    rows.resize(handlesRaw.size());
    std::copy(handlesRaw.begin(), handlesRaw.end(), rows.begin());
}

void nullableHandleRows(const Column* handles, std::vector<size_t>& rows) {
    const ColumnOptVector<uint64_t>* nullableHandles = static_cast<const ColumnOptVector<uint64_t>*>(handles);
    const size_t rowCount = nullableHandles->size();

    rows.resize(rowCount);

    for (size_t row = 0; row < rowCount; row++) {
        rows[row] = nullableHandles->isValid(row) ? nullableHandles->getValue(row) : 0;
    }
}

std::optional<MapView> mapOfRow(const ColumnVector<MapView>* maps, size_t row) {
    return maps->getRaw()[row];
}

std::optional<MapView> mapOfRow(const ColumnOptVector<MapView>* maps, size_t row) {
    return maps->get(row);
}

// The value row @param row's map holds under @param key: null where the row holds no map
template <typename MapColumn>
CellView fieldCell(const MapColumn* maps, size_t row, std::string_view key) {
    const std::optional<MapView> map = mapOfRow(maps, row);
    if (!map) {
        return CellView::nullElement();
    }

    for (const MapEntryView entry : *map) {
        if (entry.getKey() == key) {
            return entry.getValue();
        }
    }

    return CellView::nullElement();
}

template <typename MapColumn, typename Primitive>
void mapFieldValueRead(const Column* maps, std::string_view key, Column* result) {
    const MapColumn* typedMaps = static_cast<const MapColumn*>(maps);
    ColumnOptVector<Primitive>* typedResult = static_cast<ColumnOptVector<Primitive>*>(result);

    constexpr CellTag expectedTag = TypeToCellTag<Primitive>::Tag;

    typedResult->assignRows(typedMaps->size(), [typedMaps, key](size_t row) -> std::optional<Primitive> {
        const CellView value = fieldCell(typedMaps, row, key);
        const CellTag tag = value.getTag();

        if (tag == CellTag::Null) {
            return std::nullopt;
        }

        bioassert(tag == expectedTag, "A field of a record does not have the type its record gives it.");

        return value.getAs<Primitive>();
    });
}

template <typename MapColumn, typename IDType>
void mapFieldValidIDRead(const Column* maps, std::string_view key, Column* result) {
    const MapColumn* typedMaps = static_cast<const MapColumn*>(maps);
    const size_t rowCount = typedMaps->size();

    std::vector<IDType>& resultRaw = static_cast<ColumnVector<IDType>*>(result)->getRaw();
    resultRaw.resize(rowCount);

    constexpr CellTag expectedTag = TypeToCellTag<IDType>::Tag;

    for (size_t row = 0; row < rowCount; row++) {
        const CellView value = fieldCell(typedMaps, row, key);
        const CellTag tag = value.getTag();

        if (tag == CellTag::Null) {
            resultRaw[row] = IDType {};
            continue;
        }

        bioassert(tag == expectedTag, "A field of a record does not hold the entity its record gives it.");

        resultRaw[row] = value.getAs<IDType>();
    }
}

template <typename MapColumn>
void mapFieldPathRead(const Column* maps, std::string_view key, Column* result) {
    const MapColumn* typedMaps = static_cast<const MapColumn*>(maps);
    const size_t rowCount = typedMaps->size();

    std::vector<GraphPath>& resultRaw = static_cast<ColumnVector<GraphPath>*>(result)->getRaw();
    resultRaw.resize(rowCount);

    for (size_t row = 0; row < rowCount; row++) {
        const CellView value = fieldCell(typedMaps, row, key);
        const CellTag tag = value.getTag();

        if (tag == CellTag::Null) {
            resultRaw[row].clear();
            continue;
        }

        bioassert(tag == CellTag::Path, "A field of a record does not hold the path its record gives it.");

        resultRaw[row].assign(value.getAs<PathView>());
    }
}

template <typename MapColumn>
void mapFieldCellRead(const Column* maps, std::string_view key, Column* result) {
    const MapColumn* typedMaps = static_cast<const MapColumn*>(maps);
    const size_t rowCount = typedMaps->size();

    std::vector<CellView>& resultRaw = static_cast<ColumnVector<CellView>*>(result)->getRaw();
    resultRaw.resize(rowCount);

    for (size_t row = 0; row < rowCount; row++) {
        resultRaw[row] = fieldCell(typedMaps, row, key);
    }
}

// The map of row @param tableRow of the table, built into the buffers of @param data
MapView buildRecordMap(const NLRecordToMapData* data, size_t tableRow, std::vector<MapBuffer<>::MapKeyValuePair>& entries) {
    NLStepBuffers* const stepBuffers = data->getStepBuffers();

    entries.clear();
    for (const NLRecordToMapData::Entry& entry : data->entries()) {
        entries.push_back(MapBuffer<>::MapKeyValuePair {
            .key = entry._key,
            .value = entry._read(entry._column, tableRow, stepBuffers),
        });
    }

    return stepBuffers->mapBuffer().insert(entries);
}

void plainHandlesToMaps(const NLRecordToMapData* data) {
    const std::vector<uint64_t>& handles = static_cast<const ColumnVector<uint64_t>*>(data->getRecords())->getRaw();

    std::vector<MapView>& resultRaw = static_cast<ColumnVector<MapView>*>(data->getResult())->getRaw();
    resultRaw.resize(handles.size());

    std::vector<MapBuffer<>::MapKeyValuePair> entries;

    for (size_t row = 0; row < handles.size(); row++) {
        resultRaw[row] = buildRecordMap(data, handles[row], entries);
    }
}

void nullableHandlesToMaps(const NLRecordToMapData* data) {
    const ColumnOptVector<uint64_t>* handles = static_cast<const ColumnOptVector<uint64_t>*>(data->getRecords());
    ColumnOptVector<MapView>* result = static_cast<ColumnOptVector<MapView>*>(data->getResult());

    std::vector<MapBuffer<>::MapKeyValuePair> entries;

    result->assignRows(handles->size(), [data, handles, &entries](size_t row) -> std::optional<MapView> {
        if (!handles->isValid(row)) {
            return std::nullopt;
        }

        return buildRecordMap(data, handles->getValue(row), entries);
    });
}

// The list holding, for each handle of @param handles, the map of its record: a nested list
// becomes the list of its own, and a null stays one. The lists are walked with a stack of
// their own, so a list nested to any depth builds without recursion.
ListView buildRecordMapList(const NLRecordToMapData* data, ListView handles, std::vector<MapBuffer<>::MapKeyValuePair>& entries) {
    struct Level {
        ListView _source;
        size_t _next {0};
        std::vector<ListBuffer<>::ListItemVariant> _items;
    };

    QueryListBuffer& listBuffer = data->getStepBuffers()->listBuffer();

    std::vector<Level> levels;
    levels.push_back(Level {._source = handles});

    while (true) {
        Level& level = levels.back();
        const std::span<const CellView> elements = level._source.elements();

        if (level._next == elements.size()) {
            const ListView built = listBuffer.insert(level._items);
            levels.pop_back();

            if (levels.empty()) {
                return built;
            }

            levels.back()._items.push_back(built);
            continue;
        }

        const CellView element = elements[level._next];
        level._next++;

        const CellTag tag = element.getTag();

        if (tag == CellTag::Null) {
            level._items.push_back(PropertyNull {});
        } else if (tag == CellTag::ListView) {
            levels.push_back(Level {._source = element.getAs<ListView>()});
        } else {
            bioassert(tag == CellTag::UInt, "An element of a list of record handles is not a handle.");
            level._items.push_back(buildRecordMap(data, element.getAs<types::UInt64::Primitive>(), entries));
        }
    }
}

void plainHandleListsToMaps(const NLRecordToMapData* data) {
    const std::vector<ListView>& lists = static_cast<const ColumnVector<ListView>*>(data->getRecords())->getRaw();

    std::vector<ListView>& resultRaw = static_cast<ColumnVector<ListView>*>(data->getResult())->getRaw();
    resultRaw.resize(lists.size());

    std::vector<MapBuffer<>::MapKeyValuePair> entries;

    for (size_t row = 0; row < lists.size(); row++) {
        resultRaw[row] = buildRecordMapList(data, lists[row], entries);
    }
}

void nullableHandleListsToMaps(const NLRecordToMapData* data) {
    const ColumnOptVector<ListView>* lists = static_cast<const ColumnOptVector<ListView>*>(data->getRecords());
    ColumnOptVector<ListView>* result = static_cast<ColumnOptVector<ListView>*>(data->getResult());

    std::vector<MapBuffer<>::MapKeyValuePair> entries;

    result->assignRows(lists->size(), [data, lists, &entries](size_t row) -> std::optional<ListView> {
        if (!lists->isValid(row)) {
            return std::nullopt;
        }

        return buildRecordMapList(data, lists->getValue(row), entries);
    });
}

}

void NLExecutor::runRecordTablesReset(NLExecutionContext*, NLFunctionData* data) {
    const NLRecordTablesResetData* reset = static_cast<NLRecordTablesResetData*>(data);

    for (const std::unique_ptr<NLRecordTable>& table : reset->tables()) {
        table->reset();
    }
}

void NLExecutor::runKeepRecords(NLExecutionContext*, NLFunctionData* data) {
    const NLKeepRecordsData* keep = static_cast<NLKeepRecordsData*>(data);
    NLRecordTable* const table = keep->getTable();

    const size_t firstRow = table->getRowCount();

    for (const NLSortCollectData::Append& append : keep->appends()) {
        appendCollectedChunk(append, table->values());
    }

    std::vector<uint64_t>& handles = keep->getHandles()->getRaw();
    handles.resize(table->getRowCount() - firstRow);
    std::iota(handles.begin(), handles.end(), firstRow);
}

void NLExecutor::runRecordField(NLExecutionContext*, NLFunctionData* data) {
    NLRecordFieldData* field = static_cast<NLRecordFieldData*>(data);

    std::vector<size_t>& rows = field->rows();
    field->getHandleRows()(field->getHandles(), rows);

    field->getGather()(field->getFieldColumn(), rows, field->getResult());
}

void NLExecutor::runRecordMapField(NLExecutionContext*, NLFunctionData* data) {
    const NLRecordMapFieldData* field = static_cast<NLRecordMapFieldData*>(data);

    field->getRead()(field->getMaps(), field->getKey(), field->getResult());
}

void NLExecutor::runRecordToMap(NLExecutionContext*, NLFunctionData* data) {
    const NLRecordToMapData* toMap = static_cast<NLRecordToMapData*>(data);

    toMap->getStepBuffers()->clear();
    toMap->getBuild()(toMap);
}

NLHandleRowsFunction NLExecutor::selectHandleRows(bool handlesAreNullable) {
    return handlesAreNullable ? &nullableHandleRows : &plainHandleRows;
}

NLMapFieldFunction NLExecutor::selectMapFieldValueRead(bool mapsAreNullable, NLChunkKind kind) {
    NLMapFieldFunction selected = nullptr;
    dispatchOptChunkKind(kind, [&]<typename Element>() {
        selected = mapsAreNullable ? &mapFieldValueRead<ColumnOptVector<MapView>, Element>
                                   : &mapFieldValueRead<ColumnVector<MapView>, Element>;
    });

    return selected;
}

NLMapFieldFunction NLExecutor::selectMapFieldNodeRead(bool mapsAreNullable) {
    return mapsAreNullable ? &mapFieldValidIDRead<ColumnOptVector<MapView>, NodeID>
                           : &mapFieldValidIDRead<ColumnVector<MapView>, NodeID>;
}

NLMapFieldFunction NLExecutor::selectMapFieldEdgeRead(bool mapsAreNullable) {
    return mapsAreNullable ? &mapFieldValidIDRead<ColumnOptVector<MapView>, EdgeID>
                           : &mapFieldValidIDRead<ColumnVector<MapView>, EdgeID>;
}

NLMapFieldFunction NLExecutor::selectMapFieldPathRead(bool mapsAreNullable) {
    return mapsAreNullable ? &mapFieldPathRead<ColumnOptVector<MapView>>
                           : &mapFieldPathRead<ColumnVector<MapView>>;
}

NLMapFieldFunction NLExecutor::selectMapFieldCellRead(bool mapsAreNullable) {
    return mapsAreNullable ? &mapFieldCellRead<ColumnOptVector<MapView>>
                           : &mapFieldCellRead<ColumnVector<MapView>>;
}

NLRecordToMapFunction NLExecutor::selectRecordToMap(bool namesRecordsInLists, bool isNullable) {
    if (namesRecordsInLists) {
        return isNullable ? &nullableHandleListsToMaps : &plainHandleListsToMaps;
    }

    return isNullable ? &nullableHandlesToMaps : &plainHandlesToMaps;
}
