#include "NLTranslator.h"

#include "NLChunkTypes.h"
#include "NLOps.h"

#include "mlir/IR/BuiltinAttributes.h"

#include "NullLiteralType.h"

#include "NLExecutor.h"
#include "NLTranslatorChunkTypes.h"
#include "IRViewOwners.h"

#include "IRException.h"

using namespace db;

namespace {

// Whether what the step of @param stepBlock owns ends with @param loop: the step block is inside
// the loop. A subroutine defined inside the loop has every call inside it too, and one defined
// outside it has its body outside it.
bool endsWithLoop(mlir::Block* stepBlock, mlir::Operation* loop) {
    return loop->isAncestor(stepBlock->getParentOp());
}

}

namespace nl = mlir::nl;
namespace storage = mlir::storage;

NLRecordTable* NLTranslator::recordTableFor(storage::RecordType recordType) {
    const auto tableIt = _recordTables.find(recordType);
    if (tableIt != _recordTables.end()) {
        return tableIt->second;
    }

    NLRecordTable* const table = _program->allocRecordTable();
    ownHandlesInRunTable(table->values());

    for (const mlir::Type fieldType : recordType.getFieldTypes()) {
        const mlir::Type columnType = nl::ChunkType::get(fieldType.getContext(), fieldType);

        const bool holdsNull = mlir::isa<storage::NullableType>(fieldType) || mlir::holdsItsOwnNull(fieldType);
        if (!holdsNull) {
            throw IRException("a record table keeps each field in a column that can hold null");
        }

        table->addField(NLRecordTable::Field {
            ._column = allocColumnForChunkType(columnType),
            ._fillNull = selectFillNullForChunkType(columnType),
        });
    }

    _recordTables[recordType] = table;

    return table;
}

void NLTranslator::setHandleDestination(NLValueStore& store, mlir::Block* block) {
    releaseAtLoopExit(store, block);

    if (IRViewOwners::stepBlockOf(block) == _functionBody) {
        ownHandlesInRunTable(store);
    } else {
        size_t begin = 0;
        size_t end = 0;
        _viewOwners->getStepInterval(block, begin, end);

        store.setHandleInterval(begin, end);
    }
}

void NLTranslator::releaseAtLoopExit(NLValueStore& store, mlir::Block* block) {
    _releasedStores.emplace_back(IRViewOwners::stepBlockOf(block), &store);
}

void NLTranslator::releaseAtLoopExit(NLCompactingValueStore& stores, mlir::Block* block) {
    for (NLValueStore& store : stores.getStores()) {
        releaseAtLoopExit(store, block);
    }
}

NLStepBuffers* NLTranslator::allocStepBuffers(mlir::Operation* op) {
    NLStepBuffers* const stepBuffers = _program->allocStepBuffers();
    _releasedStepBuffers.emplace_back(IRViewOwners::stepBlockOf(op->getBlock()), stepBuffers);

    return stepBuffers;
}

void NLTranslator::translateLoopRelease(nl::For forLoop, NLStmtContainer* body) {
    if (IRViewOwners::stepBlockOf(forLoop->getBlock()) != _functionBody) {
        return;
    }

    NLReleaseData* data = _program->allocFunctionData<NLReleaseData>();

    for (const auto& [stepBlock, store] : _releasedStores) {
        if (endsWithLoop(stepBlock, forLoop)) {
            data->addStore(store);
        }
    }

    for (const auto& [stepBlock, stepBuffers] : _releasedStepBuffers) {
        if (endsWithLoop(stepBlock, forLoop)) {
            data->addStepBuffers(stepBuffers);
        }
    }

    if (!data->getStores().empty() || !data->getStepBuffers().empty()) {
        body->emplaceStmt(&NLExecutor::runRelease, data);
    }
}

void NLTranslator::ownHandlesInRunTable(NLValueStore& store) {
    ListTable* const table = _program->getListTable();
    setStepLifetime(table->getLifetime(), _functionBody);
    store.setRunTable(table);
}

void NLTranslator::setStepLifetime(ListSlotLifetime& lifetime, mlir::Block* block) {
    size_t begin = 0;
    size_t end = 0;
    _viewOwners->getStepInterval(block, begin, end);

    lifetime.setInterval(begin, end);
}

void NLTranslator::translateKeepRecords(nl::KeepRecords keep, NLStmtContainer* body) {
    const mlir::Value handlesValue = keep.getResult();
    const auto handlesType = mlir::cast<nl::ChunkType>(handlesValue.getType());
    const storage::RecordType recordType = mlir::cast<storage::RecordRefType>(handlesType.getElementType()).getRecordType();

    NLRecordTable* const table = recordTableFor(recordType);
    ColumnVector<uint64_t>* const handles = static_cast<ColumnVector<uint64_t>*>(allocColumn(handlesValue));

    NLKeepRecordsData* data = _program->allocFunctionData<NLKeepRecordsData>(table, handles);

    // The fields of the type are sorted by name, and the chunks are in the order the op
    // wrote its keys in
    const llvm::ArrayRef<mlir::StringAttr> fieldNames = recordType.getFieldNames();

    for (const auto& [key, valueChunk] : llvm::zip_equal(keep.getKeys(), keep.getValues())) {
        const llvm::StringRef keyName = mlir::cast<mlir::StringAttr>(key).getValue();
        const auto fieldIt = std::ranges::find(fieldNames, keyName, &mlir::StringAttr::getValue);

        Column* const fieldColumn = table->column(static_cast<size_t>(fieldIt - fieldNames.begin()));

        const bool keepsViews = _viewOwners->outlives(valueChunk, _functionBody);
        const NLOwnedAppendFunction appendOwned = keepsViews ? nullptr : NLExecutor::selectOwnedAppendFunction(fieldColumn);
        const NLAppendFunction append = appendOwned ? nullptr : selectAppendForChunkType(valueChunk.getType());

        data->addAppend(NLSortCollectData::Append {getColumn(valueChunk), fieldColumn, append, appendOwned});
    }

    body->emplaceStmt(&NLExecutor::runKeepRecords, data);
}

void NLTranslator::translateRecordField(nl::RecordField field, NLStmtContainer* body) {
    const mlir::Value recordValue = field.getRecord();
    const mlir::Type recordChunkType = recordValue.getType();
    const mlir::Value resultValue = field.getResult();
    const llvm::StringRef key = field.getKey();

    const Column* const records = getColumn(recordValue);
    if (isConstantColumn(records)) {
        throw IRException("nl.record_field reads a chunk that carries rows");
    }

    Column* const result = allocColumn(resultValue);
    const bool mayHoldNoRecord = isNullableChunkType(recordChunkType);

    if (nl::holdsRecords(recordChunkType)) {
        NLRecordMapFieldData* data = _program->allocFunctionData<NLRecordMapFieldData>(records,
                                                                                         ownedCharacters(key),
                                                                                         selectMapFieldRead(resultValue.getType(), mayHoldNoRecord),
                                                                                         result);
        body->emplaceStmt(&NLExecutor::runRecordMapField, data);
        return;
    }

    const storage::RecordType recordType = storage::recordTypeOf(mlir::cast<nl::ChunkType>(recordChunkType).getElementType());
    const llvm::ArrayRef<mlir::StringAttr> fieldNames = recordType.getFieldNames();
    const auto fieldIt = std::ranges::find(fieldNames, key, &mlir::StringAttr::getValue);

    NLRecordTable* const table = recordTableFor(recordType);
    const Column* const fieldColumn = table->column(static_cast<size_t>(fieldIt - fieldNames.begin()));

    NLRecordFieldData* data = _program->allocFunctionData<NLRecordFieldData>(records,
                                                                               NLExecutor::selectHandleRows(mayHoldNoRecord),
                                                                               fieldColumn,
                                                                               selectGatherForChunkType(resultValue.getType()),
                                                                               result);
    body->emplaceStmt(&NLExecutor::runRecordField, data);
}

NLMapFieldFunction NLTranslator::selectMapFieldRead(mlir::Type resultChunkType, bool mapsAreNullable) {
    const mlir::Type element = mlir::cast<nl::ChunkType>(resultChunkType).getElementType();

    if (const auto nullableType = mlir::dyn_cast<storage::NullableType>(element)) {
        return NLExecutor::selectMapFieldValueRead(mapsAreNullable, chunkKindFromNullableValue(nullableType.getValueType()));
    } else if (mlir::isa<storage::NodeIDType>(element)) {
        return NLExecutor::selectMapFieldNodeRead(mapsAreNullable);
    } else if (mlir::isa<storage::EdgeIDType>(element)) {
        return NLExecutor::selectMapFieldEdgeRead(mapsAreNullable);
    } else if (mlir::isa<storage::PathType>(element)) {
        return NLExecutor::selectMapFieldPathRead(mapsAreNullable);
    } else if (mlir::isa<storage::AnyType>(element)) {
        return NLExecutor::selectMapFieldCellRead(mapsAreNullable);
    }

    throw IRException("nl.record_field reads a field into a nullable chunk, or one of entities, paths or tagged cells");
}

void NLTranslator::translateRecordToMap(nl::RecordToMap toMap, NLStmtContainer* body) {
    const mlir::Value recordsValue = toMap.getRecords();
    const mlir::Type recordsType = recordsValue.getType();
    const mlir::Type element = mlir::cast<nl::ChunkType>(recordsType).getElementType();

    const Column* const records = getColumn(recordsValue);
    if (isConstantColumn(records)) {
        throw IRException("nl.record_to_map reads a chunk that carries rows");
    }

    Column* const result = allocColumn(toMap.getResult());

    const bool isNullable = isNullableChunkType(recordsType);
    const bool namesRecordsInLists = !nl::holdsRecordHandles(recordsType);

    NLRecordToMapData* data = _program->allocFunctionData<NLRecordToMapData>(records,
                                                                               result,
                                                                               NLExecutor::selectRecordToMap(namesRecordsInLists, isNullable),
                                                                               allocStepBuffers(toMap));

    // The record the handles name sits below any nullable and any list
    mlir::Type leaf = element;
    while (!mlir::isa<storage::RecordRefType>(leaf)) {
        const auto nullableType = mlir::dyn_cast<storage::NullableType>(leaf);
        leaf = nullableType ? nullableType.getValueType() : mlir::cast<storage::ListType>(leaf).getElementType();
    }

    const storage::RecordType recordType = mlir::cast<storage::RecordRefType>(leaf).getRecordType();
    NLRecordTable* const table = recordTableFor(recordType);

    const llvm::ArrayRef<mlir::StringAttr> fieldNames = recordType.getFieldNames();
    const llvm::ArrayRef<mlir::Type> fieldTypes = recordType.getFieldTypes();

    for (size_t fieldIndex = 0; fieldIndex < fieldNames.size(); fieldIndex++) {
        const mlir::Type columnType = nl::ChunkType::get(leaf.getContext(), fieldTypes[fieldIndex]);

        data->addEntry(NLRecordToMapData::Entry {
            ._key = ownedCharacters(fieldNames[fieldIndex].getValue()),
            ._column = table->column(fieldIndex),
            ._read = selectMapValueRead(columnType),
        });
    }

    body->emplaceStmt(&NLExecutor::runRecordToMap, data);
}
