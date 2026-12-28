#include "NLTranslator.h"

#include <span>

#include "NLChunkTypes.h"
#include "NLOps.h"

#include "mlir/IR/Block.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"

#include "NLExecutor.h"
#include "NLTranslatorChunkTypes.h"
#include "IRViewOwners.h"

#include "LocalMemory.h"
#include "IRException.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

void NLTranslator::translateHashJoinBuffer(nl::HashJoinBuffer buffer, NLStmtContainer* body) {
    // Allocate the runtime build side and map the handle to it, so the collect and the
    // probe that name the handle share the same buffers and index. The buffer columns
    // themselves are allocated by the collect, which knows their types.
    NLHashJoinState* state = _program->allocHashJoinState();
    _hashJoinStates[buffer.getState()] = state;
    releaseAtLoopExit(state->values(), buffer->getBlock());

    // The reset empties the buffers and the index each time the block holding this
    // nl.hash_join_buffer runs: once at function scope for a top-level join.
    NLHashJoinResetData* resetData = _program->allocFunctionData<NLHashJoinResetData>(state);
    body->emplaceStmt(&NLExecutor::runHashJoinReset, resetData);
}

void NLTranslator::translateHashJoinCollect(nl::HashJoinCollect collect, NLStmtContainer* body) {
    const mlir::Value collectState = collect.getState();
    NLHashJoinState* state = hashJoinStateFor(collectState);

    // The buffers are allocated once, by the single collect feeding a build side.
    // Generated IR has exactly one collect per build side; a second would append to the
    // same buffers and index the same rows twice, so it is rejected here.
    if (!state->buffers().empty()) {
        throw IRException("an nl.hash_join_buffer must be fed by a single nl.hash_join_collect");
    }

    const mlir::OperandRange columns = collect.getColumns();
    nl::HashJoinBuffer buffer = hashJoinBufferOf(collectState);
    const uint64_t buildKey = buffer.getBuildKey();
    if (buildKey >= columns.size()) {
        throw IRException("hash join build key column index is out of range");
    }

    NLHashJoinCollectData* data = _program->allocFunctionData<NLHashJoinCollectData>(state);

    // One growing buffer per build column, row-aligned. The buffer keeps the column's
    // element type; the append copies a chunk's rows onto its tail, exactly as a sort
    // accumulates them. The types are recorded beside them for the probe, which declares
    // these columns among its own results and is checked against what was allocated here.
    llvm::SmallVector<mlir::Type, 4>& buildTypes = _hashJoinBuildTypes[collectState];

    for (const mlir::Value column : columns) {
        const mlir::Type chunkType = column.getType();
        buildTypes.push_back(chunkType);

        Column* bufferColumn = allocColumnForChunkType(chunkType);
        state->addColumnBuffer(bufferColumn);

        const bool keepsViews = _viewOwners->outlives(column, buffer->getBlock());
        const NLOwnedAppendFunction appendOwned = keepsViews ? nullptr : NLExecutor::selectOwnedAppendFunction(bufferColumn);
        const NLAppendFunction append = appendOwned ? nullptr : selectAppendForChunkType(chunkType);

        data->addAppend(NLSortCollectData::Append {getColumn(column),
                                                   bufferColumn,
                                                   append,
                                                   appendOwned});
    }

    // The key is one of those columns, read a second time to chain each row under its
    // hash; the match gate keeps a row no probe key can match - a null, a NaN - out of
    // the index.
    const mlir::Value keyColumn = columns[buildKey];
    data->setKeyColumns(getColumn(keyColumn),
                        state->buffer(buildKey),
                        selectJoinKeyFunctionsForChunkType(keyColumn.getType()));
    data->getHashScratch()->reserve(_program->getChunkSize());

    body->emplaceStmt(&NLExecutor::runHashJoinCollect, data);
}

void NLTranslator::translateHashJoinProbeLoop(const IteratorConfig& config,
                                              mlir::Block& loopBody,
                                              NLLimitState* limit,
                                              NLStmtContainer* body) {
    const mlir::Value probeState = config._hashJoinState;
    NLHashJoinState* state = hashJoinStateFor(probeState);

    const std::span<const mlir::Value> columns = config._probeColumns;

    // The build buffers are allocated by the collect, which the lowering places in the
    // build loop ahead of this probe, so by here they say how many columns the build side
    // contributes - and the loop binds one variable per probe column, then one per build
    // column, the order the iterator lays its chunks out in.
    const size_t buildCount = state->buffers().size();
    if (loopBody.getNumArguments() != columns.size() + buildCount) {
        throw IRException("nl.hash_join_probe emits one column per probe column and per build column");
    }

    nl::HashJoinBuffer buffer = hashJoinBufferOf(probeState);
    const uint64_t probeKey = buffer.getProbeKey();
    const uint64_t buildKey = buffer.getBuildKey();
    if (probeKey >= columns.size()) {
        throw IRException("hash join probe key column index is out of range");
    }

    NLHashJoinProbeLoopData* data = _program->allocFunctionData<NLHashJoinProbeLoopData>(state);
    data->setLimit(limit);

    // Reserve the matched-pair scratches so a step that pairs no more than a chunk's worth
    // of rows stays allocation-free, the same as the edge and sort loops' indices.
    data->getProbeIndices()->reserve(_program->getChunkSize());
    data->getBuildIndices()->reserve(_program->getChunkSize());
    data->getHashScratch()->reserve(_program->getChunkSize());

    // A probe column is read from this step's chunk and repeated once per match; a build
    // column is read back from its buffer at the matched row. Both are the gather the
    // edge and sort loops use, over the pair of index scratches the probe fills.
    for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
        const mlir::Value column = columns[columnIndex];

        Column* output = allocColumnForChunkType(column.getType());
        _valueSlots[loopBody.getArgument(static_cast<unsigned>(columnIndex))] = output;

        data->addProbeColumn(NLCarriedColumn(getColumn(column),
                                             output,
                                             selectGatherForChunkType(column.getType())));
    }

    // A build chunk is gathered out of the buffer the collect allocated, so the type the
    // iterator declares has to be the type that buffer holds: reading a column of one
    // element type as another would take its rows apart at the wrong width.
    const llvm::SmallVector<mlir::Type, 4>& buildTypes = _hashJoinBuildTypes[probeState];
    for (size_t columnIndex = 0; columnIndex < buildCount; columnIndex++) {
        const mlir::Value bound = loopBody.getArgument(static_cast<unsigned>(columns.size() + columnIndex));
        const mlir::Type bufferType = buildTypes[columnIndex];

        if (bound.getType() != bufferType) {
            throw IRException("nl.hash_join_probe must declare each build chunk as the chunk type the nl.hash_join_collect appended");
        }

        Column* output = allocColumnForChunkType(bufferType);
        _valueSlots[bound] = output;

        data->addBuildColumn(NLCarriedColumn(state->buffer(columnIndex),
                                             output,
                                             selectGatherForChunkType(bufferType)));
    }

    if (buildKey >= buildTypes.size()) {
        throw IRException("hash join build key column index is out of range");
    }

    const mlir::Value keyColumn = columns[probeKey];
    const mlir::Type keyType = keyColumn.getType();
    const Column* probeKeyColumn = getColumn(keyColumn);
    const Column* buildKeyColumn = state->buffer(buildKey);

    NLJoinKeyFunctions keyFunctions = selectJoinKeyFunctionsForChunkType(keyType);
    if (keyType != buildTypes[buildKey]) {
        keyFunctions._equal = NLExecutor::selectCrossTypeKeyEqualFunction(probeKeyColumn, buildKeyColumn);
    }

    data->setKeyColumns(probeKeyColumn,
                        buildKeyColumn,
                        keyFunctions);

    body->emplaceStmt(&NLExecutor::runHashJoinProbeLoop, data);

    translateBlock(loopBody, data->getStmts());
}

NLHashJoinState* NLTranslator::hashJoinStateFor(mlir::Value handle) const {
    const auto stateIt = _hashJoinStates.find(handle);
    if (stateIt == _hashJoinStates.end()) {
        throw IRException("hash join handle must be produced by an nl.hash_join_buffer");
    }

    return stateIt->second;
}

nl::HashJoinBuffer NLTranslator::hashJoinBufferOf(mlir::Value handle) {
    nl::HashJoinBuffer buffer = handle.getDefiningOp<nl::HashJoinBuffer>();
    if (!buffer) {
        throw IRException("hash join handle must be produced by an nl.hash_join_buffer");
    }

    return buffer;
}

// The join's sibling of selectKeyAppendForChunkType: a key is hashed and compared where it
// lives rather than serialized.
NLJoinKeyFunctions NLTranslator::selectJoinKeyFunctionsForChunkType(mlir::Type chunkType) {
    const auto chunk = mlir::cast<nl::ChunkType>(chunkType);
    const mlir::Type elementType = chunk.getElementType();

    if (const auto nullableType = mlir::dyn_cast<storage::NullableType>(elementType)) {
        return NLExecutor::selectOptJoinKeyFunctions(chunkKindFromNullableValue(nullableType.getValueType()));
    } else if (mlir::isa<storage::AnyType>(elementType)) {
        return NLExecutor::selectCellJoinKeyFunctions();
    }

    return NLExecutor::selectJoinKeyFunctions(chunkKindFromElementType(elementType));
}

void NLTranslator::translateDependentBuffer(nl::DependentBuffer buffer, NLStmtContainer* body) {
    NLDependentBuffer* table = _program->allocDependentBuffer();
    _dependentBuffers[buffer.getState()] = table;
    setHandleDestination(table->values(), buffer->getBlock());

    NLDependentResetData* resetData = _program->allocFunctionData<NLDependentResetData>(table);
    body->emplaceStmt(&NLExecutor::runDependentReset, resetData);
}

void NLTranslator::translateDependentEnter(nl::DependentEnter enter, NLStmtContainer* body) {
    const mlir::Value state = enter.getState();
    NLDependentBuffer* table = dependentBufferFor(state);
    keyDependentBuffer(state, enter.getKeys());

    ColumnVector<uint64_t>* slots = static_cast<ColumnVector<uint64_t>*>(allocColumn(enter.getSlots()));
    NLDependentEnterData* data = _program->allocFunctionData<NLDependentEnterData>(table, slots);

    for (const auto [key, newKey] : llvm::zip_equal(enter.getKeys(), enter.getNewKeys())) {
        data->addKey(NLCarriedColumn(getColumn(key),
                                     allocColumn(newKey),
                                     selectGatherForChunkType(key.getType())));
    }

    _conditions[enter.getKeeps()] = data->getKeeps();

    body->emplaceStmt(&NLExecutor::runDependentEnter, data);
}

void NLTranslator::translateDependentCollect(nl::DependentCollect collect, NLStmtContainer* body) {
    const mlir::Value state = collect.getState();
    NLDependentBuffer* table = dependentBufferFor(state);
    keyDependentBuffer(state, collect.getKeys());

    const mlir::OperandRange columns = collect.getColumns();
    llvm::SmallVector<mlir::Type, 4>& columnTypes = _dependentColumnTypes[state];
    const bool allocatesTheTable = table->getColumnBuffers().empty() && columnTypes.empty();

    if (allocatesTheTable) {
        for (const mlir::Value column : columns) {
            columnTypes.push_back(column.getType());
            table->addColumnBuffer(allocColumnForChunkType(column.getType()), getRowBytesForChunkType(column.getType()));
        }
    }

    if (columns.size() != columnTypes.size()) {
        throw IRException("every nl.dependent_collect of a table must collect its columns");
    }

    NLDependentCollectData* data = _program->allocFunctionData<NLDependentCollectData>(table);
    for (const mlir::Value key : collect.getKeys()) {
        data->addKeyColumn(getColumn(key));
    }

    mlir::Block* const bufferBlock = state.getDefiningOp()->getBlock();

    for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
        const mlir::Value column = columns[columnIndex];
        const mlir::Type chunkType = column.getType();
        if (chunkType != columnTypes[columnIndex]) {
            throw IRException("every nl.dependent_collect of a table must collect columns of its types");
        }

        Column* bufferColumn = table->getColumnBuffers()[columnIndex];
        const bool keepsViews = _viewOwners->outlives(column, bufferBlock);
        const NLOwnedAppendFunction appendOwned = keepsViews ? nullptr : NLExecutor::selectOwnedAppendFunction(bufferColumn);
        const NLAppendFunction append = appendOwned ? nullptr : selectAppendForChunkType(chunkType);
        data->addAppend(NLSortCollectData::Append {getColumn(column), bufferColumn, append, appendOwned});
    }

    body->emplaceStmt(&NLExecutor::runDependentCollect, data);
}

void NLTranslator::translateDependentKept(nl::DependentKept kept, NLStmtContainer* body) {
    NLDependentKeptData* data = _program->allocFunctionData<NLDependentKeptData>(dependentBufferFor(kept.getState()));
    _conditions[kept.getKept()] = data->getKept();

    body->emplaceStmt(&NLExecutor::runDependentKept, data);
}

void NLTranslator::translateDependentProbeLoop(const IteratorConfig& config,
                                               mlir::Block& loopBody,
                                               NLLimitState* limit,
                                               NLStmtContainer* body) {
    const mlir::Value state = config._dependentState;
    NLDependentBuffer* table = dependentBufferFor(state);
    const std::span<const mlir::Value> columns = config._probeColumns;

    // The table's buffers are allocated by the collect, which the lowering places in the
    // factor's body ahead of this probe
    const llvm::SmallVector<mlir::Type, 4>& tableTypes = _dependentColumnTypes[state];
    if (loopBody.getNumArguments() != columns.size() + tableTypes.size()) {
        throw IRException("nl.dependent_probe emits one column per column it pairs and per column of its table");
    }

    const ColumnVector<uint64_t>* slots = static_cast<const ColumnVector<uint64_t>*>(getColumn(config._dependentSlots));
    NLDependentProbeLoopData* data = _program->allocFunctionData<NLDependentProbeLoopData>(table, slots);
    data->setLimit(limit);

    data->getProbeIndices()->reserve(_program->getChunkSize());
    data->getTableIndices()->reserve(_program->getChunkSize());

    for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
        const mlir::Value column = columns[columnIndex];

        Column* output = allocColumnForChunkType(column.getType());
        _valueSlots[loopBody.getArgument(static_cast<unsigned>(columnIndex))] = output;

        data->addProbeColumn(NLCarriedColumn(getColumn(column),
                                             output,
                                             selectGatherForChunkType(column.getType())));
    }

    for (size_t columnIndex = 0; columnIndex < tableTypes.size(); columnIndex++) {
        const mlir::Value bound = loopBody.getArgument(static_cast<unsigned>(columns.size() + columnIndex));
        const mlir::Type tableType = tableTypes[columnIndex];

        if (bound.getType() != tableType) {
            throw IRException("nl.dependent_probe must declare each column of its table as the chunk type the nl.dependent_collect appended");
        }

        Column* output = allocColumnForChunkType(tableType);
        _valueSlots[bound] = output;

        data->addTableColumn(NLCarriedColumn(table->getColumnBuffers()[columnIndex], output, selectGatherForChunkType(tableType)));
    }

    nl::DependentProbe probe = mlir::cast<nl::DependentProbe>(config._dependentProbe);
    if (!probe.getCondition().empty()) {
        translateProbeCondition(probe, table, data->makeCondition());
    }

    body->emplaceStmt(&NLExecutor::runDependentProbeLoop, data);

    translateBlock(loopBody, data->getStmts());
}

void NLTranslator::translateProbeCondition(nl::DependentProbe probe, NLDependentBuffer* table, NLDependentCondition* condition) {
    using Operand = NLDependentCondition::Operand;
    using Step = NLDependentCondition::Step;
    using StepKind = NLDependentCondition::StepKind;
    using Comparison = NLDependentCondition::Comparison;

    mlir::Block& conditionBody = probe.getCondition().front();
    const mlir::OperandRange conditionColumns = probe.getConditionColumns();
    const size_t tableCount = conditionBody.getNumArguments() - conditionColumns.size();

    llvm::DenseMap<mlir::Value, Operand> operands;
    llvm::DenseMap<mlir::Value, size_t> answers;

    const auto operandOf = [&](mlir::Value value) {
        const auto found = operands.find(value);
        if (found != operands.end()) {
            return found->second;
        }

        const mlir::BlockArgument argument = mlir::cast<mlir::BlockArgument>(value);
        const size_t number = argument.getArgNumber();
        const mlir::Type chunkType = value.getType();
        const bool nullable = mlir::isa<storage::NullableType>(mlir::cast<nl::ChunkType>(chunkType).getElementType());
        const bool booleans = nl::holdsBooleans(chunkType);

        Operand operand;
        if (number < tableCount) {
            const NLDependentBuffer::ConditionColumnFill fill = booleans ? NLDependentBuffer::selectBooleanFill(nullable)
                                                                         : NLDependentBuffer::selectIntegerFill(nullable);
            operand._ofTheTable = true;
            operand._index = table->addConditionColumn(number, fill);
        } else {
            NLConditionRowReader reader = NLDependentCondition::selectIntegerReader(nullable);
            if (nl::holdsCells(chunkType)) {
                reader = NLDependentCondition::selectCellReader();
            } else if (booleans) {
                reader = NLDependentCondition::selectBooleanReader(nullable);
            }

            operand._index = condition->addRowValue(getColumn(conditionColumns[number - tableCount]), reader);
        }

        operands[value] = operand;

        return operand;
    };

    // The answer a step reads: that of an earlier step, or a boolean among the arguments
    const auto answerOf = [&](mlir::Value value) {
        const auto found = answers.find(value);
        if (found != answers.end()) {
            return found->second;
        }

        Step truth;
        truth._kind = StepKind::Truth;
        truth._lhs = operandOf(value);

        const size_t answer = condition->addStep(truth);
        answers[value] = answer;

        return answer;
    };

    const auto addComparison = [&](mlir::Operation& operation, Comparison comparison) {
        Step step;
        step._kind = StepKind::Compare;
        step._comparison = comparison;
        step._lhs = operandOf(operation.getOperand(0));
        step._rhs = operandOf(operation.getOperand(1));

        const size_t answer = condition->addStep(step);
        answers[operation.getResult(0)] = answer;
    };

    const auto addConnective = [&](mlir::Operation& operation, StepKind kind) {
        Step step;
        step._kind = kind;
        step._first = answerOf(operation.getOperand(0));
        if (kind != StepKind::Not) {
            step._second = answerOf(operation.getOperand(1));
        }

        const size_t answer = condition->addStep(step);
        answers[operation.getResult(0)] = answer;
    };

    for (mlir::Operation& operation : conditionBody.without_terminator()) {
        if (mlir::isa<nl::Eq>(operation)) {
            addComparison(operation, Comparison::Equal);
        } else if (mlir::isa<nl::Neq>(operation)) {
            addComparison(operation, Comparison::NotEqual);
        } else if (mlir::isa<nl::Gt>(operation)) {
            addComparison(operation, Comparison::Greater);
        } else if (mlir::isa<nl::Lt>(operation)) {
            addComparison(operation, Comparison::Less);
        } else if (mlir::isa<nl::Gte>(operation)) {
            addComparison(operation, Comparison::GreaterOrEqual);
        } else if (mlir::isa<nl::Lte>(operation)) {
            addComparison(operation, Comparison::LessOrEqual);
        } else if (mlir::isa<nl::And>(operation)) {
            addConnective(operation, StepKind::And);
        } else if (mlir::isa<nl::Or>(operation)) {
            addConnective(operation, StepKind::Or);
        } else if (mlir::isa<nl::Not>(operation)) {
            addConnective(operation, StepKind::Not);
        } else if (nl::Case caseOp = mlir::dyn_cast<nl::Case>(operation)) {
            const mlir::OperandRange tests = caseOp.getConditions();
            const mlir::OperandRange values = caseOp.getValues();

            size_t otherwise = 0;
            if (const mlir::Value defaultValue = caseOp.getDefaultValue()) {
                otherwise = answerOf(defaultValue);
            } else {
                otherwise = condition->addStep(Step());
            }

            for (size_t branch = tests.size(); branch-- > 0;) {
                Step select;
                select._kind = StepKind::Select;
                select._first = answerOf(tests[branch]);
                select._second = answerOf(values[branch]);
                select._third = otherwise;

                otherwise = condition->addStep(select);
            }

            answers[caseOp.getResult()] = otherwise;
        } else {
            throw IRException("the condition of an nl.dependent_probe holds comparisons, nl.and, nl.or, nl.not and nl.case alone");
        }
    }

    nl::Yield yield = mlir::cast<nl::Yield>(conditionBody.getTerminator());
    condition->setResult(answerOf(yield.getColumns().front()));
}

NLDependentBuffer* NLTranslator::dependentBufferFor(mlir::Value handle) const {
    const auto bufferIt = _dependentBuffers.find(handle);
    if (bufferIt == _dependentBuffers.end()) {
        throw IRException("dependent join handle must be produced by an nl.dependent_buffer");
    }

    return bufferIt->second;
}

void NLTranslator::keyDependentBuffer(mlir::Value handle, mlir::ValueRange keys) {
    llvm::SmallVector<mlir::Type, 4>& keyTypes = _dependentKeyTypes[handle];
    if (!keyTypes.empty()) {
        const bool keysAlike = llvm::equal(keyTypes, keys.getTypes());
        if (!keysAlike) {
            throw IRException("every nl.dependent_enter and nl.dependent_collect of a table must key it alike");
        }

        return;
    }

    NLDependentBuffer* table = dependentBufferFor(handle);
    for (const mlir::Value key : keys) {
        keyTypes.push_back(key.getType());

        NLGroupHashKey hashKey;
        buildGroupHashKey(key.getType(), hashKey);
        table->addKey(hashKey);
    }

    table->chooseTable();
}

void NLTranslator::translateCrossProductLoop(const IteratorConfig& config,
                                             mlir::Block& loopBody,
                                             NLLimitState* limit,
                                             NLStmtContainer* body) {
    const std::span<const mlir::Value> outerColumns = config._crossOuterColumns;
    const std::span<const mlir::Value> innerColumns = config._crossInnerColumns;

    // At run time the loop takes N from the first outer column and M from the first
    // inner column, so a side with no column cannot be sized. Reject that here:
    // DBLowering never emits it, but the nl IR may come from elsewhere.
    if (outerColumns.empty() || innerColumns.empty()) {
        throw IRException("nl.cross_product needs at least one column on each side");
    }

    NLCrossProductLoopData* loopData = _program->allocFunctionData<NLCrossProductLoopData>();
    loopData->setLimit(limit);

    // The loop binds one variable per crossed column - the outer columns followed by
    // the inner, the order inferReturnTypes lays the iterator's chunks out - so walk
    // the block arguments in step.
    unsigned argumentIndex = 0;

    for (const mlir::Value column : outerColumns) {
        addCrossColumn(column, loopBody.getArgument(argumentIndex), /*isOuter=*/true, loopData);
        argumentIndex++;
    }

    for (const mlir::Value column : innerColumns) {
        addCrossColumn(column, loopBody.getArgument(argumentIndex), /*isOuter=*/false, loopData);
        argumentIndex++;
    }

    body->emplaceStmt(&NLExecutor::runCrossProductLoop, loopData);

    translateBlock(loopBody, loopData->getStmts());
}

void NLTranslator::allocBroadcastColumn(mlir::Value inputValue,
                                        bool isOuter,
                                        Column*& output,
                                        NLBroadcastFunction& broadcast) {
    const Column* input = getColumn(inputValue);

    const auto chunkType = mlir::cast<nl::ChunkType>(inputValue.getType());
    const mlir::Type elementType = chunkType.getElementType();

    // The output keeps the input's element type, only the row count changes. A
    // nullable chunk allocates a ColumnOptVector and broadcasts on the kind it wraps; a
    // !storage.any chunk allocates a column of tagged scalars, which carry their own
    // type; any other chunk allocates on its own kind.

    // A constant column holds one value standing for every row, so repeating it block-wise
    // and tiling it give the same column: the one broadcast serves both sides.
    if (isConstantColumn(input)) {
        output = _memory->allocSame(input);
        broadcast = NLExecutor::selectConstBlockRepeatFunction();
    } else if (isNullableList(elementType)) {
        output = allocOptListColumn();
        broadcast = isOuter ? NLExecutor::selectOptListBlockRepeatFunction()
                            : NLExecutor::selectOptListTileFunction();
    } else if (const auto nullableType = mlir::dyn_cast<storage::NullableType>(elementType)) {
        const NLChunkKind kind = chunkKindFromNullableValue(nullableType.getValueType());
        output = allocOptColumnForKind(kind);
        broadcast = isOuter ? NLExecutor::selectOptBlockRepeatFunction(kind)
                            : NLExecutor::selectOptTileFunction(kind);
    } else if (mlir::isa<storage::AnyType>(elementType)) {
        output = allocCellColumn();
        broadcast = isOuter ? NLExecutor::selectCellBlockRepeatFunction()
                            : NLExecutor::selectCellTileFunction();
    } else {
        const NLChunkKind kind = getChunkKind(chunkType);
        output = allocColumnForKind(kind);
        broadcast = isOuter ? NLExecutor::selectBlockRepeatFunction(kind)
                            : NLExecutor::selectTileFunction(kind);
    }
}

void NLTranslator::addCrossColumn(mlir::Value inputValue,
                                  mlir::Value resultValue,
                                  bool isOuter,
                                  NLCrossProductLoopData* data) {
    const Column* input = getColumn(inputValue);

    Column* output = nullptr;
    NLBroadcastFunction broadcast = nullptr;
    allocBroadcastColumn(inputValue, isOuter, output, broadcast);

    _valueSlots[resultValue] = output;

    const NLCrossColumn crossColumn(input, output, broadcast);
    if (isOuter) {
        data->addOuterColumn(crossColumn);
    } else {
        data->addInnerColumn(crossColumn);
    }
}
