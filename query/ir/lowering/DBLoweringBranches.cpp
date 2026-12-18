#include "DBLowering.h"

#include <mlir/IR/Location.h>
#include <algorithm>
#include <optional>
#include <string>
#include <string_view>

#include <spdlog/fmt/fmt.h>

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Types.h"

#include "NLChunkTypes.h"
#include "NLOps.h"
#include "DBLoweringChunkTypes.h"
#include "DBLoweringRowFlow.h"
#include "DBRegionColumns.h"
#include "DBColumnElement.h"
#include "DBPassUtils.h"
#include "NLAggregateOrder.h"

#include "IRConstantColumn.h"

#include "metadata/PropertyType.h"

#include "IRValueTypes.h"

#include "IRException.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/Support/Casting.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

namespace {

// The grouped kind folding what the one-row aggregate @param kind folds
storage::GroupAggregateKind groupAggregateKindOf(storage::AggregateKind kind, bool distinct) {
    switch (kind) {
        case storage::AggregateKind::Sum:
            return distinct ? storage::GroupAggregateKind::SumDistinct : storage::GroupAggregateKind::Sum;
        break;

        case storage::AggregateKind::Min:
            return storage::GroupAggregateKind::Min;
        break;

        case storage::AggregateKind::Max:
            return storage::GroupAggregateKind::Max;
        break;

        case storage::AggregateKind::Avg:
            return distinct ? storage::GroupAggregateKind::AvgDistinct : storage::GroupAggregateKind::Avg;
        break;

        case storage::AggregateKind::StDev:
            return distinct ? storage::GroupAggregateKind::StDevDistinct : storage::GroupAggregateKind::StDev;
        break;

        case storage::AggregateKind::StDevP:
            return distinct ? storage::GroupAggregateKind::StDevPDistinct : storage::GroupAggregateKind::StDevP;
        break;
    }

    return storage::GroupAggregateKind::First;
}

// The name a result column's value type goes out under. A rejection is read by whoever
// wrote the query, so it names the type the value has rather than the chunk spelling it
// is carried in.
void describeColumnType(mlir::Type chunkType, std::string& out) {
    out.clear();

    mlir::Type element = mlir::cast<nl::ChunkType>(chunkType).getElementType();
    if (const auto nullable = mlir::dyn_cast<storage::NullableType>(element)) {
        element = nullable.getValueType();
    }

    if (mlir::isa<storage::StringType>(element)) {
        out = "String";
    } else if (mlir::isa<storage::BoolType>(element)) {
        out = "Bool";
    } else if (mlir::isa<mlir::NoneType>(element)) {
        out = "Null";
    } else if (mlir::isa<mlir::Float64Type>(element)) {
        out = "Double";
    } else if (mlir::isa<storage::NodeIDType>(element)) {
        out = "Node";
    } else if (mlir::isa<storage::EdgeIDType>(element)) {
        out = "Edge";
    } else if (mlir::isa<storage::ListType>(element)) {
        out = "List";
    } else if (mlir::isa<storage::EmbeddingType>(element)) {
        out = "Embedding";
    } else if (mlir::isa<storage::PathType>(element)) {
        out = "Path";
    } else if (const auto integer = mlir::dyn_cast<mlir::IntegerType>(element)) {
        if (integer.getWidth() == 1) {
            out = "Bool";
        } else if (integer.isUnsigned()) {
            out = "UInt64";
        } else {
            out = "Int64";
        }
    } else {
        llvm::raw_string_ostream stream(out);
        stream << element;
    }
}

// Whether a value of @param element can be held as a tagged cell
bool holdsAsTaggedCell(mlir::Type element) {
    const bool isContainer = mlir::isa<storage::ListType, storage::MapType, storage::RecordType>(element);
    const bool isEntityOrCell = mlir::isa<storage::NodeIDType, storage::EdgeIDType, storage::AnyType>(element);

    return isContainer
        || isEntityOrCell
        || storage::namesASchemaID(element)
        || elementTypeToValueType(element) != ValueType::Invalid;
}

}

// Each branch is lowered as a program of its own rooted in the entry block, so its loops
// are appended after the ones the branch before it opened and the sink sees one branch's
// rows and then the next. What a branch binds is unreachable from the next, so the
// innermost-loop record is cleared between them rather than carried over.
void DBLowering::lowerUnion(mlir::db::Union unionOp) {
    if (unionOp.getNumResults() > 0) {
        lowerUnionResults(unionOp);
        return;
    }

    const mlir::MutableArrayRef<mlir::Region> branches = unionOp.getBranches();

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;

    llvm::SmallVector<nl::Output, 4> branchOutputs;

    for (mlir::Region& branch : branches) {
        _rootBlock = _entryBlock;
        _innermostLoopBody = nullptr;
        _innermostCardinality = mlir::Value();

        mlir::db::Output branchOutput = mlir::cast<mlir::db::Output>(branch.front().back());

        for (mlir::Operation& operation : branch.front()) {
            llvm::SmallVector<std::pair<mlir::Value, mlir::Value>, 4> replacedMappings;
            convertUnionResultChunks(operation, branchOutput.getColumns(), replacedMappings);

            if (&operation == branchOutput.getOperation()) {
                branchOutputs.push_back(lowerOutput(branchOutput));
            } else {
                lowerOperation(operation);
            }

            for (const auto& [column, chunk] : replacedMappings) {
                _valueMap[column] = chunk;
            }
        }
    }

    llvm::SmallVector<mlir::MutableOperandRange, 4> branchColumns;
    for (nl::Output branchOutput : branchOutputs) {
        branchColumns.push_back(branchOutput.getColumnsMutable());
    }

    nl::Output firstOutput = branchOutputs.front();
    const std::optional<mlir::ArrayAttr> columnNames = firstOutput.getColumnNames();

    reconcileBranchResultTypes(branchColumns, columnNames.value_or(mlir::ArrayAttr()));

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
}

// The branches of a union inside a CALL body feed the rest of the body, which is lowered
// once, so their rows meet in an accumulator: each branch is rooted in the block the body
// runs over, collects what it yields there, and the loop draining it is where the body
// goes on from.
void DBLowering::lowerUnionResults(mlir::db::Union unionOp) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::Block* const root = _rootBlock;

    _builder.setInsertionPointToStart(root);

    BranchFeed feed;
    feed._rowBuffer = _builder.create<nl::RowBuffer>(loc).getState();

    for (mlir::Region& branch : unionOp.getBranches()) {
        lowerCollectedBranch(branch, root, mlir::Value(), feed);
    }

    drainCollectedBranches(feed._collects, feed._rowBuffer, root, unionOp.getOperation());
}

void DBLowering::lowerRowAlignedConditional(mlir::db::Conditional conditional) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::MLIRContext* const context = _builder.getContext();
    const nl::ChunkType maskType = nl::ChunkType::get(context, storage::BoolType::get(context));

    llvm::SmallVector<mlir::Value, 8> reaching;
    for (const mlir::Value column : conditional.getInputColumns()) {
        reaching.push_back(mapValue(column));
    }

    const mlir::Value cardinalityColumn = conditional.getCardinalityColumn();
    mlir::Value reachingCardinality = cardinalityColumn ? mapValue(cardinalityColumn) : reaching.front();

    const mlir::MutableArrayRef<mlir::Region> regions = conditional.getBranches();
    const size_t conditionCount = regions.size() / 2;

    // Every branch yields its row tag, which the merge drops, so the tag is laid out only
    // for a branch that reads it otherwise
    const bool readsRowTag = std::ranges::any_of(regions, [&conditional](mlir::Region& region) {
        return conditional.isBranch(region) && !region.front().getArguments().back().hasOneUse();
    });

    if (readsRowTag) {
        setInsertionForUnaryOp(reachingCardinality);
        reaching.push_back(_builder.create<nl::RowTags>(loc, reachingCardinality).getTag());
    }

    llvm::SmallVector<mlir::Value, 4> conditions;
    llvm::SmallVector<llvm::SmallVector<mlir::Value, 4>, 4> branchValues;

    for (size_t conditionIndex = 0; conditionIndex < conditionCount; conditionIndex++) {
        mlir::Block& conditionBlock = regions[2 * conditionIndex].front();
        for (size_t columnIndex = 0; columnIndex < conditionBlock.getNumArguments(); columnIndex++) {
            _valueMap[conditionBlock.getArgument(static_cast<unsigned>(columnIndex))] = reaching[columnIndex];
        }

        const mlir::Value condition = lowerBlockOverRows(conditionBlock, reachingCardinality);
        conditions.push_back(condition);

        llvm::SmallVector<mlir::Value, 8> taken;
        filterCaseRows(condition, reaching, taken);

        const llvm::ArrayRef<mlir::Value> takenColumns = llvm::ArrayRef<mlir::Value>(taken).drop_front();
        lowerRowAlignedBranch(regions[2 * conditionIndex + 1], taken.front(), takenColumns, branchValues.emplace_back());

        setInsertionForUnaryOp(condition);
        const mlir::Value fallsThrough = _builder.create<nl::IsNotTrue>(loc, maskType, condition).getResult();

        llvm::SmallVector<mlir::Value, 8> rest;
        filterCaseRows(fallsThrough, reaching, rest);

        reachingCardinality = rest.front();
        reaching.assign(rest.begin() + 1, rest.end());
    }

    lowerRowAlignedBranch(regions.back(), reachingCardinality, reaching, branchValues.emplace_back());

    for (size_t resultIndex = 0; resultIndex < conditional.getNumResults(); resultIndex++) {
        // A column every branch hands back as it was handed it is the input column itself
        const mlir::Value handedBack = conditional.getInputHandedBackAs(resultIndex);
        if (handedBack) {
            _valueMap[conditional.getResult(static_cast<unsigned>(resultIndex))] = mapValue(handedBack);
            continue;
        }

        llvm::SmallVector<mlir::Value, 5> values;
        for (const llvm::SmallVector<mlir::Value, 4>& branch : branchValues) {
            values.push_back(branch[resultIndex]);
        }

        const mlir::Type resultElement = caseResultElement(values);
        for (mlir::Value& value : values) {
            value = chunkAsElement(value, resultElement);
        }

        const mlir::Value defaultValue = values.pop_back_val();

        llvm::SmallVector<mlir::Value, 8> operands(conditions.begin(), conditions.end());
        operands.append(values.begin(), values.end());
        operands.push_back(defaultValue);
        setInsertionForNaryOp(operands);

        nl::CaseMerge merge = _builder.create<nl::CaseMerge>(loc,
                                                             caseResultChunkType(resultElement),
                                                             conditions,
                                                             values,
                                                             defaultValue);
        _valueMap[conditional.getResult(static_cast<unsigned>(resultIndex))] = merge.getResult();
    }
}

void DBLowering::lowerRowAlignedBranch(mlir::Region& branch,
                                       mlir::Value rows,
                                       llvm::ArrayRef<mlir::Value> columns,
                                       llvm::SmallVectorImpl<mlir::Value>& values) {
    mlir::Block& body = branch.front();
    for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
        _valueMap[body.getArgument(static_cast<unsigned>(columnIndex))] = columns[columnIndex];
    }

    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _innermostCardinality = rows;

    mlir::db::Yield yield = mlir::cast<mlir::db::Yield>(body.back());
    for (mlir::Operation& operation : body) {
        if (&operation != yield.getOperation()) {
            lowerOperation(operation);
        }
    }

    for (const mlir::Value column : llvm::drop_begin(yield.getColumns())) {
        values.push_back(rowAlignedChunk(mapValue(column), rows));
    }

    _innermostCardinality = previousInnermostCardinality;
}

void DBLowering::lowerConditional(mlir::db::Conditional conditional) {
    if (conditional.keepsItsInputRows()) {
        lowerRowAlignedConditional(conditional);
        return;
    }

    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::MLIRContext* const context = _builder.getContext();
    const nl::ChunkType maskType = nl::ChunkType::get(context, storage::BoolType::get(context));

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    mlir::Block* const previousConstantComputationBlock = _constantComputationBlock;

    const bool returning = conditional.getNumResults() > 0;

    // A WHEN carrying its scope is handed its rows as input columns, which every region
    // reads through its arguments. Another one runs for the one row its regions read where
    // it is bound, so a column of rows one of them reads from outside stands for that row.
    const mlir::OperandRange inputColumns = conditional.getInputColumns();
    const bool carriesScope = !inputColumns.empty();

    llvm::SmallVector<mlir::Value, 4> readColumns;
    if (carriesScope) {
        readColumns.assign(inputColumns.begin(), inputColumns.end());
    } else {
        collectRowColumnsReadByBranches(conditional, readColumns);
    }

    llvm::SmallVector<mlir::Value, 8> outerChunks;
    for (const mlir::Value column : readColumns) {
        outerChunks.push_back(movedValue(column));
    }

    llvm::SmallVector<mlir::Value, 8> reaching(outerChunks.begin(), outerChunks.end());

    const mlir::Value cardinalityColumn = conditional.getCardinalityColumn();
    mlir::Value reachingCardinality;
    if (cardinalityColumn) {
        reachingCardinality = movedValue(cardinalityColumn);
    } else if (!reaching.empty()) {
        reachingCardinality = reaching.front();
    }

    RowStream stream;
    const bool streams = returning && matchBranchStream(conditional.getOperation(), conditional.tagsRows(), stream);

    // A WHEN carrying its scope runs over the step binding the rows it reads, as the body of
    // a CALL carrying its scope does, so its loops and its buffer start again for each step
    mlir::Block* const root = carriesScope ? deepestOwnerBlock(outerChunks, previousRoot) : previousRoot;
    _rootBlock = root;

    BranchFeed feed;
    if (streams) {
        openRowStream(stream);
        _builder.setInsertionPointToStart(root);
        feed._tail = _builder.create<nl::Subroutine>(loc, llvm::ArrayRef<mlir::Type>());
    } else if (returning) {
        _builder.setInsertionPointToStart(root);
        feed._rowBuffer = _builder.create<nl::RowBuffer>(loc).getState();
    }

    // The tag is cut with the rows at every condition, so each branch is handed the
    // positions of the rows it takes, behind their columns
    if (conditional.tagsRows()) {
        setInsertionForUnaryOp(reachingCardinality);
        reaching.push_back(_builder.create<nl::RowTags>(loc, reachingCardinality).getTag());
    }

    _constantComputationBlock = root;

    const mlir::MutableArrayRef<mlir::Region> regions = conditional.getBranches();
    const size_t conditionCount = regions.size() / 2;
    const bool hasDefault = regions.size() % 2 == 1;

    llvm::SmallVector<mlir::Value, 4> regionColumns;

    for (size_t conditionIndex = 0; conditionIndex < conditionCount; conditionIndex++) {
        mlir::Region& conditionRegion = regions[2 * conditionIndex];

        collectRegionColumns(conditionRegion, readColumns, regionColumns);
        for (size_t columnIndex = 0; columnIndex < regionColumns.size(); columnIndex++) {
            _valueMap[regionColumns[columnIndex]] = reaching[columnIndex];
        }

        const mlir::Value condition = lowerBlockOverRows(conditionRegion.front(), reachingCardinality);

        llvm::SmallVector<mlir::Value, 8> taken;
        filterCaseRows(condition, reaching, taken);
        lowerConditionalBranch(regions[2 * conditionIndex + 1], carriesScope, readColumns, taken, feed);

        const bool rowsFallThrough = hasDefault || conditionIndex + 1 < conditionCount;
        if (!rowsFallThrough) {
            break;
        }

        setInsertionForUnaryOp(condition);
        const mlir::Value fallsThrough = _builder.create<nl::IsNotTrue>(loc, maskType, condition).getResult();

        llvm::SmallVector<mlir::Value, 8> rest;
        filterCaseRows(fallsThrough, reaching, rest);

        reachingCardinality = rest.front();
        reaching.assign(rest.begin() + 1, rest.end());
    }

    if (hasDefault) {
        llvm::SmallVector<mlir::Value, 8> taken {reachingCardinality};
        taken.append(reaching.begin(), reaching.end());

        lowerConditionalBranch(regions.back(), carriesScope, readColumns, taken, feed);
    }

    if (!carriesScope) {
        for (size_t columnIndex = 0; columnIndex < readColumns.size(); columnIndex++) {
            _valueMap[readColumns[columnIndex]] = outerChunks[columnIndex];
        }
    }

    _constantComputationBlock = previousConstantComputationBlock;

    if (!returning) {
        _innermostLoopBody = previousInnermostLoopBody;
        _innermostCardinality = previousInnermostCardinality;

        setInsertionInto(root);
        _rootBlock = previousRoot;
        return;
    }

    if (!streams) {
        drainCollectedBranches(feed._collects, feed._rowBuffer, root, conditional.getOperation());
        _rootBlock = previousRoot;
        return;
    }

    RowStream* const outerStream = _rowStream;
    _rowStream = &stream;
    lowerBranchTail(conditional.getOperation(), feed, conditional.tagsRows());
    _rowStream = outerStream;

    setInsertionInto(root);
    for (const StreamSink& sink : stream._sinks) {
        nl::RowTagStateOpInterface taggedState = sink._state ? sink._state.getDefiningOp<nl::RowTagStateOpInterface>() : nl::RowTagStateOpInterface();
        if (taggedState && taggedState.takesRowTags()) {
            _builder.create<nl::RestoreStepOrder>(loc, sink._state);
        }
    }

    closeRowStream(stream);
    _rootBlock = previousRoot;
}

bool DBLowering::matchBranchStream(mlir::Operation* start, bool restoresTagOrder, RowStream& stream) {
    stream._restoresTagOrder = restoresTagOrder;
    matchRowStream(start, stream);

    // A tail restoring the order of the tags can be cut at any sink it matched, where every
    // column it streams can cross into its row buffer
    const auto holdsForItsStep = [](mlir::Operation* operation) {
        return llvm::any_of(operation->getResults(), mlir::db::isStepScopedColumn);
    };
    const bool cutsAStepScopedColumn = restoresTagOrder && (holdsForItsStep(start) || llvm::any_of(stream._streamed, holdsForItsStep));

    return !stream._streamed.empty() && !stream._runsTheChainAlone && !cutsAStepScopedColumn;
}

void DBLowering::lowerBranchTail(mlir::Operation* start, BranchFeed& feed, bool tagsRows) {
    if (feed._calls.empty()) {
        throw IRException("The branches of a union or a WHEN hand their rows to its tail");
    }

    const size_t tagCount = tagsRows ? 1 : 0;

    llvm::SmallVector<mlir::MutableOperandRange, 4> calledColumns;
    for (nl::Call call : feed._calls) {
        mlir::MutableOperandRange arguments = call.getArgumentsMutable();
        calledColumns.push_back(arguments.slice(static_cast<unsigned>(tagCount), static_cast<unsigned>(arguments.size() - tagCount)));
    }

    reconcileBranchResultTypes(calledColumns, mlir::ArrayAttr());

    // Each branch calls the tail where it binds its rows, which may be nested in an op lowered
    // ahead of the point the tail was made at
    nl::Subroutine tail = feed._tail;
    mlir::Block* const tailBlock = tail->getBlock();
    mlir::Operation* firstHolder = nullptr;
    for (nl::Call call : feed._calls) {
        mlir::Operation* const holder = tailBlock->findAncestorOpInBlock(*call.getOperation());
        if (!firstHolder || holder->isBeforeInBlock(firstHolder)) {
            firstHolder = holder;
        }
    }
    tail->moveBefore(firstHolder);

    for (const mlir::Value chunk : feed._calls.front().getArguments()) {
        tail.addArgument(chunk.getType());
    }

    mlir::Block* const body = tail.getBody();
    _rowStream->_rowTag = tagCount > 0 ? mlir::Value(body->getArgument(0)) : mlir::Value();

    for (const auto [index, result] : llvm::enumerate(start->getResults())) {
        _valueMap[result] = body->getArgument(static_cast<unsigned>(tagCount + index));
    }

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    mlir::Block* const previousConstantComputationBlock = _constantComputationBlock;
    _rootBlock = body;
    _innermostLoopBody = body;
    _innermostCardinality = body->getArgument(0);
    _constantComputationBlock = body;

    setInsertionInto(body);
    lowerStreamFrom(start->getNextNode());

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
    _constantComputationBlock = previousConstantComputationBlock;
}

bool DBLowering::takesRowsByTag(mlir::Operation* sink) const {
    llvm::SmallVector<SinkFold, 4> folds;
    if (!collectSinkFolds(sink, folds)) {
        return false;
    }

    return llvm::all_of(folds, [this](const SinkFold& fold) {
        const nl::ChunkType chunkType = mlir::dyn_cast<nl::ChunkType>(carriedValue(fold._input).getType());
        if (!chunkType) {
            return false;
        }

        const mlir::Type element = chunkType.getElementType();
        const storage::NullableType nullable = mlir::dyn_cast<storage::NullableType>(element);

        return nl::foldsInAnyOrder(fold._kind, nullable ? nullable.getValueType() : element);
    });
}

bool DBLowering::mayTakeRowsByTag(mlir::Operation* sink) {
    llvm::SmallVector<SinkFold, 4> folds;
    if (!collectSinkFolds(sink, folds)) {
        return false;
    }

    return llvm::all_of(folds, [](const SinkFold& fold) {
        const mlir::Type declared = declaredColumnElement(fold._input);
        return mlir::isa<mlir::NoneType>(declared) || nl::foldsInAnyOrder(fold._kind, declared);
    });
}

bool DBLowering::collectSinkFolds(mlir::Operation* sink, llvm::SmallVectorImpl<SinkFold>& folds) {
    const auto addFolds = [&folds](llvm::ArrayRef<int64_t> kinds, mlir::OperandRange columns) {
        for (const auto [kind, input] : llvm::zip_equal(kinds, columns.take_back(kinds.size()))) {
            folds.push_back(SinkFold {static_cast<storage::GroupAggregateKind>(kind), input});
        }
    };

    storage::AggregateKind kind {};
    bool distinct = false;

    if (mlir::isa<mlir::db::Count>(sink)) {
        return true;
    } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(sink)) {
        const bool dedupes = !collect.getDistinctValues().value_or(llvm::ArrayRef<int64_t> {}).empty();
        addFolds(collect.getKinds().value_or(llvm::ArrayRef<int64_t> {}), collect.getColumns());
        return !dedupes;
    } else if (mlir::db::GroupAggregate group = mlir::dyn_cast<mlir::db::GroupAggregate>(sink)) {
        addFolds(group.getKinds(), group.getColumns());
        return true;
    } else if (matchOneRowAggregate(sink, kind, distinct)) {
        folds.push_back(SinkFold {groupAggregateKindOf(kind, distinct), sink->getOperand(0)});
        return true;
    }

    return false;
}

void DBLowering::collectRegionColumns(mlir::Region& region,
                                      llvm::ArrayRef<mlir::Value> readColumns,
                                      llvm::SmallVectorImpl<mlir::Value>& regionColumns) {
    mlir::Block& body = region.front();

    if (body.getNumArguments() == 0) {
        regionColumns.assign(readColumns.begin(), readColumns.end());
        return;
    }

    regionColumns.assign(body.args_begin(), body.args_end());
}

void DBLowering::lowerConditionalBranch(mlir::Region& branch,
                                        bool carriesScope,
                                        llvm::ArrayRef<mlir::Value> readColumns,
                                        llvm::ArrayRef<mlir::Value> taken,
                                        BranchFeed& feed) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::Block* const root = _rootBlock;

    setInsertionInto(deepestOwnerBlock(taken, root));

    // The loop walks the rows the branch takes, and a constant holds for each of them
    llvm::SmallVector<mlir::Value, 8> takenRowChunks;
    for (const mlir::Value chunk : taken) {
        if (!yieldsConstantColumn(chunk, _constantColumns)) {
            takenRowChunks.push_back(chunk);
        }
    }

    mlir::Value takenRows;
    if (carriesScope) {
        takenRows = _builder.create<nl::AllRows>(loc, takenRowChunks).getResult();
    } else {
        takenRows = _builder.create<nl::EachRow>(loc, takenRowChunks).getResult();
    }

    nl::For branchLoop = _builder.create<nl::For>(loc, takenRows, mlir::Value());
    mlir::Block* const branchRoot = branchLoop.getBody();

    llvm::SmallVector<mlir::Value, 4> branchColumns;
    collectRegionColumns(branch, readColumns, branchColumns);

    unsigned argumentIndex = 1;
    for (size_t columnIndex = 0; columnIndex < branchColumns.size(); columnIndex++) {
        const mlir::Value takenChunk = taken[columnIndex + 1];
        if (yieldsConstantColumn(takenChunk, _constantColumns)) {
            _valueMap[branchColumns[columnIndex]] = takenChunk;
        } else {
            _valueMap[branchColumns[columnIndex]] = branchRoot->getArgument(argumentIndex);
            argumentIndex++;
        }
    }

    _rootBlock = branchRoot;
    _constantComputationBlock = branchRoot;

    const mlir::Value rows = carriesScope ? mlir::Value(branchRoot->getArgument(0)) : mlir::Value();
    lowerCollectedBranch(branch, branchRoot, rows, feed);

    _rootBlock = root;
    _constantComputationBlock = root;
}

void DBLowering::lowerCollectedBranch(mlir::Region& branch,
                                      mlir::Block* root,
                                      mlir::Value rows,
                                      BranchFeed& feed) {
    const mlir::Location loc = _builder.getUnknownLoc();
    const bool handsOn = feed._rowBuffer || feed._tail;

    _innermostLoopBody = nullptr;
    _innermostCardinality = rows;

    mlir::db::Yield branchYield = mlir::cast<mlir::db::Yield>(branch.front().back());

    // A branch carrying its scope hands the step's columns and row tag back in the chunk
    // types they came in, and no dedup reads what a WHEN yields
    mlir::db::Conditional conditional = mlir::dyn_cast<mlir::db::Conditional>(branch.getParentOp());
    const bool carriesScope = conditional && conditional.getCarriesScope();

    const auto lowerBranchOperation = [this, &branchYield, &conditional, &feed, carriesScope, handsOn, root, loc](mlir::Operation& operation) {
        llvm::SmallVector<std::pair<mlir::Value, mlir::Value>, 4> replacedMappings;
        if (!carriesScope) {
            convertUnionResultChunks(operation, branchYield.getColumns(), replacedMappings);
        }

        if (&operation != branchYield.getOperation()) {
            lowerOperation(operation);
        } else if (handsOn) {
            llvm::SmallVector<mlir::Value, 4> chunks;
            for (const mlir::Value column : branchYield.getColumns()) {
                chunks.push_back(movedValue(column));
            }

            rowAlignBufferedChunks(chunks);

            // A branch of constants alone lays them out where they are bound, above the
            // root, which the collect must still run once per step of
            setInsertionInto(deepestOwnerBlock(chunks, root));

            if (feed._tail) {
                feed._calls.push_back(_builder.create<nl::Call>(loc, feed._tail.getHandle(), chunks));
            } else {
                const bool yieldsRowTag = conditional && conditional.tagsRows();
                const mlir::Value tag = yieldsRowTag ? chunks.front() : mlir::Value();
                const llvm::ArrayRef<mlir::Value> columns = llvm::ArrayRef<mlir::Value>(chunks).drop_front(yieldsRowTag ? 1 : 0);

                feed._collects.push_back(_builder.create<nl::RowCollect>(loc, feed._rowBuffer, tag, columns));
            }
        }

        for (const auto& [column, chunk] : replacedMappings) {
            _valueMap[column] = chunk;
        }
    };

    const BlockLowering branchLowering {&branch.front(), lowerBranchOperation, handsOn};
    const BlockLowering* const previousBlockLowering = _blockLowering;
    _blockLowering = &branchLowering;

    for (mlir::Operation& operation : branch.front()) {
        if (!_loweredAhead.contains(&operation)) {
            lowerBranchOperation(operation);
        }
    }

    _blockLowering = previousBlockLowering;
}

void DBLowering::drainCollectedBranches(llvm::ArrayRef<nl::RowCollect> collects,
                                        mlir::Value state,
                                        mlir::Block* root,
                                        mlir::Operation* holder) {
    const mlir::Location loc = _builder.getUnknownLoc();

    llvm::SmallVector<mlir::MutableOperandRange, 4> branchColumns;
    for (nl::RowCollect collect : collects) {
        branchColumns.push_back(collect.getColumnsMutable());
    }

    reconcileBranchResultTypes(branchColumns, mlir::ArrayAttr());

    nl::RowCollect firstCollect = collects.front();
    const llvm::SmallVector<mlir::Type, 4> chunkTypes(firstCollect.getColumns().getTypes());
    const nl::IteratorType iteratorType = nl::IteratorType::get(_builder.getContext(), chunkTypes);

    setInsertionInto(root);
    nl::RowDrain drain = _builder.create<nl::RowDrain>(loc, iteratorType, state);

    buildLoopForSource(drain.getResult(), holder);
}

void DBLowering::collectRowColumnsReadByBranches(mlir::db::Conditional conditional,
                                                 llvm::SmallVectorImpl<mlir::Value>& columns) {
    mlir::Operation* const holder = conditional.getOperation();
    llvm::SmallPtrSet<mlir::Value, 8> seen;

    holder->walk([&](mlir::Operation* operation) {
        if (operation == holder) {
            return;
        }

        for (mlir::OpOperand& use : operation->getOpOperands()) {
            mlir::Value operand = use.get();
            const bool readFromAbove = !holder->isAncestor(operand.getParentRegion()->getParentOp());
            const bool isColumn = mlir::isa<mlir::db::ColumnType>(operand.getType());
            if (!readFromAbove || !isColumn || mlir::db::readsAheadOfTheRows(use) || seen.contains(operand)) {
                continue;
            }

            seen.insert(operand);

            if (!yieldsConstantColumn(mapValue(operand), _constantColumns)) {
                columns.push_back(operand);
            }
        }
    });
}

// A dedup keys a row on the bytes of the chunk it is handed, so a branch's result columns
// are converted on their way into it rather than on their way out: a count keyed as a
// plain ui64 and a property keyed as a nullable i64 spell the same number two different
// ways, and the duplicate the union exists to drop survives.
void DBLowering::convertUnionResultChunks(mlir::Operation& operation,
                                          mlir::OperandRange resultColumns,
                                          llvm::SmallVectorImpl<std::pair<mlir::Value, mlir::Value>>& replacedMappings) {
    llvm::SmallVector<mlir::Value, 4> columns;

    if (mlir::isa<mlir::db::Output, mlir::db::Yield>(operation)) {
        columns.assign(resultColumns.begin(), resultColumns.end());
    } else if (mlir::db::RemoveDuplicates dedup = mlir::dyn_cast<mlir::db::RemoveDuplicates>(operation)) {
        const mlir::OperandRange dedupColumns = dedup.getColumns();
        const mlir::ResultRange results = dedup.getResults();

        for (size_t columnIndex = 0; columnIndex < results.size(); columnIndex++) {
            if (llvm::is_contained(resultColumns, results[columnIndex])) {
                columns.push_back(dedupColumns[columnIndex]);
            }
        }
    }

    if (columns.empty()) {
        return;
    }

    // A constant is converted once it holds rows: a union inside a CALL body lays its
    // constants out here rather than in codegen
    llvm::SmallVector<mlir::Value, 4> chunks;
    for (const mlir::Value column : columns) {
        chunks.push_back(mapValue(column));
    }

    rowAlignBufferedChunks(chunks);

    for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
        const mlir::Value column = columns[columnIndex];
        replacedMappings.emplace_back(column, mapValue(column));
        _valueMap[column] = unionColumnChunk(chunks[columnIndex]);
    }
}

// A result column carries one type for the whole result, which is only known here: a
// property fetch is typed none until its name is resolved against the schema. A branch not
// holding that type is converted to it before the dedup the branches share, so that every
// branch spells a row's key the one way.
void DBLowering::reconcileBranchResultTypes(llvm::ArrayRef<mlir::MutableOperandRange> branchColumns,
                                            mlir::ArrayAttr columnNames) {
    const size_t columnCount = branchColumns.front().size();

    for (size_t columnIndex = 0; columnIndex < columnCount; columnIndex++) {
        const mlir::Type columnType = unionResultType(branchColumns, columnIndex, columnNames);

        for (const mlir::MutableOperandRange& columns : branchColumns) {
            mlir::OpOperand& operand = columns[static_cast<unsigned>(columnIndex)];
            if (operand.get().getType() != columnType) {
                retypeBranchColumn(operand, columnType);
            }
        }
    }
}

// The type the branches of a result column agree on, when every one holds it and it holds
// a branch's null. Where they disagree, each row keeps the type of its value, as the rows a
// CASE selects do: the column holds the element their values select into. Where every
// branch is the null literal, the first branch's untyped null is the column.
mlir::Type DBLowering::unionResultType(llvm::ArrayRef<mlir::MutableOperandRange> branchColumns,
                                       size_t columnIndex,
                                       mlir::ArrayAttr columnNames) {
    const unsigned operandIndex = static_cast<unsigned>(columnIndex);

    if (const mlir::Type handleType = listHandleResultType(branchColumns, operandIndex)) {
        return handleType;
    }

    mlir::MLIRContext* const context = _builder.getContext();

    mlir::Type sharedType;
    mlir::Type element;
    bool branchesAgree = true;
    bool holdsANull = false;

    for (const mlir::MutableOperandRange& columns : branchColumns) {
        const auto chunkType = mlir::cast<nl::ChunkType>(columns[operandIndex].get().getType());
        const mlir::Type branchType = nl::ChunkType::get(context, nl::laidOutHandleElement(chunkType.getElementType()));
        if (isUntypedNullChunk(branchType)) {
            holdsANull = true;
            continue;
        }

        const mlir::Type branchElement = chunkValueElement(_builder, branchType);
        holdsANull = holdsANull || isNullableChunk(branchType);

        if (!sharedType) {
            sharedType = branchType;
            element = branchElement;
            continue;
        }

        const mlir::Type sharedElement = chunkValueElement(_builder, sharedType);
        const bool holdsCells = holdsAsTaggedCell(branchElement) && holdsAsTaggedCell(sharedElement);
        if (branchElement != sharedElement && !holdsCells) {
            throwOnDisagreeingBranchTypes(branchType, sharedType, columnNames, columnIndex);
        }

        branchesAgree = branchesAgree && branchType == sharedType;

        const mlir::Type selected = selectedValueElement(_builder, element, branchElement);
        element = selected ? selected : storage::AnyType::get(_builder.getContext());
    }

    if (!sharedType) {
        return branchColumns.front()[operandIndex].get().getType();
    } else if (branchesAgree && (!holdsANull || holdsItsNull(sharedType))) {
        return sharedType;
    }

    const bool isContainer = mlir::isa<storage::ListType, storage::MapType, storage::RecordType>(element);
    if (isContainer && !holdsANull) {
        return nl::ChunkType::get(context, element);
    }

    return caseResultChunkType(element);
}

mlir::Type DBLowering::listHandleResultType(llvm::ArrayRef<mlir::MutableOperandRange> branchColumns, unsigned operandIndex) {
    storage::ListRefType handle;
    bool holdsANull = false;

    for (const mlir::MutableOperandRange& columns : branchColumns) {
        const mlir::Value chunk = columns[operandIndex].get();
        const mlir::Type chunkType = chunk.getType();

        // A dedup keys its rows on the lists themselves
        if (chunk.getDefiningOp<nl::DistinctFilter>()) {
            return {};
        } else if (isUntypedNullChunk(chunkType)) {
            holdsANull = true;
            continue;
        }

        holdsANull = holdsANull || isNullableChunk(chunkType);

        const auto branchHandle = mlir::dyn_cast<storage::ListRefType>(nl::valueElementOf(chunkType));
        if (branchHandle && handle && branchHandle != handle) {
            return {};
        } else if (branchHandle) {
            handle = branchHandle;
        }
    }

    if (!handle) {
        return {};
    }

    const auto holdsTheList = [handle, operandIndex](const mlir::MutableOperandRange& columns) {
        const mlir::Type chunkType = columns[operandIndex].get().getType();
        if (isUntypedNullChunk(chunkType)) {
            return true;
        }

        const mlir::Type value = nl::valueElementOf(chunkType);
        return value == handle || value == handle.getListType();
    };

    if (!llvm::all_of(branchColumns, holdsTheList)) {
        return {};
    }

    mlir::MLIRContext* const context = _builder.getContext();
    return nl::ChunkType::get(context, holdsANull ? mlir::Type(storage::NullableType::get(context, handle)) : mlir::Type(handle));
}

// A branch that dedups keys its rows on the chunks it is handed, so its column is converted
// ahead of its filter, and the filter's survivors take the converted type
void DBLowering::retypeBranchColumn(mlir::OpOperand& operand, mlir::Type chunkType) {
    const mlir::Value chunk = operand.get();

    nl::DistinctFilter filter = chunk.getDefiningOp<nl::DistinctFilter>();
    if (!filter) {
        const mlir::Value converted = branchChunkAs(chunk, chunkType);
        operand.set(converted);

        // The conversion is laid out where the chunk is bound, which is past the collect or
        // the output reading it when the chunk is bound in their block
        mlir::Operation* const reader = operand.getOwner();
        mlir::Operation* const converter = converted.getDefiningOp();
        const bool convertedPastReader = converter
                                      && converter->getBlock() == reader->getBlock()
                                      && reader->isBeforeInBlock(converter);
        if (convertedPastReader) {
            reader->moveAfter(converter);
        }

        return;
    }

    mlir::OpResult survivors = mlir::cast<mlir::OpResult>(chunk);
    mlir::OpOperand& key = filter.getColumnsMutable()[survivors.getResultNumber()];

    key.set(branchChunkAs(key.get(), chunkType));
    survivors.setType(chunkType);
}

// @param chunk as a column of @param chunkType, one unionResultType answers: a column of
// tagged cells, or the branch's own values in the shape that holds the null of another
mlir::Value DBLowering::branchChunkAs(mlir::Value chunk, mlir::Type chunkType) {
    const bool namesHandles = nl::holdsListHandles(chunkType);
    const bool laysOutHandles = nl::holdsListHandles(chunk.getType()) && !namesHandles;
    const mlir::Value value = laysOutHandles ? listViewsChunk(chunk) : chunk;

    if (value.getType() == chunkType) {
        return value;
    } else if (isUntypedNullChunk(value.getType())) {
        return typedNullChunk(value, chunkType);
    } else if (namesHandles) {
        const mlir::Value handles = nl::holdsListHandles(value.getType()) ? value : listRefsChunk(value);
        return handles.getType() == chunkType ? handles : paddedColumnChunk(handles);
    }

    const mlir::Type resultElement = mlir::cast<nl::ChunkType>(chunkType).getElementType();
    if (mlir::isa<storage::AnyType>(resultElement)) {
        return toAnyChunk(value, chunkType);
    }

    const auto nullableResult = mlir::dyn_cast<storage::NullableType>(resultElement);
    const mlir::Type resultValue = nullableResult ? nullableResult.getValueType() : resultElement;

    // Two lists of different elements are the list they join to, and two integers the one
    // integer Cypher has
    mlir::Value converted = value;
    const bool convertsElement = chunkValueElement(_builder, converted.getType()) != resultValue;

    if (convertsElement && mlir::isa<storage::ListType>(resultValue)) {
        mlir::MLIRContext* const context = _builder.getContext();
        const bool nullableList = isNullableChunk(converted.getType());
        const mlir::Type listElement = nullableList ? mlir::Type(storage::NullableType::get(context, resultValue)) : resultValue;

        converted = toAnyChunk(converted, nl::ChunkType::get(context, listElement));
    } else if (convertsElement) {
        converted = chunkAsElement(converted, resultValue);
    }

    if (!nullableResult) {
        return converted;
    }

    return paddedColumnChunk(converted);
}

void DBLowering::throwOnDisagreeingBranchTypes(mlir::Type branchType,
                                               mlir::Type resultType,
                                               mlir::ArrayAttr columnNames,
                                               size_t columnIndex) {
    std::string branchName;
    describeColumnType(branchType, branchName);

    std::string resultName;
    describeColumnType(resultType, resultName);

    std::string column = "A column";
    if (columnNames) {
        const llvm::StringRef columnName = mlir::cast<mlir::StringAttr>(columnNames[columnIndex]).getValue();
        column = fmt::format("Column '{}'", std::string_view {columnName.data(), columnName.size()});
    }

    throw IRException(fmt::format("{} of a UNION or a WHEN cannot hold both {} and {} values",
                                  column,
                                  branchName,
                                  resultName));
}

// The one column a union result carries, whichever branch filled it. A count is an
// unsigned tally that is never null and a property a nullable signed value, and the two
// are one Cypher INTEGER, so a scalar reaches the column as the nullable signed form. An
// entity, a path, a list and an embedding have one spelling already and are left alone.
mlir::Value DBLowering::unionColumnChunk(mlir::Value chunk) {
    const mlir::Type element = chunkValueElement(_builder, chunk.getType());

    const bool isString = mlir::isa<storage::StringType>(element);
    const bool isDouble = mlir::isa<mlir::Float64Type>(element);
    const mlir::IntegerType integerType = mlir::dyn_cast<mlir::IntegerType>(element);

    if (!isString && !isDouble && !integerType) {
        return chunk;
    }

    // Wrapped before it is converted, and not instead: the kernel a conversion selects
    // reads the column it was handed, so converting a plain chunk would allocate a plain
    // column under a type naming a nullable one
    const mlir::Value nullableChunk = nullableValueChunk(chunk);

    const bool isUnsignedInteger = integerType && integerType.isUnsigned() && integerType.getWidth() == 64;
    if (!isUnsignedInteger) {
        return nullableChunk;
    }

    mlir::MLIRContext* const context = _builder.getContext();
    const storage::NullableType signedElement = storage::NullableType::get(context, _builder.getIntegerType(64));
    const nl::ChunkType signedChunk = nl::ChunkType::get(context, signedElement);

    mlir::OpBuilder::InsertionGuard guard(_builder);
    setInsertionForUnaryOp(nullableChunk);

    return _builder.create<nl::ToInteger>(_builder.getUnknownLoc(), signedChunk, nullableChunk).getResult();
}
