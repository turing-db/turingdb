#include "DBLowering.h"

#include <stddef.h>

#include <optional>

#include <mlir/IR/Location.h>

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/Types.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/Support/Casting.h"

#include "DBCarriedColumns.h"
#include "DBLoweringRowFlow.h"
#include "DBPassUtils.h"
#include "IRConstantColumn.h"
#include "NLOps.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

namespace {

// The db ops the paths of one stream lower in all, past which they end in a row buffer. A leg
// of the journey query lowers 132: 12 ops after its first join on 2 paths, 27 after its second
// on 4.
constexpr size_t DEPENDENT_PATHS_BUDGET = 256;

size_t countOperations(mlir::Operation* operation) {
    size_t count = 0;
    operation->walk([&count](mlir::Operation*) { count++; });

    return count;
}

// The columns an update a path ends in hands its accumulator. The paths of a stream feed one
// accumulator, whose buffers take the types of the first.
mlir::MutableOperandRange updatedColumns(mlir::Operation* update) {
    if (nl::SortCollect sort = mlir::dyn_cast<nl::SortCollect>(update)) {
        return sort.getColumnsMutable();
    } else if (nl::GroupAggregateUpdate group = mlir::dyn_cast<nl::GroupAggregateUpdate>(update)) {
        return group.getColumnsMutable();
    } else if (nl::CollectUpdate collect = mlir::dyn_cast<nl::CollectUpdate>(update)) {
        return collect.getColumnsMutable();
    }

    return mlir::cast<nl::RowCollect>(update).getColumnsMutable();
}

}

void DBLowering::lowerDependentJoin(mlir::db::DependentJoin join) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::db::DependentFactor factor = join.getFactorOp();
    const mlir::Value state = dependentBufferOf(factor);

    DependentStream* const outerStream = _dependentStream;
    const bool startsAStream = !outerStream || !outerStream->_streamed.contains(join.getOperation());

    DependentStream stream;
    if (startsAStream) {
        matchDependentStream(join, stream);
    }

    const size_t keyCount = join.getKeys().size();

    llvm::SmallVector<mlir::Value, 8> probeChunks;
    for (const mlir::Value key : join.getKeys()) {
        probeChunks.push_back(mapValue(key));
    }
    for (const mlir::Value carried : join.getColumnsToCarry()) {
        probeChunks.push_back(mapValue(carried));
    }
    rowAlignBufferedChunks(probeChunks);

    if (stream._runsTheChainAlone) {
        lowerChain(join, probeChunks);
        return;
    }

    if (startsAStream) {
        openDependentStream(stream);
        _dependentStream = &stream;
    }

    setInsertionInto(deepestOwnerBlock(probeChunks, _rootBlock));

    const llvm::ArrayRef<mlir::Value> keyChunks = llvm::ArrayRef<mlir::Value>(probeChunks).take_front(keyCount);
    nl::DependentEnter enter = _builder.create<nl::DependentEnter>(loc, state, keyChunks);
    nl::If body = _builder.create<nl::If>(loc, enter.getKeeps(), false);

    llvm::SmallVector<mlir::Type, 8> resultTypes;
    for (const mlir::Value chunk : probeChunks) {
        resultTypes.push_back(chunk.getType());
    }
    lowerDependentFactorBody(factor, enter.getNewKeys(), body.getThenBlock(), state, resultTypes);

    _builder.setInsertionPointAfter(body);
    nl::DependentKept kept = _builder.create<nl::DependentKept>(loc, state);
    nl::If paths = _builder.create<nl::If>(loc, kept.getKept(), true);

    if (startsAStream) {
        stream._paths = paths.getOperation();
    }

    lowerKeptPath(join, paths.getThenBlock(), state, enter.getSlots(), probeChunks, resultTypes);
    lowerChainPath(join, paths.getElseBlock(), probeChunks);

    if (startsAStream) {
        _dependentStream = outerStream;
        closeDependentStream(stream);
    }
}

void DBLowering::lowerKeptPath(mlir::db::DependentJoin join,
                               mlir::Block* path,
                               mlir::Value state,
                               mlir::Value slots,
                               llvm::ArrayRef<mlir::Value> probeChunks,
                               llvm::ArrayRef<mlir::Type> resultTypes) {
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = path;

    setInsertionInto(path);

    // The probe lays out the columns it pairs, the key then the carry set, then the
    // factor's, where the join's results put the factor's between the two
    const nl::IteratorType iteratorType = nl::IteratorType::get(_builder.getContext(), resultTypes);
    nl::DependentProbe probe = _builder.create<nl::DependentProbe>(_builder.getUnknownLoc(), iteratorType, state, slots, probeChunks);
    buildLoopForSource(probe.getResult(), join.getOperation());

    const size_t keyCount = join.getKeys().size();
    const size_t carriedCount = join.getColumnsToCarry().size();

    mlir::Block* const pairs = _innermostLoopBody;
    for (const auto [index, result] : llvm::enumerate(join.getKeyResults())) {
        _valueMap[result] = pairs->getArgument(static_cast<unsigned>(index));
    }
    for (const auto [index, result] : llvm::enumerate(join.getCarriedResults())) {
        _valueMap[result] = pairs->getArgument(static_cast<unsigned>(keyCount + index));
    }
    for (const auto [index, result] : llvm::enumerate(join.getFactorResults())) {
        _valueMap[result] = pairs->getArgument(static_cast<unsigned>(keyCount + carriedCount + index));
    }

    lowerStreamFrom(join->getNextNode());

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
}

void DBLowering::lowerChainPath(mlir::db::DependentJoin join, mlir::Block* path, llvm::ArrayRef<mlir::Value> probeChunks) {
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = path;
    _innermostLoopBody = nullptr;
    _innermostCardinality = probeChunks.front();

    lowerChain(join, probeChunks);
    lowerStreamFrom(join->getNextNode());

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
}

void DBLowering::lowerChain(mlir::db::DependentJoin join, llvm::ArrayRef<mlir::Value> probeChunks) {
    mlir::db::DependentFactor chain = mlir::db::carryThroughFactor(join);
    mlir::Block& body = chain.getBody().front();

    for (const auto [argument, chunk] : llvm::zip_equal(body.getArguments(), probeChunks)) {
        _valueMap[argument] = chunk;
    }

    if (mlir::Operation* const limitOwner = _loopLimits.lookup(join.getOperation())) {
        for (mlir::Operation& operation : body) {
            _loopLimits[&operation] = limitOwner;
        }
    }

    for (mlir::Operation& operation : body.without_terminator()) {
        lowerOperation(operation);
    }

    llvm::SmallVector<mlir::Value, 16> yieldedChunks;
    for (const mlir::Value column : chain.getBodyYield().getColumns()) {
        yieldedChunks.push_back(mapValue(column));
    }

    rowAlignFactorChunks(yieldedChunks);

    const size_t keyCount = join.getKeys().size();
    const size_t factorCount = join.getFactorResults().size();

    for (const auto [index, result] : llvm::enumerate(join.getKeyResults())) {
        _valueMap[result] = yieldedChunks[index];
    }
    for (const auto [index, result] : llvm::enumerate(join.getFactorResults())) {
        _valueMap[result] = yieldedChunks[keyCount + index];
    }
    for (const auto [index, result] : llvm::enumerate(join.getCarriedResults())) {
        _valueMap[result] = yieldedChunks[keyCount + factorCount + index];
    }

    eraseOp(chain.getOperation());
}

void DBLowering::lowerDependentFactorBody(mlir::db::DependentFactor factor,
                                          mlir::ValueRange newKeys,
                                          mlir::Block* rootBlock,
                                          mlir::Value state,
                                          llvm::SmallVectorImpl<mlir::Type>& factorTypes) {
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = rootBlock;
    _innermostLoopBody = nullptr;
    _innermostCardinality = newKeys.front();

    mlir::Block& body = factor.getBody().front();
    for (const auto [argument, newKey] : llvm::zip_equal(body.getArguments(), newKeys)) {
        _valueMap[argument] = newKey;
    }

    llvm::SmallVector<mlir::Value, 8> yieldedChunks;
    for (mlir::Operation& operation : body) {
        if (mlir::db::Yield yield = mlir::dyn_cast<mlir::db::Yield>(operation)) {
            for (const mlir::Value column : yield.getColumns()) {
                yieldedChunks.push_back(mapValue(column));
            }
        } else {
            lowerOperation(operation);
        }
    }

    rowAlignFactorChunks(yieldedChunks);

    const size_t keyCount = newKeys.size();
    const mlir::ArrayRef<mlir::Value> yielded = yieldedChunks;
    setInsertionInto(deepestOwnerBlock(yieldedChunks, rootBlock));
    _builder.create<nl::DependentCollect>(_builder.getUnknownLoc(),
                                          state,
                                          yielded.take_front(keyCount),
                                          yielded.drop_front(keyCount));

    for (const mlir::Value column : yielded.drop_front(keyCount)) {
        factorTypes.push_back(column.getType());
    }

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
}

mlir::Value DBLowering::dependentBufferOf(mlir::db::DependentFactor factor) {
    mlir::Operation* const factorOp = factor.getOperation();
    if (const mlir::Value buffer = _dependentBuffers.lookup(factorOp)) {
        return buffer;
    }

    const mlir::OpBuilder::InsertionGuard guard(_builder);
    setInsertionAfterHoisted();

    nl::DependentBuffer buffer = _builder.create<nl::DependentBuffer>(_builder.getUnknownLoc(), factor.getKeyCount());
    _lastHoisted = buffer.getOperation();
    _dependentBuffers[factorOp] = buffer.getState();

    return buffer.getState();
}

void DBLowering::matchDependentStream(mlir::db::DependentJoin join, DependentStream& stream) {
    stream._start = join.getOperation();
    stream._root = _rootBlock;

    const bool lowersTheBlock = _blockLowering && _blockLowering->_block == join->getBlock();

    llvm::SmallPtrSet<mlir::Value, 32> streamedValues;
    llvm::SmallPtrSet<mlir::Value, 8> drainedValues;
    for (const mlir::Value result : join->getResults()) {
        streamedValues.insert(result);
    }

    size_t multiplicity = 2;
    size_t size = 0;
    mlir::Operation* operation = join->getNextNode();

    for (; lowersTheBlock && operation; operation = operation->getNextNode()) {
        llvm::SmallVector<mlir::Value, 8> reads;
        collectValuesRead(operation, reads);

        const bool readsRows = llvm::any_of(reads, [&streamedValues](mlir::Value value) { return streamedValues.contains(value); });
        const bool readsDrains = llvm::any_of(reads, [&drainedValues](mlir::Value value) { return drainedValues.contains(value); });

        storage::AggregateKind kind {};
        bool distinct = false;
        const bool isSink = mlir::isa<mlir::db::Sort, mlir::db::GroupAggregate, mlir::db::Collect, mlir::db::Count>(operation)
                         || matchOneRowAggregate(operation, kind, distinct);

        if (readsRows && readsDrains) {
            break;
        } else if (readsDrains) {
            for (const mlir::Value result : operation->getResults()) {
                drainedValues.insert(result);
            }
            continue;
        } else if (operation->hasTrait<mlir::OpTrait::IsTerminator>()) {
            if (readsRows && _blockLowering->_lowersTerminatorOnEachPath) {
                stream._streamed.insert(operation);
                operation = nullptr;
            }
            break;
        } else if (readsRows && isSink) {
            stream._sinks.push_back(StreamSink {operation});
            stream._streamed.insert(operation);
            size += multiplicity;

            for (const mlir::Value result : operation->getResults()) {
                drainedValues.insert(result);
            }
            continue;
        }

        const bool yieldsNoRows = operation->getNumResults() > 0 && llvm::all_of(operation->getResults(), [this](mlir::Value result) {
            return !mlir::isa<mlir::db::ColumnType>(result.getType()) || yieldsConstantColumn(result, _constantColumns);
        });
        if (!readsRows && !isSink && yieldsNoRows) {
            stream._ahead.push_back(operation);
            continue;
        }

        const bool lowersOnEachPath = lowersInsideItsRows(operation) || mlir::isa<mlir::db::Output>(operation);
        const size_t weight = multiplicity * countOperations(operation);
        if (!lowersOnEachPath || size + weight > DEPENDENT_PATHS_BUDGET) {
            break;
        }

        size += weight;
        stream._streamed.insert(operation);

        for (const mlir::Value result : operation->getResults()) {
            streamedValues.insert(result);
        }

        if (mlir::isa<mlir::db::DependentJoin>(operation)) {
            multiplicity *= 2;
        }
    }

    if (!lowersTheBlock) {
        operation = join->getNextNode();
    }

    stream._cut = operation && !operation->hasTrait<mlir::OpTrait::IsTerminator>() ? operation : nullptr;
    const bool cutsTheTerminator = operation && operation->hasTrait<mlir::OpTrait::IsTerminator>()
                                && !stream._streamed.contains(operation)
                                && llvm::any_of(operation->getOperands(), [&streamedValues](mlir::Value value) { return streamedValues.contains(value); });
    if (cutsTheTerminator) {
        stream._cut = operation;
    }

    if (!stream._cut) {
        return;
    }

    // The columns of the rows the rest of the block reads, in the order it first reads them
    llvm::SmallPtrSet<mlir::Value, 8> crossing;
    for (mlir::Operation* after = stream._cut; after; after = after->getNextNode()) {
        llvm::SmallVector<mlir::Value, 8> reads;
        collectValuesRead(after, reads);

        for (const mlir::Value value : reads) {
            if (streamedValues.contains(value) && crossing.insert(value).second) {
                stream._crossing.push_back(value);
            }
        }
    }

    // A row the rest of the block reads no column of still counts, once per row
    if (stream._crossing.empty()) {
        stream._crossing.push_back(join->getResult(0));
    }

    stream._runsTheChainAlone = llvm::any_of(stream._crossing, mlir::db::isStepScopedColumn);
}

void DBLowering::openDependentStream(DependentStream& stream) {
    for (mlir::Operation* const operation : stream._ahead) {
        lowerStreamOperation(*operation);
        _loweredAhead.insert(operation);
    }

    if (stream._cut) {
        _builder.setInsertionPointToStart(_rootBlock);
        stream._rowBuffer = _builder.create<nl::RowBuffer>(_builder.getUnknownLoc()).getState();
    }

    for (mlir::Operation* operation = stream._start->getNextNode(); operation != stream._cut; operation = operation->getNextNode()) {
        mlir::db::RemoveDuplicates dedup = mlir::dyn_cast<mlir::db::RemoveDuplicates>(operation);
        if (dedup && stream._streamed.contains(operation)) {
            _streamBuffers[operation] = lowerRemoveDuplicatesBuffer(dedup);
        }
    }
}

void DBLowering::lowerStreamFrom(mlir::Operation* operation) {
    DependentStream& stream = *_dependentStream;

    for (; operation != stream._cut; operation = operation->getNextNode()) {
        if (!stream._streamed.contains(operation)) {
            continue;
        }

        const auto streamSink = llvm::find_if(stream._sinks, [operation](const StreamSink& sink) { return sink._sink == operation; });
        if (streamSink != stream._sinks.end()) {
            lowerStreamSink(*streamSink);
            continue;
        }

        lowerStreamOperation(*operation);

        if (mlir::isa<mlir::db::DependentJoin>(operation)) {
            return;
        }
    }

    if (!stream._cut) {
        return;
    }

    llvm::SmallVector<mlir::Value, 8> chunks;
    for (const mlir::Value column : stream._crossing) {
        chunks.push_back(mapValue(column));
    }

    rowAlignBufferedChunks(chunks);

    setInsertionInto(deepestOwnerBlock(chunks, _rootBlock));
    nl::RowCollect collect = _builder.create<nl::RowCollect>(_builder.getUnknownLoc(), stream._rowBuffer, mlir::Value(), chunks);
    stream._rowCollects.push_back(collect.getOperation());
}

void DBLowering::lowerStreamOperation(mlir::Operation& operation) {
    _blockLowering->_lowerOperation(operation);
}

// The first path to reach a sink makes its buffer in the root the stream started in, so that
// it is reset there and not once per path
void DBLowering::lowerStreamSink(StreamSink& sink) {
    mlir::Block* const pathRoot = _rootBlock;
    const bool makesTheBuffer = !sink._state;
    mlir::Operation* const operation = sink._sink;

    const auto withStreamRoot = [this, pathRoot](auto makeBuffer) {
        _rootBlock = _dependentStream->_root;
        makeBuffer();
        _rootBlock = pathRoot;
    };

    if (mlir::db::Sort sort = mlir::dyn_cast<mlir::db::Sort>(operation)) {
        if (makesTheBuffer) {
            withStreamRoot([this, &sink, sort] { sink._state = lowerSortBuffer(sort); });
        }
        sink._updates.push_back(lowerSortUpdate(sort, sink._state));
    } else if (mlir::db::GroupAggregate group = mlir::dyn_cast<mlir::db::GroupAggregate>(operation)) {
        if (makesTheBuffer) {
            withStreamRoot([this, &sink, group] { sink._state = lowerGroupAggregateBuffer(group); });
        }
        sink._updates.push_back(lowerGroupAggregateUpdate(group, sink._state));
    } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(operation)) {
        if (makesTheBuffer) {
            withStreamRoot([this, &sink, collect] { sink._state = lowerCollectBuffer(collect); });
        }
        sink._updates.push_back(lowerCollectUpdate(collect, sink._state));
    } else if (mlir::db::Count count = mlir::dyn_cast<mlir::db::Count>(operation)) {
        if (makesTheBuffer) {
            withStreamRoot([this, &sink, count] { lowerCountBuffer(count, sink._state, sink._distinctState); });
        }
        sink._updates.push_back(lowerCountUpdate(count, sink._state, sink._distinctState));
    } else {
        storage::AggregateKind kind {};
        bool distinct = false;
        matchOneRowAggregate(operation, kind, distinct);

        const mlir::Value inputChunk = aggregatedChunk(operation->getOperand(0));
        if (makesTheBuffer) {
            withStreamRoot([this, &sink, inputChunk, kind, distinct] {
                lowerAggregateBuffer(inputChunk, kind, distinct, sink._state, sink._distinctState);
            });
        }
        sink._updates.push_back(lowerAggregateUpdate(inputChunk, kind, sink._state, sink._distinctState));
    }
}

void DBLowering::closeDependentStream(DependentStream& stream) {
    for (StreamSink& sink : stream._sinks) {
        mlir::Operation* const operation = sink._sink;
        mlir::Operation* const firstUpdate = sink._updates.front();

        const bool feedsOneBuffer = mlir::isa<nl::SortCollect, nl::GroupAggregateUpdate, nl::CollectUpdate>(firstUpdate);
        if (feedsOneBuffer) {
            llvm::SmallVector<mlir::MutableOperandRange, 8> updatedRanges;
            for (mlir::Operation* const update : sink._updates) {
                updatedRanges.push_back(updatedColumns(update));
            }

            reconcileBranchResultTypes(updatedRanges, mlir::ArrayAttr());
        }

        if (mlir::db::Sort sort = mlir::dyn_cast<mlir::db::Sort>(operation)) {
            lowerSortDrain(sort, sink._state, mlir::cast<nl::SortCollect>(firstUpdate));
        } else if (mlir::db::GroupAggregate group = mlir::dyn_cast<mlir::db::GroupAggregate>(operation)) {
            lowerGroupAggregateDrain(group, sink._state, mlir::cast<nl::GroupAggregateUpdate>(firstUpdate));
        } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(operation)) {
            lowerCollectDrain(collect, sink._state, mlir::cast<nl::CollectUpdate>(firstUpdate));
        } else if (mlir::db::Count count = mlir::dyn_cast<mlir::db::Count>(operation)) {
            lowerCountDrain(count, mlir::cast<nl::CountUpdate>(firstUpdate));
        } else {
            lowerAggregateDrain(operation->getResult(0), mlir::cast<nl::AggregateUpdate>(firstUpdate));
        }
    }

    llvm::SmallVector<nl::Output, 4> outputs;
    stream._paths->walk([&outputs](nl::Output output) {
        outputs.push_back(output);
    });

    if (outputs.size() > 1) {
        llvm::SmallVector<mlir::MutableOperandRange, 4> outputColumns;
        for (nl::Output output : outputs) {
            outputColumns.push_back(output.getColumnsMutable());
        }

        const std::optional<mlir::ArrayAttr> columnNames = outputs.front().getColumnNames();
        reconcileBranchResultTypes(outputColumns, columnNames.value_or(mlir::ArrayAttr()));
    }

    if (stream._cut) {
        llvm::SmallVector<mlir::MutableOperandRange, 4> collectedColumns;
        for (mlir::Operation* const collect : stream._rowCollects) {
            collectedColumns.push_back(updatedColumns(collect));
        }

        reconcileBranchResultTypes(collectedColumns, mlir::ArrayAttr());

        nl::RowCollect firstCollect = mlir::cast<nl::RowCollect>(stream._rowCollects.front());
        const llvm::SmallVector<mlir::Type, 8> chunkTypes(firstCollect.getColumns().getTypes());
        const nl::IteratorType iteratorType = nl::IteratorType::get(_builder.getContext(), chunkTypes);

        setInsertionInto(_rootBlock);
        nl::RowDrain drain = _builder.create<nl::RowDrain>(_builder.getUnknownLoc(), iteratorType, stream._rowBuffer);
        nl::For rowLoop = _builder.create<nl::For>(_builder.getUnknownLoc(), drain.getResult(), loopLimitHandle(stream._start));

        mlir::Block* const rows = rowLoop.getBody();
        _innermostLoopBody = rows;
        _innermostCardinality = rows->getArgument(0);

        for (const auto [index, column] : llvm::enumerate(stream._crossing)) {
            _valueMap[column] = rows->getArgument(static_cast<unsigned>(index));
        }
    }

    for (mlir::Operation* const operation : stream._streamed) {
        _loweredAhead.insert(operation);
        _streamBuffers.erase(operation);
    }
}
