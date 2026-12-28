#include "DBLowering.h"

#include <stddef.h>

#include <array>

#include <mlir/IR/Location.h>

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/OpDefinition.h"
#include "mlir/IR/Types.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/Support/Casting.h"

#include "DBCarriedColumns.h"
#include "DBLoweringChunkTypes.h"
#include "DBLoweringRowFlow.h"
#include "DBProbeCondition.h"
#include "DBPassUtils.h"
#include "IRConstantColumn.h"
#include "NLOps.h"

#include "BioAssert.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

void DBLowering::lowerDependentJoin(mlir::db::DependentJoin join) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::db::DependentFactor factor = join.getFactorOp();
    const mlir::Value state = dependentBufferOf(factor);

    RowStream* const outerStream = _rowStream;
    const bool startsAStream = !outerStream || !outerStream->_streamed.contains(join.getOperation());

    RowStream stream;
    if (startsAStream) {
        matchRowStream(join.getOperation(), stream);
    }

    const size_t keyCount = join.getKeys().size();

    llvm::SmallVector<mlir::Value, 8> pairedColumns;
    collectPairedColumns(join, pairedColumns);

    llvm::SmallVector<mlir::Value, 8> probeChunks;
    for (const mlir::Value key : join.getKeys()) {
        probeChunks.push_back(mapValue(key));
    }
    for (const mlir::Value paired : pairedColumns) {
        probeChunks.push_back(movedValue(paired));
    }
    rowAlignBufferedChunks(probeChunks);

    // The factor's table, body and chain take the key types of whichever join is lowered
    // first, so every join hands its keys in the shape that holds a null
    for (mlir::Value& keyChunk : llvm::MutableArrayRef<mlir::Value>(probeChunks).take_front(keyCount)) {
        keyChunk = paddedColumnChunk(keyChunk);
    }

    if (stream._runsTheChainAlone) {
        lowerChain(join, probeChunks);
        lowerJoinCondition(join);
        return;
    }

    if (startsAStream) {
        openRowStream(stream);
        _rowStream = &stream;
    }

    setInsertionInto(deepestOwnerBlock(probeChunks, _rootBlock));

    const llvm::ArrayRef<mlir::Value> keyChunks = llvm::ArrayRef<mlir::Value>(probeChunks).take_front(keyCount);
    nl::DependentEnter enter = _builder.create<nl::DependentEnter>(loc, state, keyChunks);
    nl::If keeps = _builder.create<nl::If>(loc, enter.getKeeps(), false);

    llvm::SmallVector<mlir::Type, 8> resultTypes;
    for (const mlir::Value chunk : probeChunks) {
        resultTypes.push_back(chunk.getType());
    }
    callDependentFactorBody(factor, enter.getNewKeys(), keeps.getThenBlock(), state, resultTypes);

    _builder.setInsertionPointAfter(keeps);
    nl::DependentKept kept = _builder.create<nl::DependentKept>(loc, state);
    nl::Subroutine tail = _builder.create<nl::Subroutine>(loc, llvm::ArrayRef<mlir::Type>());
    nl::If paths = _builder.create<nl::If>(loc, kept.getKept(), true);

    nl::Call keptCall = lowerKeptPath(join, paths.getThenBlock(), state, enter.getSlots(), probeChunks, resultTypes, tail);

    // The tail runs inside the chain's loop, so a join of this factor in the tail would call
    // the chain while it runs: the tail is lowered with the factor's chain marked as running
    const bool callsTheSharedChain = canCallTheSharedChain(join);
    nl::Call chainCall = lowerChainPath(join, paths.getElseBlock(), probeChunks, tail, callsTheSharedChain);

    if (callsTheSharedChain) {
        _runningChains.push_back(factor.getOperation());
    }

    lowerTail(join, tail, keptCall, chainCall);

    if (callsTheSharedChain) {
        _runningChains.pop_back();
    }

    _joinsTestedByTheirProbe.erase(join.getOperation());

    if (startsAStream) {
        _rowStream = outerStream;
        closeRowStream(stream);
    }
}

nl::Call DBLowering::lowerKeptPath(mlir::db::DependentJoin join,
                                   mlir::Block* path,
                                   mlir::Value state,
                                   mlir::Value slots,
                                   llvm::ArrayRef<mlir::Value> probeChunks,
                                   llvm::ArrayRef<mlir::Type> resultTypes,
                                   nl::Subroutine tail) {
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = path;

    setInsertionInto(path);

    const size_t keyCount = join.getKeys().size();
    const size_t carriedCount = join.getColumnsToCarry().size();
    const llvm::ArrayRef<mlir::Value> probeKeys = probeChunks.take_front(keyCount);
    const llvm::ArrayRef<mlir::Type> tableTypes = resultTypes.drop_front(probeChunks.size());

    llvm::SmallVector<mlir::Value, 4> conditionChunks;
    collectConditionChunks(join, probeKeys, probeChunks.drop_front(keyCount), conditionChunks);

    llvm::SmallVector<mlir::Type, 4> conditionTypes;
    for (const mlir::Value chunk : conditionChunks) {
        conditionTypes.push_back(chunk.getType());
    }

    // A condition the probe can run is tested before a pair is written: the probe then pairs
    // the key and the carry set alone, and reads the other condition columns once per row
    DBProbeCondition program;
    const bool testsInTheProbe = program.match(join, tableTypes, conditionTypes);
    const llvm::ArrayRef<mlir::Value> probedChunks = testsInTheProbe ? probeChunks.take_front(keyCount + carriedCount) : probeChunks;
    const size_t pairedCount = probedChunks.size() - keyCount;

    llvm::SmallVector<mlir::Type, 16> chunkTypes;
    for (const mlir::Value chunk : probedChunks) {
        chunkTypes.push_back(chunk.getType());
    }
    chunkTypes.append(tableTypes.begin(), tableTypes.end());

    // The probe lays out the columns it pairs, the key then the carry set, then the
    // factor's, where the join's results put the factor's between the two
    const mlir::Location loc = _builder.getUnknownLoc();
    const nl::IteratorType iteratorType = nl::IteratorType::get(_builder.getContext(), chunkTypes);
    const llvm::ArrayRef<mlir::Value> testedChunks = testsInTheProbe ? llvm::ArrayRef<mlir::Value>(conditionChunks) : llvm::ArrayRef<mlir::Value>();
    nl::DependentProbe probe = _builder.create<nl::DependentProbe>(loc, iteratorType, state, slots, probedChunks, testedChunks);

    if (testsInTheProbe) {
        const mlir::OpBuilder::InsertionGuard guard(_builder);

        llvm::SmallVector<mlir::Type, 8> argumentTypes(tableTypes.begin(), tableTypes.end());
        argumentTypes.append(conditionTypes.begin(), conditionTypes.end());
        const llvm::SmallVector<mlir::Location, 8> locations(argumentTypes.size(), loc);

        mlir::Block* const condition = _builder.createBlock(&probe.getCondition(), {}, argumentTypes, locations);
        program.emit(_builder, condition);

        _joinsTestedByTheirProbe.insert(join.getOperation());
    }

    buildLoopForSource(probe.getResult(), join.getOperation());

    mlir::Block* const pairs = _innermostLoopBody;
    const llvm::SmallVector<mlir::Value, 16> pairChunks(pairs->args_begin(), pairs->args_end());
    const llvm::ArrayRef<mlir::Value> keyChunks = llvm::ArrayRef<mlir::Value>(pairChunks).take_front(keyCount);
    const llvm::ArrayRef<mlir::Value> pairedPairChunks = llvm::ArrayRef<mlir::Value>(pairChunks).slice(keyCount, pairedCount);

    for (const auto [index, result] : llvm::enumerate(join.getKeyResults())) {
        _valueMap[result] = keyChunks[index];
    }
    for (const auto [index, result] : llvm::enumerate(join.getCarriedResults())) {
        _valueMap[result] = pairedPairChunks[index];
    }
    for (const auto [index, result] : llvm::enumerate(join.getFactorResults())) {
        _valueMap[result] = pairChunks[keyCount + pairedCount + index];
    }

    if (!testsInTheProbe) {
        bindConditionArguments(join, keyChunks, pairedPairChunks);
    }

    nl::Call call = callTail(join, tail);

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    return call;
}

bool DBLowering::canCallTheSharedChain(mlir::db::DependentJoin join) const {
    mlir::Operation* const factorOp = join.getFactorOp().getOperation();

    // A subroutine holds one set of columns and loops, so it cannot be called while it runs.
    // Inside a factor's body or chain, who is running is not known: they have several callers.
    const bool mayCallItWhileItRuns = _sharedFactorDepth > 0 || llvm::is_contained(_runningChains, factorOp);

    return !mayCallItWhileItRuns;
}

nl::Call DBLowering::lowerChainPath(mlir::db::DependentJoin join,
                                    mlir::Block* path,
                                    llvm::ArrayRef<mlir::Value> probeChunks,
                                    nl::Subroutine tail,
                                    bool callsTheSharedChain) {
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = path;
    _innermostLoopBody = nullptr;
    _innermostCardinality = probeChunks.front();

    nl::Call call;
    if (callsTheSharedChain) {
        call = callDependentChain(join, path, probeChunks, tail);
    } else {
        lowerChain(join, probeChunks);

        if (_joinsTestedByTheirProbe.contains(join.getOperation())) {
            lowerJoinCondition(join);
        }

        call = callTail(join, tail);
    }

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    return call;
}

nl::Call DBLowering::callDependentChain(mlir::db::DependentJoin join,
                                        mlir::Block* path,
                                        llvm::ArrayRef<mlir::Value> probeChunks,
                                        nl::Subroutine tail) {
    const mlir::Location loc = _builder.getUnknownLoc();
    const size_t keyCount = join.getKeys().size();
    const llvm::ArrayRef<mlir::Value> keyChunks = probeChunks.take_front(keyCount);
    const llvm::ArrayRef<mlir::Value> carriedChunks = probeChunks.drop_front(keyCount);

    mlir::db::DependentFactor factor = join.getFactorOp();
    nl::Subroutine chain = dependentChainOf(factor, keyChunks, path);
    mlir::Block* const chainBlock = chain.getBody();
    const mlir::Type rowsType = chainBlock->getArgument(static_cast<unsigned>(keyCount + 2)).getType();

    // The chain's loops are bounded by the counter of the LIMIT this join's rows feed, or by
    // one no query spends
    mlir::Value counter = loopLimitHandle(join.getOperation());
    if (!counter) {
        counter = unspentLimitHandle();
    } else if (_chainsKeepingWholeSteps.contains(factor.getOperation())) {
        keepWholeSteps(counter);
    }

    setInsertionInto(path);
    nl::RowTags tags = _builder.create<nl::RowTags>(loc, keyChunks.front());
    nl::Subroutine rows = _builder.create<nl::Subroutine>(loc, mlir::cast<nl::SubroutineType>(rowsType).getArgumentTypes());

    nl::Call tailCall = lowerChainRows(join, rows, keyChunks, carriedChunks, tail);

    llvm::SmallVector<mlir::Value, 8> arguments;
    for (const auto [keyChunk, argument] : llvm::zip(keyChunks, chainBlock->getArguments())) {
        arguments.push_back(branchChunkAs(keyChunk, argument.getType()));
    }
    arguments.push_back(tags.getTag());
    arguments.push_back(counter);
    arguments.push_back(rows.getHandle());

    setInsertionInto(path);
    _builder.create<nl::Call>(loc, chain.getHandle(), arguments);

    return tailCall;
}

nl::Call DBLowering::lowerChainRows(mlir::db::DependentJoin join,
                                    nl::Subroutine rows,
                                    llvm::ArrayRef<mlir::Value> keyChunks,
                                    llvm::ArrayRef<mlir::Value> carriedChunks,
                                    nl::Subroutine tail) {
    mlir::Block* const rowsBlock = rows.getBody();
    const size_t keyCount = keyChunks.size();
    const size_t factorCount = join.getFactorResults().size();
    const mlir::Value tag = rowsBlock->getArgument(static_cast<unsigned>(keyCount + factorCount));

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = rowsBlock;
    _innermostLoopBody = rowsBlock;
    _innermostCardinality = rowsBlock->getArgument(0);

    for (const auto [index, result] : llvm::enumerate(join.getKeyResults())) {
        _valueMap[result] = rowsBlock->getArgument(static_cast<unsigned>(index));
    }
    for (const auto [index, result] : llvm::enumerate(join.getFactorResults())) {
        _valueMap[result] = rowsBlock->getArgument(static_cast<unsigned>(keyCount + index));
    }

    // The chain was handed the key chunks, and hands the key back: a carried column that is
    // a key is read from there
    llvm::SmallVector<mlir::Value, 8> fetchedChunks;
    llvm::SmallVector<mlir::Type, 8> fetchedTypes;
    for (const mlir::Value chunk : carriedChunks) {
        if (!llvm::is_contained(keyChunks, chunk)) {
            fetchedChunks.push_back(chunk);
            fetchedTypes.push_back(chunk.getType());
        }
    }

    mlir::ValueRange fetched;
    if (!fetchedChunks.empty()) {
        setInsertionInto(rowsBlock);
        nl::Gather gather = _builder.create<nl::Gather>(_builder.getUnknownLoc(), fetchedTypes, tag, fetchedChunks);
        fetched = gather.getResults();
    }

    size_t fetchedIndex = 0;
    llvm::SmallVector<mlir::Value, 8> pairedChunks;
    for (const mlir::Value chunk : carriedChunks) {
        const auto* const key = llvm::find(keyChunks, chunk);
        if (key != keyChunks.end()) {
            pairedChunks.push_back(rowsBlock->getArgument(static_cast<unsigned>(key - keyChunks.begin())));
        } else {
            pairedChunks.push_back(fetched[fetchedIndex]);
            fetchedIndex++;
        }
    }

    for (const auto [index, result] : llvm::enumerate(join.getCarriedResults())) {
        _valueMap[result] = pairedChunks[index];
    }

    const llvm::SmallVector<mlir::Value, 4> keyRowChunks(rowsBlock->args_begin(), rowsBlock->args_begin() + keyCount);
    bindConditionArguments(join, keyRowChunks, pairedChunks);

    if (_joinsTestedByTheirProbe.contains(join.getOperation())) {
        lowerJoinCondition(join);
    }

    nl::Call call = callTail(join, tail);

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    return call;
}

nl::Subroutine DBLowering::dependentChainOf(mlir::db::DependentFactor factor,
                                            llvm::ArrayRef<mlir::Value> keyChunks,
                                            mlir::Block* callBlock) {
    mlir::Operation* const factorOp = factor.getOperation();
    if (const mlir::Value handle = _dependentChains.lookup(factorOp)) {
        return mlir::cast<nl::Subroutine>(handle.getDefiningOp());
    }

    const mlir::OpBuilder::InsertionGuard guard(_builder);

    mlir::Operation* const holder = _entryBlock->findAncestorOpInBlock(*callBlock->getParentOp());
    bioassert(holder, "A dependent join is lowered inside the function's block");
    _builder.setInsertionPoint(holder);

    mlir::MLIRContext* const context = _builder.getContext();
    const mlir::Location loc = _builder.getUnknownLoc();
    const mlir::Type tagElement = mlir::IntegerType::get(context, 64, mlir::IntegerType::Unsigned);

    llvm::SmallVector<mlir::Type, 8> argumentTypes;
    for (const mlir::Value keyChunk : keyChunks) {
        argumentTypes.push_back(keyChunk.getType());
    }
    argumentTypes.push_back(nl::ChunkType::get(context, tagElement));
    argumentTypes.push_back(nl::LimitStateType::get(context));

    nl::Subroutine chain = _builder.create<nl::Subroutine>(loc, argumentTypes);
    _dependentChains[factorOp] = chain.getHandle();
    mlir::Block* const chainBlock = chain.getBody();
    const mlir::Value counter = chainBlock->getArgument(static_cast<unsigned>(keyChunks.size() + 1));

    // The body carries the tag of its rows in place of any join's columns, so one chain serves
    // every join of the factor: each fetches its own columns by the tag
    const std::array<mlir::Type, 1> tagColumn {mlir::db::ColumnType::get(context, tagElement)};
    mlir::db::DependentFactor tagged = mlir::db::carryThroughFactor(factor, tagColumn, factorOp);
    mlir::Block& body = tagged.getBody().front();

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = chainBlock;
    _innermostLoopBody = nullptr;
    _innermostCardinality = chainBlock->getArgument(0);

    // The body takes the key and the tag; the counter after them is no column
    for (const auto [argument, chunk] : llvm::zip(body.getArguments(), chainBlock->getArguments())) {
        _valueMap[argument] = chunk;
    }

    // Each loop of the body is bounded by the counter the caller passes
    mlir::Operation* const taggedOp = tagged.getOperation();
    _limitHandles[taggedOp] = counter;
    for (mlir::Operation& operation : body) {
        _loopLimits[&operation] = taggedOp;
    }

    const mlir::Value previousChainCounter = _chainCounter;
    const bool previousChainCounterKeepsWholeSteps = _chainCounterKeepsWholeSteps;
    _chainCounter = counter;
    _chainCounterKeepsWholeSteps = false;

    _sharedFactorDepth++;
    for (mlir::Operation& operation : body.without_terminator()) {
        lowerOperation(operation);
    }
    _sharedFactorDepth--;

    if (_chainCounterKeepsWholeSteps) {
        _chainsKeepingWholeSteps.insert(factorOp);
    }

    _chainCounter = previousChainCounter;
    _chainCounterKeepsWholeSteps = previousChainCounterKeepsWholeSteps;

    llvm::SmallVector<mlir::Value, 16> yieldedChunks;
    llvm::SmallVector<mlir::Type, 16> yieldedTypes;
    for (const auto [index, column] : llvm::enumerate(tagged.getBodyYield().getColumns())) {
        yieldedChunks.push_back(index < keyChunks.size() ? mapValue(column) : movedValue(column));
    }

    rowAlignFactorChunks(yieldedChunks);

    for (const mlir::Value chunk : yieldedChunks) {
        yieldedTypes.push_back(chunk.getType());
    }

    const mlir::BlockArgument rows = chain.addArgument(nl::SubroutineType::get(context, yieldedTypes));

    setInsertionInto(deepestOwnerBlock(yieldedChunks, chainBlock));
    _builder.create<nl::Call>(loc, rows, yieldedChunks);

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    _limitHandles.erase(taggedOp);
    eraseOp(taggedOp);

    return chain;
}

void DBLowering::collectPairedColumns(mlir::db::DependentJoin join, llvm::SmallVectorImpl<mlir::Value>& columns) {
    const mlir::OperandRange keys = join.getKeys();
    const mlir::OperandRange carried = join.getColumnsToCarry();
    columns.append(carried.begin(), carried.end());

    for (const mlir::Value column : join.getConditionColumns()) {
        const bool isPaired = llvm::is_contained(keys, column) || llvm::is_contained(columns, column);
        if (!isPaired) {
            columns.push_back(column);
        }
    }
}

void DBLowering::collectConditionChunks(mlir::db::DependentJoin join,
                                        llvm::ArrayRef<mlir::Value> keyChunks,
                                        llvm::ArrayRef<mlir::Value> pairedChunks,
                                        llvm::SmallVectorImpl<mlir::Value>& chunks) {
    llvm::SmallVector<mlir::Value, 8> pairedColumns;
    collectPairedColumns(join, pairedColumns);

    const mlir::OperandRange keys = join.getKeys();
    for (const mlir::Value column : join.getConditionColumns()) {
        const size_t keyIndex = static_cast<size_t>(llvm::find(keys, column) - keys.begin());

        if (keyIndex < keys.size()) {
            chunks.push_back(keyChunks[keyIndex]);
        } else {
            chunks.push_back(pairedChunks[llvm::find(pairedColumns, column) - pairedColumns.begin()]);
        }
    }
}

void DBLowering::bindConditionArguments(mlir::db::DependentJoin join,
                                        llvm::ArrayRef<mlir::Value> keyChunks,
                                        llvm::ArrayRef<mlir::Value> pairedChunks) {
    mlir::Region& condition = join.getCondition();
    if (condition.empty()) {
        return;
    }

    llvm::SmallVector<mlir::Value, 4> conditionChunks;
    collectConditionChunks(join, keyChunks, pairedChunks, conditionChunks);

    mlir::Block& body = condition.front();
    const mlir::ResultRange factorResults = join.getFactorResults();
    const size_t factorCount = factorResults.size();

    for (const auto [index, result] : llvm::enumerate(factorResults)) {
        _valueMap[body.getArgument(static_cast<unsigned>(index))] = mapValue(result);
    }

    for (const auto [index, chunk] : llvm::enumerate(conditionChunks)) {
        _valueMap[body.getArgument(static_cast<unsigned>(factorCount + index))] = chunk;
    }
}

void DBLowering::lowerJoinCondition(mlir::db::DependentJoin join) {
    mlir::db::Yield yield = join.getConditionYield();
    if (!yield) {
        return;
    }

    for (mlir::Operation& operation : join.getCondition().front().without_terminator()) {
        lowerOperation(operation);
    }

    llvm::SmallVector<mlir::Value, 16> columns;
    collectReadResults(join, columns);

    llvm::SmallVector<mlir::Value, 16> chunks;
    for (const mlir::Value column : columns) {
        chunks.push_back(movedValue(column));
    }

    const mlir::ResultRange kept = cutRows(mapValue(yield.getColumns().front()), chunks);
    for (const auto [column, keptChunk] : llvm::zip_equal(columns, kept)) {
        _valueMap[column] = keptChunk;
    }
}

void DBLowering::collectReadResults(mlir::db::DependentJoin join, llvm::SmallVectorImpl<mlir::Value>& columns) {
    for (const mlir::Value result : join->getResults()) {
        if (!result.use_empty()) {
            columns.push_back(result);
        }
    }

    // A pair no op reads a column of still counts, once per pair
    if (columns.empty()) {
        columns.push_back(join->getResult(0));
    }
}

void DBLowering::collectTailColumns(mlir::db::DependentJoin join, llvm::SmallVectorImpl<mlir::Value>& columns) {
    collectReadResults(join, columns);

    // The tail tests the condition its paths did not, on the columns its arguments read
    mlir::Region& condition = join.getCondition();
    if (condition.empty() || _joinsTestedByTheirProbe.contains(join.getOperation())) {
        return;
    }

    for (const mlir::Value argument : condition.front().getArguments()) {
        if (!argument.use_empty()) {
            columns.push_back(argument);
        }
    }
}

nl::Call DBLowering::callTail(mlir::db::DependentJoin join, nl::Subroutine tail) {
    llvm::SmallVector<mlir::Value, 16> columns;
    collectTailColumns(join, columns);

    llvm::SmallVector<mlir::Value, 16> chunks;
    for (const mlir::Value column : columns) {
        chunks.push_back(movedValue(column));
    }

    rowAlignBufferedChunks(chunks);

    setInsertionInto(deepestOwnerBlock(chunks, _rootBlock));

    return _builder.create<nl::Call>(_builder.getUnknownLoc(), tail.getHandle(), chunks);
}

void DBLowering::lowerTail(mlir::db::DependentJoin join, nl::Subroutine tail, nl::Call keptCall, nl::Call chainCall) {
    const std::array<mlir::MutableOperandRange, 2> calledChunks {keptCall.getArgumentsMutable(), chainCall.getArgumentsMutable()};
    reconcileBranchResultTypes(calledChunks, mlir::ArrayAttr());

    llvm::SmallVector<mlir::Value, 16> columns;
    collectTailColumns(join, columns);

    for (const auto [column, chunk] : llvm::zip_equal(columns, keptCall.getArguments())) {
        _valueMap[column] = tail.addArgument(chunk.getType());
    }

    mlir::Block* const body = tail.getBody();

    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = body;
    _innermostLoopBody = body;
    _innermostCardinality = body->getArgument(0);

    setInsertionInto(body);

    if (!_joinsTestedByTheirProbe.contains(join.getOperation())) {
        lowerJoinCondition(join);
    }

    lowerStreamFrom(join->getNextNode());

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;
}

void DBLowering::lowerChain(mlir::db::DependentJoin join, llvm::ArrayRef<mlir::Value> probeChunks) {
    llvm::SmallVector<mlir::Value, 8> pairedColumns;
    collectPairedColumns(join, pairedColumns);

    llvm::SmallVector<mlir::Type, 8> pairedTypes;
    for (const mlir::Value column : pairedColumns) {
        pairedTypes.push_back(column.getType());
    }

    mlir::db::DependentFactor chain = mlir::db::carryThroughFactor(join.getFactorOp(), pairedTypes, join.getOperation());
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

    const size_t keyCount = join.getKeys().size();

    llvm::SmallVector<mlir::Value, 16> yieldedChunks;
    for (const auto [index, column] : llvm::enumerate(chain.getBodyYield().getColumns())) {
        yieldedChunks.push_back(index < keyCount ? mapValue(column) : movedValue(column));
    }

    rowAlignFactorChunks(yieldedChunks);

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

    const llvm::ArrayRef<mlir::Value> yielded = yieldedChunks;
    bindConditionArguments(join, yielded.take_front(keyCount), yielded.drop_front(keyCount + factorCount));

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
            for (const auto [index, column] : llvm::enumerate(yield.getColumns())) {
                yieldedChunks.push_back(index < newKeys.size() ? mapValue(column) : movedValue(column));
            }
        } else {
            lowerOperation(operation);
        }
    }

    rowAlignFactorChunks(yieldedChunks);

    const size_t keyCount = newKeys.size();

    // The buffer keeps a list the factor yields by handle, so a join of it after the join copies
    // no element
    for (mlir::Value& chunk : llvm::MutableArrayRef<mlir::Value>(yieldedChunks).drop_front(keyCount)) {
        if (isListChunk(chunk.getType())) {
            chunk = listRefsChunk(chunk);
        }
    }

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

void DBLowering::callDependentFactorBody(mlir::db::DependentFactor factor,
                                         mlir::ValueRange newKeys,
                                         mlir::Block* block,
                                         mlir::Value state,
                                         llvm::SmallVectorImpl<mlir::Type>& factorTypes) {
    nl::Subroutine body = dependentBodyOf(factor, newKeys, block, state);

    const mlir::OpBuilder::InsertionGuard guard(_builder);
    mlir::Block* const previousRoot = _rootBlock;
    mlir::Block* const previousInnermostLoopBody = _innermostLoopBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _rootBlock = block;
    _innermostLoopBody = nullptr;
    _innermostCardinality = newKeys.front();

    llvm::SmallVector<mlir::Value, 4> keys;
    for (const auto [newKey, argument] : llvm::zip_equal(newKeys, body.getBody()->getArguments())) {
        keys.push_back(branchChunkAs(newKey, argument.getType()));
    }

    setInsertionInto(block);
    _builder.create<nl::Call>(_builder.getUnknownLoc(), body.getHandle(), keys);

    _rootBlock = previousRoot;
    _innermostLoopBody = previousInnermostLoopBody;
    _innermostCardinality = previousInnermostCardinality;

    const auto addedTypes = _dependentFactorTypes.find(factor.getOperation());
    bioassert(addedTypes != _dependentFactorTypes.end(), "A factor's body is lowered with the types of the columns it adds");
    factorTypes.append(addedTypes->second.begin(), addedTypes->second.end());
}

nl::Subroutine DBLowering::dependentBodyOf(mlir::db::DependentFactor factor,
                                           mlir::ValueRange newKeys,
                                           mlir::Block* callBlock,
                                           mlir::Value state) {
    mlir::Operation* const factorOp = factor.getOperation();
    if (const mlir::Value handle = _dependentBodies.lookup(factorOp)) {
        return mlir::cast<nl::Subroutine>(handle.getDefiningOp());
    }

    const mlir::OpBuilder::InsertionGuard guard(_builder);

    // Every join of the factor calls the body, wherever it is lowered, and the body reads values
    // that hold for the run: it goes in the function's block, ahead of the op holding this call
    mlir::Operation* const holder = _entryBlock->findAncestorOpInBlock(*callBlock->getParentOp());
    bioassert(holder, "A dependent join is lowered inside the function's block");
    _builder.setInsertionPoint(holder);

    const llvm::SmallVector<mlir::Type, 4> keyTypes(newKeys.getTypes());
    nl::Subroutine body = _builder.create<nl::Subroutine>(_builder.getUnknownLoc(), keyTypes);
    _dependentBodies[factorOp] = body.getHandle();

    mlir::Block* const bodyBlock = body.getBody();
    llvm::SmallVector<mlir::Type, 8> addedTypes;

    _sharedFactorDepth++;
    lowerDependentFactorBody(factor, mlir::ValueRange(bodyBlock->getArguments()), bodyBlock, state, addedTypes);
    _sharedFactorDepth--;

    _dependentFactorTypes[factorOp] = addedTypes;

    return body;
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

void DBLowering::matchRowStream(mlir::Operation* start, RowStream& stream) {
    stream._start = start;
    stream._root = _rootBlock;

    const bool lowersTheBlock = _blockLowering && _blockLowering->_block == start->getBlock();

    llvm::SmallPtrSet<mlir::Value, 32> streamedValues;
    llvm::SmallPtrSet<mlir::Value, 8> drainedValues;
    for (const mlir::Value result : start->getResults()) {
        streamedValues.insert(result);
    }

    mlir::Operation* operation = start->getNextNode();

    for (; lowersTheBlock && operation; operation = operation->getNextNode()) {
        llvm::SmallVector<mlir::Value, 8> reads;
        collectValuesRead(operation, reads);

        const bool readsRows = llvm::any_of(reads, [&streamedValues](mlir::Value value) { return streamedValues.contains(value); });
        const bool readsDrains = llvm::any_of(reads, [&drainedValues](mlir::Value value) { return drainedValues.contains(value); });

        storage::AggregateKind kind {};
        bool distinct = false;
        const bool isSink = mlir::isa<mlir::db::Sort, mlir::db::GroupAggregate, mlir::db::Collect, mlir::db::Count>(operation)
                         || matchOneRowAggregate(operation, kind, distinct);
        const bool feedsTheSink = isSink && (!stream._restoresTagOrder || mayTakeRowsByTag(operation));

        if (readsRows && readsDrains) {
            break;
        } else if (readsDrains) {
            for (const mlir::Value result : operation->getResults()) {
                drainedValues.insert(result);
            }
            continue;
        } else if (operation->hasTrait<mlir::OpTrait::IsTerminator>()) {
            if (readsRows && _blockLowering->_lowersTerminatorOnEachPath && !stream._restoresTagOrder) {
                stream._streamed.insert(operation);
                operation = nullptr;
            }
            break;
        } else if (readsRows && feedsTheSink) {
            stream._sinks.push_back(StreamSink {operation});
            stream._streamed.insert(operation);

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

        const bool lowersInTheTail = stream._restoresTagOrder ? keepsEachRowInItsPlace(operation)
                                                              : lowersInsideItsRows(operation) || mlir::isa<mlir::db::Output>(operation);
        if (!lowersInTheTail) {
            break;
        }

        stream._streamed.insert(operation);

        for (const mlir::Value result : operation->getResults()) {
            streamedValues.insert(result);
        }
    }

    if (!lowersTheBlock) {
        operation = start->getNextNode();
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

    collectCrossingColumns(stream, streamedValues);
}

void DBLowering::collectCrossingColumns(RowStream& stream, const llvm::SmallPtrSetImpl<mlir::Value>& streamedValues) {
    stream._crossing.clear();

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
        stream._crossing.push_back(stream._start->getResult(0));
    }

    stream._runsTheChainAlone = llvm::any_of(stream._crossing, mlir::db::isStepScopedColumn);
}

void DBLowering::openRowStream(RowStream& stream) {
    for (mlir::Operation* const operation : stream._ahead) {
        lowerStreamOperation(*operation);
        _loweredAhead.insert(operation);
    }

    stream._drainRoot = _rootBlock;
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
    RowStream& stream = *_rowStream;

    for (; operation != stream._cut; operation = operation->getNextNode()) {
        if (!stream._streamed.contains(operation)) {
            continue;
        }

        const auto streamSink = llvm::find_if(stream._sinks, [operation](const StreamSink& sink) { return sink._sink == operation; });
        if (streamSink != stream._sinks.end() && stream._rowTag && !takesRowsByTag(operation)) {
            cutRowStream(stream, operation);
            break;
        } else if (streamSink != stream._sinks.end()) {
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
        chunks.push_back(movedValue(column));
    }

    rowAlignBufferedChunks(chunks);

    setInsertionInto(deepestOwnerBlock(chunks, _rootBlock));
    stream._rowCollect = _builder.create<nl::RowCollect>(_builder.getUnknownLoc(), stream._rowBuffer, stream._rowTag, chunks);
}

void DBLowering::cutRowStream(RowStream& stream, mlir::Operation* cut) {
    stream._cut = cut;

    for (mlir::Operation* after = cut; after; after = after->getNextNode()) {
        stream._streamed.erase(after);
    }

    llvm::erase_if(stream._sinks, [&stream](const StreamSink& sink) { return !stream._streamed.contains(sink._sink); });

    llvm::SmallPtrSet<mlir::Value, 32> streamedValues;
    streamedValues.insert(stream._start->result_begin(), stream._start->result_end());

    for (mlir::Operation* operation = stream._start->getNextNode(); operation != cut; operation = operation->getNextNode()) {
        const bool feedsASink = llvm::any_of(stream._sinks, [operation](const StreamSink& sink) { return sink._sink == operation; });
        if (stream._streamed.contains(operation) && !feedsASink) {
            streamedValues.insert(operation->result_begin(), operation->result_end());
        }
    }

    collectCrossingColumns(stream, streamedValues);

    const mlir::OpBuilder::InsertionGuard guard(_builder);
    _builder.setInsertionPointToStart(stream._drainRoot);
    stream._rowBuffer = _builder.create<nl::RowBuffer>(_builder.getUnknownLoc()).getState();
}

void DBLowering::lowerStreamOperation(mlir::Operation& operation) {
    _blockLowering->_lowerOperation(operation);
}

// A sink's buffer goes in the root the stream started in, so that it is reset there and not
// at each run of the tail
void DBLowering::lowerStreamSink(StreamSink& sink) {
    mlir::Block* const tailRoot = _rootBlock;
    mlir::Operation* const operation = sink._sink;

    const auto withStreamRoot = [this, tailRoot](auto makeBuffer) {
        _rootBlock = _rowStream->_root;
        makeBuffer();
        _rootBlock = tailRoot;
    };

    if (mlir::db::Sort sort = mlir::dyn_cast<mlir::db::Sort>(operation)) {
        withStreamRoot([this, &sink, sort] { sink._state = lowerSortBuffer(sort); });
        sink._update = lowerSortUpdate(sort, sink._state);
    } else if (mlir::db::GroupAggregate group = mlir::dyn_cast<mlir::db::GroupAggregate>(operation)) {
        withStreamRoot([this, &sink, group] { sink._state = lowerGroupAggregateBuffer(group); });
        sink._update = lowerGroupAggregateUpdate(group, sink._state);
    } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(operation)) {
        withStreamRoot([this, &sink, collect] { sink._state = lowerCollectBuffer(collect); });
        sink._update = lowerCollectUpdate(collect, sink._state);
    } else if (mlir::db::Count count = mlir::dyn_cast<mlir::db::Count>(operation)) {
        withStreamRoot([this, &sink, count] { lowerCountBuffer(count, sink._state, sink._distinctState); });
        sink._update = lowerCountUpdate(count, sink._state, sink._distinctState);
    } else {
        storage::AggregateKind kind {};
        bool distinct = false;
        matchOneRowAggregate(operation, kind, distinct);

        const mlir::Value inputChunk = aggregatedChunk(operation->getOperand(0));
        withStreamRoot([this, &sink, inputChunk, kind, distinct] {
            lowerAggregateBuffer(inputChunk, kind, distinct, sink._state, sink._distinctState);
        });
        sink._update = lowerAggregateUpdate(inputChunk, kind, sink._state, sink._distinctState);
    }

    const mlir::Value rowTag = _rowStream->_rowTag;
    if (!rowTag) {
        return;
    }

    if (nl::CollectUpdate update = mlir::dyn_cast<nl::CollectUpdate>(sink._update)) {
        update.getTagMutable().assign(rowTag);
        sink._state.getDefiningOp<nl::CollectBuffer>().setTagged(true);
    } else if (nl::GroupAggregateUpdate update = mlir::dyn_cast<nl::GroupAggregateUpdate>(sink._update)) {
        update.getTagMutable().assign(rowTag);
        sink._state.getDefiningOp<nl::GroupAggregateBuffer>().setTagged(true);
    }
}

void DBLowering::closeRowStream(RowStream& stream) {
    mlir::Block* const cutRoot = _rootBlock;
    _rootBlock = stream._root;

    for (StreamSink& sink : stream._sinks) {
        mlir::Operation* const operation = sink._sink;
        mlir::Operation* const update = sink._update;

        if (mlir::db::Sort sort = mlir::dyn_cast<mlir::db::Sort>(operation)) {
            lowerSortDrain(sort, sink._state, mlir::cast<nl::SortCollect>(update));
        } else if (mlir::db::GroupAggregate group = mlir::dyn_cast<mlir::db::GroupAggregate>(operation)) {
            lowerGroupAggregateDrain(group, sink._state, mlir::cast<nl::GroupAggregateUpdate>(update));
        } else if (mlir::db::Collect collect = mlir::dyn_cast<mlir::db::Collect>(operation)) {
            lowerCollectDrain(collect, sink._state, mlir::cast<nl::CollectUpdate>(update));
        } else if (mlir::db::Count count = mlir::dyn_cast<mlir::db::Count>(operation)) {
            lowerCountDrain(count, mlir::cast<nl::CountUpdate>(update));
        } else {
            lowerAggregateDrain(operation->getResult(0), mlir::cast<nl::AggregateUpdate>(update));
        }
    }

    _rootBlock = cutRoot;

    if (stream._cut) {
        const llvm::SmallVector<mlir::Type, 8> chunkTypes(stream._rowCollect.getColumns().getTypes());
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
