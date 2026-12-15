#include "DBLowering.h"

#include "mlir/IR/Block.h"
#include "mlir/IR/Builders.h"
#include "mlir/IR/Types.h"

#include "NLOps.h"
#include "DBLoweringRowFlow.h"
#include "DBRegionColumns.h"

#include "IRConstantColumn.h"
#include "IRRowAlignment.h"
#include "NullLiteralType.h"

#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/Support/Casting.h"

using namespace db;

namespace nl = mlir::nl;
namespace storage = mlir::storage;

namespace {

// Whether @param first comes before @param second in the order the function runs its ops
bool comesBefore(mlir::Operation* first, mlir::Operation* second) {
    for (mlir::Operation* secondAncestor = second; secondAncestor; secondAncestor = secondAncestor->getParentOp()) {
        mlir::Operation* const firstAncestor = secondAncestor->getBlock()->findAncestorOpInBlock(*first);
        if (firstAncestor) {
            return firstAncestor != secondAncestor && firstAncestor->isBeforeInBlock(secondAncestor);
        }
    }

    return false;
}

}

bool DBLowering::isConstantReadAsRows(mlir::Value chunk) {
    const auto chunkType = mlir::dyn_cast<nl::ChunkType>(chunk.getType());
    if (!chunkType) {
        return false;
    }

    return isReadAsRows(chunkType.getElementType()) && yieldsConstantColumn(chunk, _constantColumns);
}

bool DBLowering::readsConstantsAsRows(mlir::Operation& operation) {
    return llvm::any_of(operation.getOpOperands(), [this](mlir::OpOperand& operand) {
        const mlir::Value chunk = _valueMap.lookup(operand.get());
        return chunk && !mlir::db::readsAheadOfTheRows(operand) && isConstantReadAsRows(chunk);
    });
}

mlir::Value DBLowering::rowsReadBy(mlir::Operation& operation) {
    llvm::SmallVector<mlir::Value, 4> chunks;
    for (mlir::OpOperand& operand : operation.getOpOperands()) {
        const mlir::Value chunk = _valueMap.lookup(operand.get());
        if (chunk && !mlir::db::readsAheadOfTheRows(operand)) {
            chunks.push_back(chunk);
        }
    }

    return cardinalityDriver(chunks);
}

mlir::Value DBLowering::rowsInFlight() const {
    if (_innermostCardinality) {
        return _innermostCardinality;
    }

    // With no relation in flight, an op of a body run once per row, or of a WHEN branch,
    // reads the one row each step of the nl.each_row its dataflow is rooted in binds
    nl::For rootLoop = mlir::dyn_cast_or_null<nl::For>(_rootBlock->getParentOp());
    const bool bindsOneRow = rootLoop && rootLoop.getIterator().getDefiningOp<nl::EachRow>();

    return bindsOneRow ? _rootBlock->getArgument(0) : mlir::Value();
}

void DBLowering::lowerWithConstantsLaidOut(mlir::Operation& operation,
                                           mlir::Value cardinality,
                                           ChunkPredicate laysOut) {
    const size_t enclosingLaidOutCount = _laidOutOperands.size();

    for (mlir::OpOperand& use : operation.getOpOperands()) {
        const mlir::Value operand = use.get();
        const mlir::Value chunk = _valueMap.lookup(operand);
        if (!chunk || mlir::db::readsAheadOfTheRows(use) || !laysOut(chunk)) {
            continue;
        }

        const mlir::Value laidOutChunk = rowAlignedChunk(chunk, cardinality);
        _laidOutOperands.push_back(LaidOutOperand {operand, chunk, laidOutChunk});
        _valueMap[operand] = laidOutChunk;
    }

    lowerOperationByKind(operation);

    while (_laidOutOperands.size() > enclosingLaidOutCount) {
        const LaidOutOperand laidOut = _laidOutOperands.pop_back_val();
        _valueMap[laidOut._operand] = laidOut._constantChunk;
    }
}

bool DBLowering::computesOnceOverConstants(mlir::Operation& operation) {
    const bool constantThroughOperands = operation.hasTrait<mlir::OpTrait::ConstantThroughOperands>();
    if (!constantThroughOperands || !yieldsConstantColumn(operation.getResult(0), _constantColumns)) {
        return false;
    }

    // A read of the graph behind a write is lowered over the rows reaching it, though the
    // db program holds one value in it, and so is what reads it in turn
    llvm::SmallVector<mlir::Value, 4> reads;
    collectValuesRead(&operation, reads);

    return llvm::all_of(reads, [this](mlir::Value read) {
        const mlir::Value chunk = _valueMap.lookup(read);
        return !chunk || (yieldsConstantColumn(chunk, _constantColumns) && !isKeptValue(chunk));
    });
}

bool DBLowering::raisesOverConstants(mlir::Operation& operation) {
    const bool constantThroughOperands = operation.hasTrait<mlir::OpTrait::ConstantThroughOperands>();
    const bool readsConstantsAlone = constantThroughOperands && llvm::all_of(operation.getOperands(), [this](mlir::Value operand) {
        return yieldsConstantColumn(mapValue(operand), _constantColumns);
    });

    return readsConstantsAlone && !runsWithoutRaising(&operation);
}

bool DBLowering::readsTheGraphBehindAWrite(mlir::Operation& operation) {
    if (_blocksHoldingAWrite.empty() || !operation.hasTrait<mlir::OpTrait::ReadsGraph>() || !computesOnceOverConstants(operation)) {
        return false;
    }

    // The read is computed in the block binding the constants it reads, ahead of that
    // block's loops, so a write anywhere in that block is one it may be moved above
    const bool followsAWriteOfItsBlock = _blocksHoldingAWrite.contains(operation.getBlock());

    return followsAWriteOfItsBlock || llvm::any_of(operation.getOperands(), [this](mlir::Value operand) {
        return _blocksHoldingAWrite.contains(operand.getParentBlock());
    });
}

void DBLowering::recordWrite(mlir::Operation& operation) {
    if (!operation.hasTrait<mlir::OpTrait::WritesGraph>()) {
        return;
    }

    for (mlir::Operation* holder = &operation; holder; holder = holder->getParentOp()) {
        _blocksHoldingAWrite.insert(holder->getBlock());
    }
}

void DBLowering::lowerOverReachingRows(mlir::Operation& operation) {
    lowerWithConstantsLaidOut(operation, rowsInFlight(), [](mlir::Value) { return true; });
}

bool DBLowering::computesLazilyOverConstants(mlir::Operation& operation) {
    const bool constantThroughOperands = operation.hasTrait<mlir::OpTrait::ConstantThroughOperands>();
    if (!constantThroughOperands || operation.hasTrait<mlir::OpTrait::ReadsGraph>() || !runsWithoutRaising(&operation)) {
        return false;
    }

    return readsAKeptValueAlone(operation);
}

void DBLowering::lowerLazilyOverConstants(mlir::Operation& operation) {
    llvm::SmallVector<mlir::Value, 4> reads;
    collectValuesRead(&operation, reads);

    llvm::SmallVector<mlir::Value, 4> constants;
    for (const mlir::Value read : reads) {
        constants.push_back(mapValue(read));
    }

    nl::LazyFill fill = openLazyFill(constants, lastKeptFill(constants), operation.getNumResults());
    lowerInLazyFill(operation, fill);

    const mlir::Value row = fill.getBody().front().getArgument(0);

    llvm::SmallVector<mlir::Value, 2> values;
    for (const mlir::Value result : operation.getResults()) {
        values.push_back(rowAlignedChunk(mapValue(result), row));
    }

    closeLazyFill(fill, values);

    nl::LazySlot slot = fill.getSlot();
    for (const auto [result, kept] : llvm::zip_equal(operation.getResults(), slot.getValues())) {
        _valueMap[result] = kept;
    }
}

bool DBLowering::readsAKeptValueAlone(mlir::Operation& operation) {
    llvm::SmallVector<mlir::Value, 4> reads;
    collectValuesRead(&operation, reads);

    bool readsAKeptValue = false;
    for (const mlir::Value read : reads) {
        const mlir::Value chunk = _valueMap.lookup(read);
        if (!chunk || !yieldsConstantColumn(chunk, _constantColumns)) {
            return false;
        }

        readsAKeptValue = readsAKeptValue || isKeptValue(chunk);
    }

    return readsAKeptValue;
}

void DBLowering::lowerLazyConstant(mlir::db::LazyConstant lazy) {
    llvm::SmallVector<mlir::Value, 4> reads;
    collectValuesRead(lazy, reads);

    llvm::SmallVector<mlir::Value, 4> constants;
    for (const mlir::Value read : llvm::drop_begin(reads, lazy->getNumOperands())) {
        constants.push_back(mapValue(read));
    }

    mlir::Block& body = lazy.getBody().front();
    mlir::db::Yield yield = mlir::cast<mlir::db::Yield>(body.getTerminator());

    const mlir::Value rows = mapValue(lazy.getRows());
    setInsertionInto(ownerBlock(rows));
    nl::LazyFill fill = openLazyFill(constants, rows, 1);
    for (mlir::Operation& operation : body.without_terminator()) {
        lowerInLazyFill(operation, fill);
    }

    const mlir::Value row = fill.getBody().front().getArgument(0);
    closeLazyFill(fill, {rowAlignedChunk(mapValue(yield.getColumns().front()), row)});

    _valueMap[lazy.getResult()] = fill.getSlot().getValues().front();
}

void DBLowering::lowerInLazyFill(mlir::Operation& operation, nl::LazyFill fill) {
    mlir::Block* const body = &fill.getBody().front();
    const mlir::Value row = body->getArgument(0);

    mlir::Block* const previousInnermostRegionBody = _innermostRegionBody;
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _innermostRegionBody = body;
    _innermostCardinality = row;

    lowerWithConstantsLaidOut(operation, row, [](mlir::Value) { return true; });

    _innermostRegionBody = previousInnermostRegionBody;
    _innermostCardinality = previousInnermostCardinality;
}

mlir::Value DBLowering::laidOutConstant(mlir::Value chunk) {
    if (yieldsConstantColumn(chunk, _constantColumns)) {
        return chunk;
    }

    nl::BroadcastConstant layout = chunk.getDefiningOp<nl::BroadcastConstant>();
    const bool laysOutAConstant = layout && yieldsConstantColumn(layout.getValue(), _constantColumns);

    return laysOutAConstant ? layout.getValue() : mlir::Value();
}

bool DBLowering::isKeptValue(mlir::Value chunk) {
    return chunk.getDefiningOp<nl::LazySlot>() != nullptr;
}

nl::LazyFill DBLowering::lastKeptFill(llvm::ArrayRef<mlir::Value> chunks) {
    nl::LazyFill last;
    for (const mlir::Value chunk : chunks) {
        nl::LazySlot slot = chunk.getDefiningOp<nl::LazySlot>();
        nl::LazyFill fill = slot ? slot.getFill() : nl::LazyFill();

        if (fill && (!last || comesBefore(last, fill))) {
            last = fill;
        }
    }

    return last;
}

nl::LazyFill DBLowering::openLazyFill(llvm::ArrayRef<mlir::Value> constants, nl::LazyFill after, size_t resultCount) {
    _builder.setInsertionPointAfter(after);

    return openLazyFill(constants, after.getRows(), resultCount);
}

nl::LazyFill DBLowering::openLazyFill(llvm::ArrayRef<mlir::Value> constants, mlir::Value rows, size_t resultCount) {
    const mlir::Location loc = _builder.getUnknownLoc();
    mlir::MLIRContext* const context = _builder.getContext();

    // The values take the types of what the region yields, which closeLazyFill knows
    const nl::ChunkType rowType = nl::ChunkType::get(context, _builder.getIntegerType(64, false));
    const llvm::SmallVector<mlir::Type, 2> valueTypes(resultCount, rowType);

    const mlir::OpBuilder::InsertPoint fillPoint = _builder.saveInsertionPoint();

    _builder.setInsertionPointToStart(lazyRunBlock(constants));
    nl::LazySlot slot = _builder.create<nl::LazySlot>(loc, nl::LazyStateType::get(context), valueTypes);

    _builder.restoreInsertionPoint(fillPoint);
    nl::LazyFill fill = _builder.create<nl::LazyFill>(loc, slot.getState(), rows);

    mlir::Block* const body = &fill.getBody().emplaceBlock();
    body->addArgument(rowType, loc);

    _builder.setInsertionPointToEnd(body);
    mlir::Operation* const placeholderYield = _builder.create<nl::LazyYield>(loc, mlir::ValueRange {});
    _builder.setInsertionPoint(placeholderYield);

    return fill;
}

void DBLowering::closeLazyFill(nl::LazyFill fill, llvm::ArrayRef<mlir::Value> values) {
    mlir::Operation* const placeholderYield = fill.getBody().front().getTerminator();

    _builder.setInsertionPoint(placeholderYield);
    _builder.create<nl::LazyYield>(_builder.getUnknownLoc(), values);
    eraseOp(placeholderYield);

    nl::LazySlot slot = fill.getSlot();
    for (auto [kept, value] : llvm::zip_equal(slot.getValues(), values)) {
        kept.setType(value.getType());
    }
}

mlir::Block* DBLowering::lazyRunBlock(llvm::ArrayRef<mlir::Value> constants) {
    mlir::Block* runBlock = _entryBlock;

    for (const mlir::Value constant : constants) {
        runBlock = deeperOfBlocks(runBlock, ownerBlock(constant));
    }

    mlir::Block* const constantBlock = _constantComputationBlock ? _constantComputationBlock : _entryBlock;

    return enclosesBlock(runBlock, constantBlock) ? constantBlock : runBlock;
}

void DBLowering::eraseUnreadLayouts(mlir::func::FuncOp nlFunction) {
    llvm::SetVector<mlir::Operation*> unread;
    nlFunction.walk([&unread](nl::BroadcastConstant layout) {
        if (layout.getResult().use_empty()) {
            unread.insert(layout.getOperation());
        }
    });

    eraseOps(unread);
}

void DBLowering::lowerOnceOverConstants(mlir::Operation& operation) {
    const mlir::Value previousInnermostCardinality = _innermostCardinality;
    _innermostCardinality = {};

    lowerWithConstantsLaidOut(operation, mlir::Value(), [this](mlir::Value chunk) {
        return isConstantReadAsRows(chunk);
    });

    _innermostCardinality = previousInnermostCardinality;

    for (const mlir::Value result : operation.getResults()) {
        const mlir::Value row = mapValue(result);
        if (yieldsConstantColumn(row, _constantColumns)) {
            if (mlir::Operation* const definition = row.getDefiningOp()) {
                moveAheadOfLoops(definition);
            }

            continue;
        }

        const mlir::Value constant = rowAsConstant(row);
        _valueMap[result] = constant;

        moveAheadOfLoops(constant.getDefiningOp());
    }
}

mlir::Value DBLowering::rowAsConstant(mlir::Value row) {
    _builder.setInsertionPointAfterValue(row);

    return _builder.create<nl::RowConstant>(_builder.getUnknownLoc(), row).getResult();
}

void DBLowering::moveAheadOfLoops(mlir::Operation* computation) {
    mlir::Block* const block = computation->getBlock();

    const auto loopIt = llvm::find_if(*block, [](mlir::Operation& op) { return mlir::isa<nl::For>(op); });
    const bool followsALoop = loopIt != block->end() && loopIt->isBeforeInBlock(computation);
    if (!followsALoop) {
        return;
    }

    mlir::Operation* const firstLoop = &*loopIt;

    llvm::SmallVector<mlir::Operation*> cone;
    llvm::DenseSet<mlir::Operation*> visited;
    llvm::SmallVector<mlir::Operation*> worklist {computation};

    while (!worklist.empty()) {
        mlir::Operation* const op = worklist.pop_back_val();
        if (!visited.insert(op).second) {
            continue;
        }

        cone.push_back(op);

        op->walk([&](mlir::Operation* nested) {
            for (const mlir::Value operand : nested->getOperands()) {
                mlir::Operation* const definingOp = operand.getDefiningOp();
                const bool definedPastTheLoop = definingOp
                                             && definingOp->getBlock() == block
                                             && firstLoop->isBeforeInBlock(definingOp);
                if (definedPastTheLoop) {
                    worklist.push_back(definingOp);
                }
            }
        });
    }

    llvm::sort(cone, [](mlir::Operation* lhs, mlir::Operation* rhs) { return lhs->isBeforeInBlock(rhs); });

    for (mlir::Operation* const op : cone) {
        op->moveBefore(firstLoop);
    }
}

void DBLowering::lowerBoundValuesAhead(mlir::func::FuncOp dbFunction) {
    dbFunction.walk([this](mlir::Operation* op) {
        llvm::SmallVector<mlir::Value, 3> boundValues;
        if (mlir::db::Limit limit = mlir::dyn_cast<mlir::db::Limit>(op)) {
            boundValues.push_back(limit.getBoundCount());
        } else if (mlir::db::Skip skip = mlir::dyn_cast<mlir::db::Skip>(op)) {
            boundValues.push_back(skip.getBoundCount());
        } else if (mlir::db::VectorSearch search = mlir::dyn_cast<mlir::db::VectorSearch>(op)) {
            boundValues.append({search.getBoundIndexName(), search.getBoundK(), search.getBoundQueryVector()});
        }

        for (const mlir::Value bound : boundValues) {
            if (bound && readsNoRow(bound)) {
                lowerValueAhead(bound);
            }
        }
    });
}

void DBLowering::lowerValueAhead(mlir::Value bound) {
    llvm::SmallVector<mlir::Operation*> ahead;
    llvm::SmallVector<std::pair<mlir::Operation*, bool>, 8> worklist;
    llvm::SmallPtrSet<mlir::Operation*, 8> visited;
    llvm::SmallVector<mlir::Value> reads;

    const auto pushDefinition = [this, &worklist, &visited](mlir::Value value) {
        mlir::Operation* const definingOp = value.getDefiningOp();
        if (definingOp && !_valueMap.contains(value) && visited.insert(definingOp).second) {
            worklist.emplace_back(definingOp, false);
        }
    };

    pushDefinition(bound);

    while (!worklist.empty()) {
        const auto [op, operandsPushed] = worklist.back();
        if (operandsPushed) {
            ahead.push_back(op);
            worklist.pop_back();
            continue;
        }

        worklist.back().second = true;

        reads.clear();
        collectValuesRead(op, reads);
        for (const mlir::Value read : reads) {
            pushDefinition(read);
        }
    }

    for (mlir::Operation* const op : ahead) {
        if (op->hasTrait<mlir::OpTrait::ConstantThroughOperands>()) {
            lowerOnceOverConstants(*op);
        } else {
            lowerOperation(*op);
        }

        _loweredAhead.insert(op);
    }
}

void DBLowering::followCardinalityThrough(mlir::ValueRange inputChunks, mlir::ValueRange resultChunks) {
    if (!_innermostCardinality) {
        return;
    }

    // Any chunk of the driver's relation stands for it: a cut trimmed down to a column other
    // than the driver itself still narrows the relation the driver counts.
    for (size_t chunkIndex = 0; chunkIndex < inputChunks.size(); chunkIndex++) {
        if (!rowAlignedWith(inputChunks[chunkIndex], _innermostCardinality)) {
            continue;
        }

        _innermostCardinality = resultChunks[chunkIndex];
        return;
    }
}

void DBLowering::rowAlignFactorChunks(llvm::SmallVectorImpl<mlir::Value>& chunks) {
    mlir::Value cardinality;
    for (const mlir::Value chunk : chunks) {
        if (!yieldsConstantColumn(chunk, _constantColumns)) {
            cardinality = chunk;
            break;
        }
    }

    for (mlir::Value& chunk : chunks) {
        chunk = rowAlignedChunk(chunk, cardinality);
    }
}

// A buffer holds rows, and a constant holds one value standing for every row of the step
// instead, so what an accumulator would append is a column with no rows in it. The
// constants are laid out first: over the relation driving the step, or - where none drives
// it - over the single row the projection is.
void DBLowering::rowAlignBufferedChunks(llvm::MutableArrayRef<mlir::Value> chunks) {
    const mlir::Value cardinality = cardinalityDriver(chunks);

    for (mlir::Value& chunk : chunks) {
        chunk = rowAlignedChunk(chunk, cardinality);
    }
}

void DBLowering::rowAlignCutChunks(llvm::SmallVectorImpl<mlir::Value>& chunks) {
    const mlir::Value rows = rowsInFlight();

    for (mlir::Value& chunk : chunks) {
        chunk = rowAlignedChunk(chunk, rows);
    }
}

mlir::Value DBLowering::cardinalityDriver(llvm::ArrayRef<mlir::Value> chunks) {
    for (const mlir::Value chunk : chunks) {
        if (!yieldsConstantColumn(chunk, _constantColumns)) {
            return chunk;
        }
    }

    return rowsInFlight();
}

mlir::Value DBLowering::rowAlignedChunk(mlir::Value chunk, mlir::Value cardinality) {
    // A chunk that carries rows is its own alignment
    if (!yieldsConstantColumn(chunk, _constantColumns)) {
        return chunk;
    }

    const auto chunkType = mlir::cast<nl::ChunkType>(chunk.getType());
    mlir::Type valueElement = chunkType.getElementType();
    const auto nullable = mlir::dyn_cast<storage::NullableType>(valueElement);
    if (nullable) {
        valueElement = nullable.getValueType();
    }

    // The rows are laid out as a nullable value chunk - present in every row - which is
    // what every fold, key serialization and reduction reads a value column as. A list or
    // a map literal is laid out as the plain container chunk an nl.collect drain emits
    // instead, since no row of a literal is absent; one a function answered may be null.
    // A node, an edge, their label sets or types, a path, a walk or a mask rides the plain
    // chunk every op takes it in, and an edge type a CASE left null keeps its null.
    mlir::MLIRContext* const context = _builder.getContext();
    const bool isContainer = llvm::isa<storage::ListType, storage::MapType, storage::RecordType>(valueElement);
    const bool staysPlain = !nullable && (isContainer || isReadAsRows(valueElement));
    const mlir::Type resultElement = staysPlain ? valueElement : nullableElementType(valueElement);
    const nl::ChunkType resultType = nl::ChunkType::get(context, resultElement);

    // With no relation driving the projection the value is laid out over the single row
    // that projection is, behind the constants and handles hoisted so far: a layout read
    // from a loop nested under it must not sit below that nest.
    mlir::Operation* const definition = chunk.getDefiningOp();

    if (cardinality) {
        setInsertionInto(ownerBlock(cardinality));
    } else if (!definition || definition->getBlock() == _entryBlock) {
        setInsertionBelowHoisted(definition);
    } else {
        _builder.setInsertionPointAfter(definition);
    }

    nl::BroadcastConstant broadcast = _builder.create<nl::BroadcastConstant>(_builder.getUnknownLoc(), resultType, chunk, cardinality);

    return broadcast.getResult();
}
