#include "DBPasses.h"

#include <stddef.h>

#include "mlir/IR/Builders.h"
#include "mlir/IR/IRMapping.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/PatternMatch.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "IRConstantColumn.h"
#include "DBCarriedColumns.h"
#include "DBFilterUtils.h"
#include "DBOps.h"
#include "DBPassWorklist.h"
#include "DBRowCone.h"

namespace mlir::db {

#define GEN_PASS_DEF_FUSEDEPENDENTJOINCONDITION
#include "DBPasses.h.inc"

namespace {

struct ConditionMatch {
    DependentJoin _join;
    FilterOp _filter;
    MaskCone _cone;
};

bool computesFromTheRowWithoutRaising(Operation* op) {
    return computesFromTheRow(op) && !raisesOnSomeRows(op);
}

// The first filter over the pairs of @param join, where the ops between the two only compute
// from a pair, raising on none, and nothing but the filter and those ops reads the pairs
FilterOp filterOverThePairs(DependentJoin join) {
    Block* const block = join->getBlock();
    llvm::SmallPtrSet<Operation*, 16> readers {join.getOperation()};
    llvm::SmallVector<Value> reads;
    FilterOp filter;

    for (Operation* op = join->getNextNode(); op && !filter; op = op->getNextNode()) {
        reads.clear();
        ::db::collectValuesRead(op, reads);

        const bool readsThePairs = llvm::any_of(reads, [&readers](Value read) {
            Operation* const definition = read.getDefiningOp();
            return definition && readers.contains(definition);
        });

        if (!readsThePairs) {
            continue;
        } else if (FilterOp found = dyn_cast<FilterOp>(op)) {
            filter = found;
        } else if (computesFromTheRowWithoutRaising(op)) {
            readers.insert(op);
        } else {
            return FilterOp();
        }
    }

    if (!filter) {
        return FilterOp();
    }

    for (const Value column : filter->getOperands()) {
        Operation* const definition = column.getDefiningOp();
        const bool holdsThePairs = definition && readers.contains(definition);
        if (!holdsThePairs && !::db::isRunInvariant(column)) {
            return FilterOp();
        }
    }

    for (Operation* const reader : readers) {
        for (Operation* const user : reader->getUsers()) {
            Operation* const userInTheBlock = block->findAncestorOpInBlock(*user);
            if (userInTheBlock != filter.getOperation() && !readers.contains(userInTheBlock)) {
                return FilterOp();
            }
        }
    }

    return filter;
}

bool matchCondition(DependentJoin join, ConditionMatch& match) {
    FilterOp filter = filterOverThePairs(join);
    if (!filter) {
        return false;
    }

    const Value mask = filter.getMask();
    collectRowCone(mask, join->getBlock(), match._cone);

    Operation* const joinOp = join.getOperation();
    const bool readsThePairsAlone = llvm::all_of(match._cone._inputs, [joinOp](Value input) {
        return input.getDefiningOp() == joinOp || ::db::isRunInvariant(input);
    });
    if (!readsThePairsAlone) {
        return false;
    }

    match._join = join;
    match._filter = filter;

    return true;
}

// The argument of the condition of @param join holding @param column of the row, which joins
// the condition columns where the condition does not read it yet
Value conditionArgumentOf(DependentJoin join, Value column) {
    Block& body = join.getCondition().front();
    const size_t factorCount = join.getFactorResults().size();
    const OperandRange conditionColumns = join.getConditionColumns();

    const size_t position = static_cast<size_t>(llvm::find(conditionColumns, column) - conditionColumns.begin());
    if (position < conditionColumns.size()) {
        return body.getArgument(static_cast<unsigned>(factorCount + position));
    }

    join.getConditionColumnsMutable().append(column);

    return body.addArgument(column.getType(), join.getLoc());
}

// The value the condition of @param join reads @param pairColumn, a result of the join, as: an
// argument holding the factor's column, or the row's key or carried column
Value conditionValueOf(DependentJoin join, OpResult pairColumn) {
    const size_t resultNumber = pairColumn.getResultNumber();
    const size_t keyCount = join.getKeys().size();
    const size_t factorCount = join.getFactorResults().size();

    if (resultNumber < keyCount) {
        return conditionArgumentOf(join, join.getKeys()[resultNumber]);
    } else if (resultNumber < keyCount + factorCount) {
        return join.getCondition().front().getArgument(static_cast<unsigned>(resultNumber - keyCount));
    }

    return conditionArgumentOf(join, join.getColumnsToCarry()[resultNumber - keyCount - factorCount]);
}

void trimUnreadCarriedColumns(DependentJoin join, mlir::RewriterBase& rewriter) {
    const ResultRange carriedResults = join.getCarriedResults();

    llvm::SmallVector<size_t, 8> kept;
    for (size_t carriedIndex = 0; carriedIndex < carriedResults.size(); carriedIndex++) {
        if (!carriedResults[carriedIndex].use_empty()) {
            kept.push_back(carriedIndex);
        }
    }

    if (kept.size() == carriedResults.size()) {
        return;
    }

    CarrySet carrySet;
    join.getCarrySet(carrySet);
    trimCarrySet(join, carrySet, kept, rewriter);
    rewriter.eraseOp(join);
}

void fuseCondition(ConditionMatch& match, mlir::RewriterBase& rewriter) {
    DependentJoin join = match._join;
    FilterOp filter = match._filter;
    const Location loc = filter.getLoc();
    Region& condition = join.getCondition();

    if (condition.empty()) {
        llvm::SmallVector<Type, 8> factorTypes;
        for (const Value result : join.getFactorResults()) {
            factorTypes.push_back(result.getType());
        }

        const llvm::SmallVector<Location, 8> locations(factorTypes.size(), loc);
        rewriter.createBlock(&condition, {}, factorTypes, locations);
    }

    Block& body = condition.front();
    Yield yield = join.getConditionYield();

    IRMapping mapping;
    for (const Value input : match._cone._inputs) {
        if (input.getDefiningOp() == join.getOperation()) {
            mapping.map(input, conditionValueOf(join, cast<OpResult>(input)));
        }
    }

    if (yield) {
        rewriter.setInsertionPoint(yield);
    } else {
        rewriter.setInsertionPointToEnd(&body);
    }

    for (Operation* const op : match._cone._ops) {
        rewriter.insert(op->clone(mapping));
    }

    const Value test = mapping.lookupOrDefault(filter.getMask());
    if (yield) {
        const Value both = conjoin({yield.getColumns().front(), test}, loc, rewriter);
        rewriter.modifyOpInPlace(yield, [&yield, both] { yield.getColumnsMutable().assign(both); });
    } else {
        rewriter.create<Yield>(loc, ValueRange {test});
    }

    bypassFilter(filter);
    rewriter.eraseOp(filter);

    for (Operation* const op : llvm::reverse(match._cone._ops)) {
        if (op->use_empty()) {
            rewriter.eraseOp(op);
        }
    }

    trimUnreadCarriedColumns(join, rewriter);
}

}

struct FuseDependentJoinCondition : public impl::FuseDependentJoinConditionBase<FuseDependentJoinCondition> {
    void runOnOperation() override {
        runWorklist<DependentJoin>(getOperation(), [](Operation* op, mlir::RewriterBase& rewriter) {
            ConditionMatch match;
            if (!matchCondition(cast<DependentJoin>(op), match)) {
                return false;
            }

            fuseCondition(match, rewriter);
            return true;
        });
    }
};

}
