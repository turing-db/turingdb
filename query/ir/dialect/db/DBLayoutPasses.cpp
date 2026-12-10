#include "DBPasses.h"

#include <stddef.h>

#include "mlir/IR/Builders.h"
#include "mlir/IR/IRMapping.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/PatternMatch.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "IRConstantColumn.h"
#include "DBOps.h"
#include "DBCarriedColumns.h"
#include "DBPassUtils.h"
#include "DBPassWorklist.h"

namespace mlir::db {

#define GEN_PASS_DEF_FOLDCONSTANTLAYOUTS
#include "DBPasses.h.inc"

namespace {

// What every row of a column holds, as the ops and regions carrying it row for row took it in:
// the constant a layout lays out (_laidOut), a constant taken in as it is (neither), or values of
// its own (_holdsRows)
struct HeldValue {
    Value _laidOut;
    bool _holdsRows {true};
};

// What the pass has learnt of the columns it read. A rewrite replaces a column by one holding the
// same values, so an answer holds until its value is erased.
struct ColumnFacts {
    llvm::DenseMap<Value, bool> _constantColumns;
    llvm::DenseMap<Value, HeldValue> _heldValues;
};

struct HeldColumn {
    Value _column;
    HeldValue _held;
};

// The constant @param column lays out over rows, null where the column holds rows of its own
Value laidOutConstant(Value column, ColumnFacts& facts) {
    BroadcastConstant layout = column ? column.getDefiningOp<BroadcastConstant>() : BroadcastConstant();
    const bool laysOutAConstant = layout && ::db::yieldsConstantColumn(layout.getValue(), facts._constantColumns);

    return laysOutAConstant ? layout.getValue() : Value();
}

HeldValue heldValueOf(Value column, ColumnFacts& facts) {
    llvm::SmallVector<Value, 8> chain;
    HeldValue held;

    Value current = column;
    while (current) {
        const auto known = facts._heldValues.find(current);
        if (known != facts._heldValues.end()) {
            held = known->second;
            break;
        }

        chain.push_back(current);

        const OpResult result = dyn_cast<OpResult>(current);
        ColumnCarrierOpInterface carrier = result ? dyn_cast<ColumnCarrierOpInterface>(result.getOwner()) : nullptr;

        if (::db::yieldsConstantColumn(current, facts._constantColumns)) {
            held._holdsRows = false;
            break;
        } else if (current.getDefiningOp<BroadcastConstant>()) {
            held._laidOut = laidOutConstant(current, facts);
            held._holdsRows = !held._laidOut;
            break;
        } else if (const BlockArgument argument = dyn_cast<BlockArgument>(current)) {
            current = carriedColumnOf(argument);
        } else {
            current = carrier ? carrier.getRowSource(result) : Value();
        }
    }

    for (const Value value : chain) {
        facts._heldValues[value] = held;
    }

    return held;
}

void forgetErasedColumns(Operation* op, ColumnFacts& facts) {
    ::db::forgetErasedValues(op, facts._constantColumns);

    op->walk([&facts](Operation* nested) {
        for (const Value result : nested->getResults()) {
            facts._heldValues.erase(result);
        }

        for (Region& region : nested->getRegions()) {
            for (Block& block : region) {
                for (const BlockArgument argument : block.getArguments()) {
                    facts._heldValues.erase(argument);
                }
            }
        }
    });
}

// A db.row_constant reads an argument of a body run once per row as a constant already
bool readsTheValues(OpOperand& use) {
    return !readsTheRowsAlone(use) && !isa<RowConstant>(use.getOwner());
}

// Has what reads the values of @param held, a column holding @param constant in every row,
// read that constant laid out over @param rows, a column of the same rows. A constant a factor
// keeps for its rows stands inside the product, out of reach of the product's results.
bool layOutOverRows(Value held, Value constant, Value rows, RewriterBase& rewriter) {
    const bool readsTheHeldValues = llvm::any_of(held.getUses(), readsTheValues);
    const bool reachesTheRows = constant.getParentRegion()->isAncestor(rows.getParentRegion());
    if (!readsTheHeldValues || !reachesTheRows) {
        return false;
    }

    rewriter.setInsertionPointAfterValue(rows);
    BroadcastConstant layout = rewriter.create<BroadcastConstant>(held.getLoc(), constant, rows);

    rewriter.replaceUsesWithIf(held, layout.getResult(), readsTheValues);

    return true;
}

// Lays each column of @param columns holding a laid-out constant out over one that holds rows,
// where one does: a column holding a constant alone stays the one carrying the rows
bool layOutHeldConstants(llvm::ArrayRef<HeldColumn> columns, RewriterBase& rewriter) {
    const auto holdsRows = [](const HeldColumn& column) { return column._held._holdsRows; };
    const HeldColumn* const rows = llvm::find_if(columns, holdsRows);
    if (rows == columns.end()) {
        return false;
    }

    bool rewritten = false;
    for (const HeldColumn& column : columns) {
        if (column._held._laidOut) {
            rewritten = layOutOverRows(column._column, column._held._laidOut, rows->_column, rewriter) || rewritten;
        }
    }

    return rewritten;
}

bool layOutCarriedConstants(ColumnCarrierOpInterface carrier, RewriterBase& rewriter, ColumnFacts& facts) {
    Operation* const op = carrier.getOperation();
    if (isa<BroadcastConstant>(op)) {
        return false;
    }

    llvm::SmallVector<HeldColumn, 8> results;
    for (const OpResult result : op->getResults()) {
        results.push_back(HeldColumn {result, heldValueOf(result, facts)});
    }

    bool rewritten = layOutHeldConstants(results, rewriter);

    for (Region& region : op->getRegions()) {
        if (region.empty()) {
            continue;
        }

        llvm::SmallVector<HeldColumn, 8> arguments;
        for (const BlockArgument argument : region.getArguments()) {
            arguments.push_back(HeldColumn {argument, heldValueOf(argument, facts)});
        }

        rewritten = layOutHeldConstants(arguments, rewriter) || rewritten;
    }

    return rewritten;
}

// An op over constants laid out over one relation computes, for every row, the value it would
// compute over the constants alone: it computes that value once, laid out over the relation
bool computeOverTheConstants(Operation* op, RewriterBase& rewriter, ColumnFacts& facts) {
    const bool computesOneValue = op->hasTrait<OpTrait::ConstantThroughOperands>()
                               && op->getNumResults() == 1
                               && ::db::runsWithoutRaising(op);
    if (!computesOneValue) {
        return false;
    }

    llvm::SmallVector<Value, 4> reads;
    ::db::collectValuesRead(op, reads);

    IRMapping constants;
    BroadcastConstant firstLayout;

    for (const Value read : reads) {
        if (::db::yieldsConstantColumn(read, facts._constantColumns)) {
            continue;
        }

        const Value constant = laidOutConstant(read, facts);
        if (!constant) {
            return false;
        }

        BroadcastConstant layout = read.getDefiningOp<BroadcastConstant>();
        if (firstLayout && layout.getDriver() != firstLayout.getDriver()) {
            return false;
        }

        constants.map(read, constant);
        firstLayout = firstLayout ? firstLayout : layout;
    }

    if (!firstLayout) {
        return false;
    }

    rewriter.setInsertionPoint(op);
    Operation* const computed = rewriter.clone(*op, constants);
    BroadcastConstant layout = rewriter.create<BroadcastConstant>(op->getLoc(), computed->getResult(0), firstLayout.getDriver());

    forgetErasedColumns(op, facts);
    rewriter.replaceOp(op, layout.getResult());

    return true;
}

bool isCandidate(Operation* op) {
    return isa<ColumnCarrierOpInterface>(op) || op->hasTrait<OpTrait::ConstantThroughOperands>();
}

bool foldConstantLayouts(Operation* op, RewriterBase& rewriter, ColumnFacts& facts) {
    if (ColumnCarrierOpInterface carrier = dyn_cast<ColumnCarrierOpInterface>(op)) {
        return layOutCarriedConstants(carrier, rewriter, facts);
    }

    return computeOverTheConstants(op, rewriter, facts);
}

}

struct FoldConstantLayouts : public impl::FoldConstantLayoutsBase<FoldConstantLayouts> {
    void runOnOperation() override {
        ColumnFacts facts;

        runPredicateWorklist(getOperation(), isCandidate, [&facts](Operation* op, RewriterBase& rewriter) {
            return foldConstantLayouts(op, rewriter, facts);
        });
    }
};

}
