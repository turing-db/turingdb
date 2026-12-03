#include "DBRowCone.h"

#include "mlir/Transforms/RegionUtils.h"

#include "DBOps.h"
#include "IRConstantColumn.h"

using namespace mlir;
using namespace mlir::db;

namespace {

// One suspended read loop of the cone walk: the op whose reads are being visited, and how
// many of them are done. An op with a body also reads what the body reads from above it.
struct ConeFrame {
    Operation* _op {nullptr};
    unsigned _nextRead {0};
    llvm::SmallVector<Value, 0> _bodyOpReads;
};

void pushConeFrame(Operation* op, llvm::SmallVectorImpl<ConeFrame>& stack) {
    ConeFrame& frame = stack.emplace_back();
    frame._op = op;

    if (op->getNumRegions() != 0) {
        collectValuesRead(op, frame._bodyOpReads);
    }
}

bool isRowComputation(Operation* op) {
    const bool computesAValue = op->hasTrait<OpTrait::ConstantLike>()
                                || op->hasTrait<OpTrait::ConstantThroughOperands>();

    return computesAValue || computesPerRow(op) || isa<Range, MakeList, MakeMap, ListSlice>(op);
}

}

bool mlir::db::raisesOnSomeRows(Operation* op) {
    return !::db::runsWithoutRaising(op);
}

bool mlir::db::isRowWiseOp(Operation* op) {
    if (BroadcastConstant broadcast = dyn_cast<BroadcastConstant>(op)) {
        return static_cast<bool>(broadcast.getDriver());
    }

    return isa<EqOp, NeqOp, GtOp, LtOp, GteOp, LteOp,
               StartsWithOp, EndsWithOp, ContainsOp, InOp,
               AndOp, OrOp, XorOp, NotOp, IsNullOp, IsNotNullOp,
               AddOp, SubOp, MulOp, DivOp, ModOp, PowOp, ConcatOp, Negate, UnaryPlus,
               ConstantOp,
               GetNodeProperties, GetEdgeProperties, ElementID, EntityIDOf,
               GetNodeLabelSet, CheckLabelConstraint, CheckEdgeTypeConstraint,
               Labels, EdgeType, ToInteger, ToFloat, ToBoolean,
               CosineSimilarity, EuclideanDistance>(op);
}

bool mlir::db::computesPerRow(Operation* op) {
    return isRowWiseOp(op) || isa<ListIndex, ContainerIndex, ToNullable, GetEdgeTypes, ExpandPath, Head, Last>(op);
}

bool mlir::db::computesFromTheRow(Operation* op) {
    if (!isRowComputation(op)) {
        return false;
    } else if (op->getNumRegions() == 0) {
        return true;
    }

    const WalkResult walked = op->walk([](Operation* nested) {
        const bool computesInTheBody = nested->hasTrait<OpTrait::IsTerminator>() || isRowComputation(nested);
        return computesInTheBody ? WalkResult::advance() : WalkResult::interrupt();
    });

    return !walked.wasInterrupted();
}

void mlir::db::collectValuesRead(Operation* op, llvm::SmallVectorImpl<Value>& values) {
    llvm::append_range(values, op->getOperands());

    if (op->getNumRegions() != 0) {
        llvm::SetVector<Value> readFromAbove;
        mlir::getUsedValuesDefinedAbove(op->getRegions(), readFromAbove);
        llvm::append_range(values, readFromAbove);
    }
}

void mlir::db::collectRowCone(llvm::ArrayRef<Value> roots, Block* block, MaskCone& cone) {
    const auto computedInTheBlock = [block](Operation* op) {
        return op->getBlock() == block && computesFromTheRow(op) && !raisesOnSomeRows(op);
    };

    llvm::SmallPtrSet<Operation*, 8> visited;
    for (const Value root : roots) {
        collectConePostOrder(root, computedInTheBlock, visited, cone);
    }
}

void mlir::db::collectConePostOrder(Value mask,
                                    llvm::function_ref<bool(Operation*)> joinsTheCone,
                                    llvm::SmallPtrSet<Operation*, 8>& visited,
                                    MaskCone& cone) {
    Operation* const maskDef = mask.getDefiningOp();

    if (!maskDef || !joinsTheCone(maskDef)) {
        cone._inputs.insert(mask);
        return;
    }

    // A caller walking several conjuncts into one cone shares the set across the
    // calls, so a root already collected by an earlier conjunct is dropped here.
    if (!visited.insert(maskDef).second) {
        return;
    }

    llvm::SmallVector<ConeFrame> stack;
    pushConeFrame(maskDef, stack);
    while (!stack.empty()) {
        ConeFrame& frame = stack.back();
        const ValueRange reads = frame._op->getNumRegions() == 0 ? ValueRange(frame._op->getOperands())
                                                                 : ValueRange(frame._bodyOpReads);

        if (frame._nextRead == reads.size()) {
            cone._ops.push_back(frame._op);
            stack.pop_back();
            continue;
        }

        const Value operand = reads[frame._nextRead];
        frame._nextRead++;

        Operation* const operandDef = operand.getDefiningOp();
        if (!operandDef || !joinsTheCone(operandDef)) {
            cone._inputs.insert(operand);
            continue;
        }

        // A second path can only reach an op through a value that something else
        // also reads, so a singly-used result needs no membership check. An OR
        // chain is singly-used throughout and never touches the set at all.
        const bool reachableOnce = operandDef->getNumResults() == 1 && operand.hasOneUse();
        if (reachableOnce || visited.insert(operandDef).second) {
            pushConeFrame(operandDef, stack);
        }
    }
}
