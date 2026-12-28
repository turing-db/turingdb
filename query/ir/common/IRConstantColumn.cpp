#include "IRConstantColumn.h"

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/Value.h"
#include "mlir/Interfaces/SideEffectInterfaces.h"
#include "llvm/ADT/SetVector.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

#include "IRRaiseEffect.h"

using namespace db;

namespace {

using ConstantLeaf = bool (*)(mlir::Value value);
using ConstantThrough = bool (*)(mlir::Operation* operation);

bool isKnownBeforeTheRun(mlir::Value value) {
    mlir::Operation* const definingOp = value.getDefiningOp();

    return isFunctionArgument(value) || (definingOp && definingOp->hasTrait<mlir::OpTrait::ConstantLike>());
}

bool holdsOneValueForEveryRow(mlir::Value value) {
    mlir::Operation* const definingOp = value.getDefiningOp();

    return isKnownBeforeTheRun(value) || (definingOp && definingOp->hasTrait<mlir::OpTrait::ConstantResult>());
}

bool computesThroughOperands(mlir::Operation* operation) {
    return operation->hasTrait<mlir::OpTrait::ConstantThroughOperands>();
}

bool computesConstantsThroughOperands(mlir::Operation* operation) {
    const bool computesWhereItStands = operation->hasTrait<mlir::OpTrait::RunsWhereItStands>() || runsWithoutRaising(operation);
    return computesThroughOperands(operation) && computesWhereItStands;
}

bool isConstantColumn(mlir::Value root,
                      ConstantLeaf isConstantLeaf,
                      ConstantThrough isConstantThrough,
                      llvm::DenseMap<mlir::Value, bool>& classified) {
    llvm::SmallVector<mlir::Value> worklist {root};
    llvm::SmallVector<mlir::Value> reads;
    llvm::SmallVector<mlir::Value> pendingOperands;

    while (!worklist.empty()) {
        const mlir::Value value = worklist.back();
        if (classified.contains(value)) {
            worklist.pop_back();
            continue;
        }

        mlir::Operation* const definingOp = value.getDefiningOp();
        const bool isConstantLike = isConstantLeaf(value);
        const bool constantThroughOperands = definingOp && isConstantThrough(definingOp);
        const bool dependsOnOperands = !isConstantLike && constantThroughOperands;

        if (!dependsOnOperands) {
            classified[value] = isConstantLike;
            worklist.pop_back();
            continue;
        }

        reads.clear();
        collectValuesRead(definingOp, reads);

        pendingOperands.clear();
        bool readsANonConstant = false;
        for (const mlir::Value operand : reads) {
            const auto classifiedIt = classified.find(operand);
            if (classifiedIt == classified.end()) {
                pendingOperands.push_back(operand);
            } else if (!classifiedIt->second) {
                readsANonConstant = true;
                break;
            }
        }

        if (readsANonConstant) {
            classified[value] = false;
            worklist.pop_back();
        } else if (pendingOperands.empty()) {
            classified[value] = true;
            worklist.pop_back();
        } else {
            worklist.append(pendingOperands);
        }
    }

    return classified.at(root);
}

}

void db::collectValuesRead(mlir::Operation* operation, llvm::SmallVectorImpl<mlir::Value>& values) {
    values.append(operation->operand_begin(), operation->operand_end());

    if (operation->getNumRegions() == 0) {
        return;
    }

    llvm::SmallPtrSet<mlir::Region*, 4> innerRegions;
    operation->walk([&innerRegions](mlir::Operation* nested) {
        for (mlir::Region& region : nested->getRegions()) {
            innerRegions.insert(&region);
        }
    });

    llvm::SmallSetVector<mlir::Value, 4> readFromAbove;
    operation->walk([operation, &innerRegions, &readFromAbove](mlir::Operation* nested) {
        if (nested == operation) {
            return;
        }

        for (mlir::Value operand : nested->getOperands()) {
            if (!innerRegions.contains(operand.getParentRegion())) {
                readFromAbove.insert(operand);
            }
        }
    });

    values.append(readFromAbove.begin(), readFromAbove.end());
}

bool db::isFunctionArgument(mlir::Value value) {
    const mlir::BlockArgument argument = mlir::dyn_cast<mlir::BlockArgument>(value);
    return argument && mlir::isa_and_present<mlir::func::FuncOp>(argument.getOwner()->getParentOp());
}

bool db::yieldsConstantColumn(mlir::Value value) {
    llvm::DenseMap<mlir::Value, bool> classified;
    return isConstantColumn(value, holdsOneValueForEveryRow, computesConstantsThroughOperands, classified);
}

bool db::yieldsConstantColumn(mlir::Value value, llvm::DenseMap<mlir::Value, bool>& classified) {
    return isConstantColumn(value, holdsOneValueForEveryRow, computesConstantsThroughOperands, classified);
}

bool db::isRunInvariant(mlir::Value value) {
    llvm::DenseMap<mlir::Value, bool> classified;
    return isConstantColumn(value, isKnownBeforeTheRun, computesConstantsThroughOperands, classified);
}

bool db::isRunInvariant(mlir::Value value, llvm::DenseMap<mlir::Value, bool>& classified) {
    return isConstantColumn(value, isKnownBeforeTheRun, computesConstantsThroughOperands, classified);
}

bool db::readsNoRow(mlir::Value value) {
    llvm::DenseMap<mlir::Value, bool> classified;
    return isConstantColumn(value, isKnownBeforeTheRun, computesThroughOperands, classified);
}

void db::forgetErasedValues(mlir::Operation* operation, llvm::DenseMap<mlir::Value, bool>& classified) {
    operation->walk([&classified](mlir::Operation* nested) {
        for (const mlir::Value result : nested->getResults()) {
            classified.erase(result);
        }

        for (mlir::Region& region : nested->getRegions()) {
            for (mlir::Block& block : region) {
                for (const mlir::Value argument : block.getArguments()) {
                    classified.erase(argument);
                }
            }
        }
    });
}

bool db::runsWithoutRaising(mlir::Operation* operation) {
    const mlir::WalkResult walked = operation->walk([](mlir::Operation* nested) {
        return runsWithoutRaisingItself(nested) ? mlir::WalkResult::advance() : mlir::WalkResult::interrupt();
    });

    return !walked.wasInterrupted();
}
