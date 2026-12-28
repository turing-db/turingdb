#pragma once

#include "mlir/IR/OpDefinition.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"

namespace mlir {
class Operation;
class Value;
}

namespace mlir::OpTrait {

// An op such that const arguments => const results, as long as it cannot raise: one that
// may is computed in the first step a row reaches it, and no row need reach it
template <typename ConcreteType>
class ConstantThroughOperands
    : public TraitBase<ConcreteType, ConstantThroughOperands> {};

// An op that runs where it stands: lowering placed it in the step whose rows read it, and
// nothing moves it after. Whether it may raise then decides neither where it runs nor whether
// it holds one value for every row.
template <typename ConcreteType>
class RunsWhereItStands
    : public TraitBase<ConcreteType, RunsWhereItStands> {};

// An op whose result holds one value for every row, whatever its operands hold
template <typename ConcreteType>
class ConstantResult
    : public TraitBase<ConcreteType, ConstantResult> {};

// An op whose result is read off the graph: what the graph holds when the op runs, which a
// write running before it changes
template <typename ConcreteType>
class ReadsGraph
    : public TraitBase<ConcreteType, ReadsGraph> {};

// An op that writes to the graph
template <typename ConcreteType>
class WritesGraph
    : public TraitBase<ConcreteType, WritesGraph> {};

}

namespace db {

// The values @param operation reads: its operands, then each value its regions read from above
// it, once. It looks only inside @param operation: codegen asks it of a body no op holds yet,
// and climbing above one, as mlir::getUsedValuesDefinedAbove does, asserts
void collectValuesRead(mlir::Operation* operation, llvm::SmallVectorImpl<mlir::Value>& values);

// Whether @param value is an argument of the function: a parameter, bound once for the run
bool isFunctionArgument(mlir::Value value);

// Whether @param value holds the same value in every row: a constant, or a computation
// over constants alone
bool yieldsConstantColumn(mlir::Value value);

// The same question answered against @param classified, which holds what an earlier call
// already decided: a caller asking it of every op of a block would otherwise rewalk the
// whole cone under each one.
bool yieldsConstantColumn(mlir::Value value, llvm::DenseMap<mlir::Value, bool>& classified);

// Whether @param value holds one value for the whole run, known before any row is: a
// parameter, a literal, or what ops that cannot raise, or that run where they stand, compute
// from those alone. A body run
// once per row binds its arguments anew for each row, so they are not.
bool isRunInvariant(mlir::Value value);

// The same question answered against @param classified, as for yieldsConstantColumn
bool isRunInvariant(mlir::Value value, llvm::DenseMap<mlir::Value, bool>& classified);

// Whether @param value is computed from parameters and literals alone, by ops that may raise:
// it reads no row, so a value computed once, before any row is read, holds for the whole run.
// Computing it raises where an op of it raises, whatever rows the query reads.
bool readsNoRow(mlir::Value value);

// Drops from @param classified the values @param operation and the ops nested in it define,
// as it is erased: a value created later at an erased one's address would otherwise read the
// erased one's answer
void forgetErasedValues(mlir::Operation* operation, llvm::DenseMap<mlir::Value, bool>& classified);

// Whether @param operation, and every op nested in it, runs on any value it reads without
// raising, so it can run where no row has asked for it
bool runsWithoutRaising(mlir::Operation* operation);

}
