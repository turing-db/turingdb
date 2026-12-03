#pragma once

#include "mlir/IR/Operation.h"
#include "mlir/IR/Value.h"
#include "llvm/ADT/ArrayRef.h"
#include "llvm/ADT/STLFunctionalExtras.h"
#include "llvm/ADT/SetVector.h"
#include "llvm/ADT/SmallPtrSet.h"
#include "llvm/ADT/SmallVector.h"

namespace mlir::db {

struct MaskCone {
    llvm::SmallVector<Operation*> _ops;
    llvm::SmallSetVector<Value, 4> _inputs;
};

// A cone is what a pass moves onto rows the query may not have run it on, so an op that may
// raise on some row's value - any op not declared speculatable, or holding one - stays out
// of it, as one of the cone's inputs
bool raisesOnSomeRows(Operation* op);

// A row-wise op: one output row per input row, computed from that row alone, so a relation
// deduplicated before it yields the same set after it.
bool isRowWiseOp(Operation* op);

// An op computing one value per row from that row's columns, named op by op.
// computesFromTheRow takes every op that does.
bool computesPerRow(Operation* op);

// An op computing a value from the row alone. An op with a body, such as a CASE, a coalesce
// or a list comprehension, is one when every op its body holds is one.
bool computesFromTheRow(Operation* op);

// An op running a body once per element of a list, or holding one. Its cost per row grows with
// the list, which the stage planner's row costs do not count, so the passes moving a predicate
// onto other rows leave it on the rows it was written on.
bool repeatsABodyPerElement(Operation* op);

// Gathers the mask's compute cone, the ops @param joinsTheCone accepts, and the external
// columns feeding it. Valid even when the cone spans blocks.
void collectConePostOrder(Value mask,
                          llvm::function_ref<bool(Operation*)> joinsTheCone,
                          llvm::SmallPtrSet<Operation*, 8>& visited,
                          MaskCone& cone);

void collectRowCone(llvm::ArrayRef<Value> roots, Block* block, MaskCone& cone);

}
