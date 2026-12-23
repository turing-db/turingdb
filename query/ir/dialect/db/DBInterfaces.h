#pragma once

#include <stddef.h>

#include "mlir/IR/OpDefinition.h"
#include "llvm/ADT/SmallVector.h"

#include "DBCostModelSettings.h"

namespace mlir::db {

// _count operands from _operandOffset, each coming back as the result at the same position
// from _resultOffset
struct CarrySet {
    size_t _operandOffset {0};
    size_t _resultOffset {0};
    size_t _count {0};
};

// _count operands from _operandOffset, each coming into a region as the argument at the same
// position from _argumentOffset. An op that _handsBack those columns leads its results with
// them: as the region left them where it _yieldsBack, the region then leading its yield with
// them, and as the operands hold them otherwise. _repeatsRows: a row may run the region many times.
struct RegionCarrySet {
    size_t _operandOffset {0};
    size_t _argumentOffset {0};
    size_t _count {0};
    bool _handsBack {false};
    bool _yieldsBack {false};
    bool _repeatsRows {false};
};

// The operand of @param op's carry set that @param result comes back from, null for a result
// outside it or an op with none
Value carrySetRowSource(Operation* op, OpResult result);

// Appends the row source of @param value where it is a result that has one
void collectRowSource(Value value, llvm::SmallVectorImpl<Value>& carried);

// The first of @param columns that holds rows rather than one value for every row, null where
// none does
Value firstRowHoldingColumn(ValueRange columns);

// The carry set, or the carry set into its regions, of an op that does not size its
// operand segments
MutableOperandRange unsegmentedCarrySet(Operation* op);
MutableOperandRange unsegmentedRegionCarrySet(Operation* op);

// The index of the first operand of @param run, which may be empty
size_t operandRunOffset(const MutableOperandRange& run);

// The number of leading arguments of @param region holding the columns the regions before it
// forward, which is also where the columns @param region forwards start in a later region
size_t forwardedArgumentCount(Region& region);

// Sets @param source to the region forwarding the column @param argument takes, and
// @param forwardIndex to its place among the columns @param source forwards; false for an
// argument no region forwards
bool matchForwardedArgument(BlockArgument argument, Region*& source, size_t& forwardIndex);

}

namespace mlir::OpTrait {

template <typename ConcreteType>
class KeepsRowsByPosition : public TraitBase<ConcreteType, KeepsRowsByPosition> {
};

template <typename ConcreteType>
class KeepsRowsApart : public TraitBase<ConcreteType, KeepsRowsApart> {
};

template <typename ConcreteType>
class InferColumnType : public TraitBase<ConcreteType, InferColumnType> {
};

}

#include "DBInterfaces.h.inc"
