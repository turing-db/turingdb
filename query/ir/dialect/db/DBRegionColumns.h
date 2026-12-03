#pragma once

#include "DBOps.h"

namespace mlir::db {

void fillTrailingRegionCarrySet(Operation* op, Region& region, size_t count, RegionCarrySet& carrySet);

void collectCarriedResult(Value value, size_t firstCarriedResult, ValueRange carriedColumns, llvm::SmallVectorImpl<Value>& carried);

void collectCarriedArgument(Value value, ValueRange carriedColumns, llvm::SmallVectorImpl<Value>& carried);

// A walk's end set is one relation every seed shares, consumed in full before the walk
// runs, and a scan's bound values and a cut's bound count hold one value for the run, read
// when it starts: no column of the rows in flight, though a pass binds it ahead of the
// function
bool readsAheadOfTheRows(OpOperand& operand);

// The db.yield that terminates a factor region, or a null Yield if the region
// is empty or does not end with one. A factor's yield names the columns that
// factor contributes to the product.
Yield getFactorYield(Region& factor);

}
