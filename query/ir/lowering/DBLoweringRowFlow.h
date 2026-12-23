#pragma once

#include "mlir/IR/Operation.h"

namespace db {

// A body whose own dataflow cannot keep the input rows paired with what it makes of them
// runs one input row at a time, whatever it ends on
bool runsPerRow(mlir::Operation* operation);

// Whether the lowering of @param operation stays in the loops binding the rows it reads: it
// hoists no accumulator into the root and opens no loop there, so each path of a dependent
// join can lower it. A limit and a dedup qualify: the paths share the state they hoist.
bool lowersInsideItsRows(mlir::Operation* operation);

// Whether @param operation hands on one row for each row it reads, in its place
bool keepsEachRowInItsPlace(mlir::Operation* operation);

}
