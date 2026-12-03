#pragma once

#include "mlir/IR/Operation.h"

namespace db {

// A body whose own dataflow cannot keep the input rows paired with what it makes of them
// runs one input row at a time, whatever it ends on
bool runsPerRow(mlir::Operation* operation);

}
