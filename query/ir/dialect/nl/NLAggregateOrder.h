#pragma once

#include "mlir/IR/Types.h"

#include "StorageEnums.h"

namespace mlir::nl {

// Whether the kernel of @param kind gives one answer whatever the order its values of type
// @param valueType come in. A double's -0.0 and 0.0 are equal and differ, a cell holds 1 and
// 1.0 as equal values, and an average or a deviation rounds as it goes.
bool foldsInAnyOrder(mlir::storage::GroupAggregateKind kind, mlir::Type valueType);

}
