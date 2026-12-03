#pragma once

#include "mlir/IR/Operation.h"
#include "mlir/IR/Remarks.h"
#include "mlir/Pass/Pass.h"
#include "llvm/ADT/StringRef.h"

namespace mlir::db {

constexpr llvm::StringLiteral REMARK_OP_KEY = "Op";

// A remark of @param pass about @param op. With no remark engine on the context it is empty,
// and the op is not printed.
remark::detail::InFlightRemark remarkPassed(const Pass& pass, Operation* op, llvm::StringRef name);
remark::detail::InFlightRemark remarkMissed(const Pass& pass, Operation* op, llvm::StringRef name);

}
