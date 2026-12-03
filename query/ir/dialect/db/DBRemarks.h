#pragma once

#include <string>

#include "mlir/IR/BuiltinAttributes.h"
#include "mlir/IR/Operation.h"
#include "mlir/IR/Remarks.h"
#include "mlir/Pass/Pass.h"
#include "llvm/ADT/StringRef.h"

namespace mlir::db {

constexpr llvm::StringLiteral REMARK_OP_KEY = "Op";
constexpr llvm::StringLiteral REMARK_ESTIMATE_KEY = "Estimate";

bool hasRemarkEngine(Operation* op);

// A remark of @param pass about @param op. With no remark engine on the context it is empty,
// and the op is not printed.
remark::detail::InFlightRemark remarkPassed(const Pass& pass, Operation* op, llvm::StringRef name);
remark::detail::InFlightRemark remarkMissed(const Pass& pass, Operation* op, llvm::StringRef name);

void appendCount(double count, llvm::StringRef noun, std::string& text);

void appendLabels(ArrayAttr labels, std::string& text);

void appendShare(double share, std::string& text);

}
