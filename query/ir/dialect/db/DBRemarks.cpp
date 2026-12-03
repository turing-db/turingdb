#include "DBRemarks.h"

#include <math.h>
#include <stdint.h>
#include <string>

#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OperationSupport.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/Support/FormatVariadic.h"
#include "llvm/Support/raw_ostream.h"

using namespace mlir;
using namespace mlir::db;

namespace {

remark::detail::InFlightRemark withPrintedOp(remark::detail::InFlightRemark remark, Operation* op) {
    if (!remark) {
        return remark;
    }

    std::string printed;
    llvm::raw_string_ostream stream(printed);
    op->print(stream, OpPrintingFlags().skipRegions().useLocalScope().assumeVerified());

    remark << remark::detail::Remark::Arg(REMARK_OP_KEY, printed);

    return remark;
}

}

bool mlir::db::hasRemarkEngine(Operation* op) {
    MLIRContext* const context = op->getContext();
    return context->getRemarkEngine() != nullptr;
}

remark::detail::InFlightRemark mlir::db::remarkPassed(const Pass& pass, Operation* op, llvm::StringRef name) {
    const remark::RemarkOpts opts = remark::RemarkOpts::name(name).category(pass.getArgument());

    return withPrintedOp(remark::passed(op->getLoc(), opts), op);
}

remark::detail::InFlightRemark mlir::db::remarkMissed(const Pass& pass, Operation* op, llvm::StringRef name) {
    const remark::RemarkOpts opts = remark::RemarkOpts::name(name).category(pass.getArgument());

    return withPrintedOp(remark::missed(op->getLoc(), opts), op);
}

void mlir::db::appendCount(double count, llvm::StringRef noun, std::string& text) {
    llvm::raw_string_ostream stream(text);

    const double hundredths = round(count * 100) / 100;
    const bool fractional = hundredths > 0 && hundredths < 1;
    if (fractional) {
        stream << llvm::formatv("{0:F2} {1}s", hundredths, noun);
    } else {
        const uint64_t wholeCount = static_cast<uint64_t>(llround(count));
        stream << llvm::formatv("{0:N} {1}{2}", wholeCount, noun, wholeCount == 1 ? "" : "s");
    }
}

void mlir::db::appendLabels(ArrayAttr labels, std::string& text) {
    if (!labels || labels.empty()) {
        text += "any node";
        return;
    }

    llvm::raw_string_ostream stream(text);
    llvm::interleave(labels.getAsValueRange<StringAttr>(), stream, ":");
}

void mlir::db::appendShare(double share, std::string& text) {
    llvm::raw_string_ostream stream(text);
    stream << llvm::formatv("{0:P1}", share);
}
