#include "DBRemarks.h"

#include <string>

#include "mlir/IR/OperationSupport.h"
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

remark::detail::InFlightRemark mlir::db::remarkPassed(const Pass& pass, Operation* op, llvm::StringRef name) {
    const remark::RemarkOpts opts = remark::RemarkOpts::name(name).category(pass.getArgument());

    return withPrintedOp(remark::passed(op->getLoc(), opts), op);
}

remark::detail::InFlightRemark mlir::db::remarkMissed(const Pass& pass, Operation* op, llvm::StringRef name) {
    const remark::RemarkOpts opts = remark::RemarkOpts::name(name).category(pass.getArgument());

    return withPrintedOp(remark::missed(op->getLoc(), opts), op);
}
