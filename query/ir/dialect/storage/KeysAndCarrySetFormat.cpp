#include "KeysAndCarrySetFormat.h"

using namespace mlir;

ParseResult mlir::parseKeysAndCarrySet(OpAsmParser& parser,
                                       llvm::SmallVectorImpl<OpAsmParser::UnresolvedOperand>& keys,
                                       llvm::SmallVectorImpl<OpAsmParser::UnresolvedOperand>& carried) {
    while (failed(parser.parseOptionalLBrace())) {
        OpAsmParser::UnresolvedOperand key;
        if (parser.parseOperand(key) || parser.parseComma()) {
            return failure();
        }

        keys.push_back(key);
    }

    if (succeeded(parser.parseOptionalRBrace())) {
        return success();
    }

    if (parser.parseOperandList(carried) || parser.parseRBrace()) {
        return failure();
    }

    return success();
}

void mlir::printKeysAndCarrySet(OpAsmPrinter& printer, Operation* op, OperandRange keys, OperandRange carried) {
    for (const Value key : keys) {
        printer << key << ", ";
    }

    printer << "{";
    printer.printOperands(carried);
    printer << "}";
}
