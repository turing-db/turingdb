#include "SliceBoundsFormat.h"

using namespace mlir;

ParseResult mlir::parseSliceBounds(OpAsmParser& parser,
                                   std::optional<OpAsmParser::UnresolvedOperand>& from,
                                   std::optional<OpAsmParser::UnresolvedOperand>& to) {
    if (failed(parser.parseOptionalComma())) {
        return success();
    }

    if (succeeded(parser.parseOptionalKeyword("from"))) {
        OpAsmParser::UnresolvedOperand lower;
        if (parser.parseOperand(lower)) {
            return failure();
        }

        from = lower;

        if (failed(parser.parseOptionalComma())) {
            return success();
        }
    }

    OpAsmParser::UnresolvedOperand upper;
    if (parser.parseKeyword("to") || parser.parseOperand(upper)) {
        return failure();
    }

    to = upper;

    return success();
}

void mlir::printSliceBounds(OpAsmPrinter& printer, Operation* op, Value from, Value to) {
    if (from) {
        printer << ", from " << from;
    }

    if (to) {
        printer << ", to " << to;
    }
}
