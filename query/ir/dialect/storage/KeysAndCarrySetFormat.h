#pragma once

#include "llvm/ADT/SmallVector.h"
#include "mlir/IR/OpImplementation.h"

namespace mlir {

// Custom assembly-format directive of db.dependent_join for its key columns, then its carry set
// in braces: `%station, {%arrival, %path}`. The braces tell the last key from the carry set,
// which a variadic operand list followed by a comma cannot.
ParseResult parseKeysAndCarrySet(OpAsmParser& parser,
                                 llvm::SmallVectorImpl<OpAsmParser::UnresolvedOperand>& keys,
                                 llvm::SmallVectorImpl<OpAsmParser::UnresolvedOperand>& carried);

void printKeysAndCarrySet(OpAsmPrinter& printer, Operation* op, OperandRange keys, OperandRange carried);

}
