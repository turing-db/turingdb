#pragma once

#include <optional>

#include "mlir/IR/OpImplementation.h"

namespace mlir {

// The bounds of db.list_slice and nl.list_slice inside their parentheses, `(%xs, from %a, to %b)`,
// as db.unwind_range writes its own. A declarative format cannot tell two optional groups apart
// when both start with a comma.
ParseResult parseSliceBounds(OpAsmParser& parser,
                             std::optional<OpAsmParser::UnresolvedOperand>& from,
                             std::optional<OpAsmParser::UnresolvedOperand>& to);

void printSliceBounds(OpAsmPrinter& printer, Operation* op, Value from, Value to);

}
