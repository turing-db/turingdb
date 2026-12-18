#ifndef TURINGDB_NL_INTERFACES
#define TURINGDB_NL_INTERFACES

include "mlir/IR/OpBase.td"

def RowTagStateOpInterface : OpInterface<"RowTagStateOpInterface"> {
  let cppNamespace = "::mlir::nl";

  let description = [{
    An op making the state of a sink whose updates may name the row tag of each row they take.
    Such a sink is fed the rows of a step out of the order of their tags, and
    nl.restore_step_order puts them back in that order at the end of the step.
  }];

  let methods = [
    InterfaceMethod<
      "Whether the updates of the state name the row tag of each row",
      "bool", "takesRowTags", (ins)>
  ];
}

#endif // TURINGDB_NL_INTERFACES
