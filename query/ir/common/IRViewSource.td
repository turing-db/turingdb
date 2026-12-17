#ifndef TURINGDB_IR_VIEW_SOURCE
#define TURINGDB_IR_VIEW_SOURCE

include "mlir/IR/OpBase.td"

// A region of an op holding it that runs at most once per step of the block the op sits in
def RunsInParentStep : NativeOpTrait<"RunsInParentStep">;

def ViewSourceOpInterface : OpInterface<"ViewSourceOpInterface"> {
  let cppNamespace = "::db";

  let description = [{
    An op saying where the bytes the views of a column point at are held: a string, an
    embedding, a list, a map, a path or a cell is a view, and so is a list handle. An op that
    does not say owns what it holds itself, for one step of its block, which every buffer of
    views assumes.
  }];

  let methods = [
    InterfaceMethod<
      "Fill `source` with what holds the bytes `value`, a result of the op or an argument of one of its regions, views",
      "void", "getViewSource",
      (ins "::mlir::Value":$value, "::db::ViewSource&":$source), [{}],
      [{ source.setItself(); }]>,
    InterfaceMethod<
      "Fill `source` with what holds the bytes chunk `chunk` of the iterator the op returns views, for each step of the loop driving it",
      "void", "getChunkViewSource",
      (ins "size_t":$chunk, "::db::ViewSource&":$source), [{}],
      [{ source.setItself(); }]>,
    InterfaceMethod<
      "Fill `source` with what holds the elements of the lists `value`, a column of list handles, names",
      "void", "getElementsViewSource",
      (ins "::mlir::Value":$value, "::db::ViewSource&":$source), [{}],
      [{ ::mlir::cast<::db::ViewSourceOpInterface>($_op.getOperation()).getViewSource(value, source); }]>,
    InterfaceMethod<
      "The block of whose step each run of `region` lasts; null where it is the region's own block",
      "::mlir::Block*", "getRegionStepBlock",
      (ins "::mlir::Region&":$region), [{}],
      [{ return nullptr; }]>,
  ];
}

#endif
