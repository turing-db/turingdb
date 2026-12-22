#ifndef TURINGDB_INTERFACES
#define TURINGDB_INTERFACES

include "mlir/IR/OpBase.td"

// An op keeping the rows at some positions of its input, which a filter cannot move across
def KeepsRowsByPosition : NativeOpTrait<"KeepsRowsByPosition">;

// An op making the rows of each row it reads from that row alone, as a hop makes a node's
// edges: the other rows it reads change none of them
def KeepsRowsApart : NativeOpTrait<"KeepsRowsApart">;

def ColumnCarrierOpInterface : OpInterface<"ColumnCarrierOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op some of whose results, or arguments of whose regions, carry columns: their rows
    may be filtered, repeated, reordered or padded with null, but each value one holds is a
    value of a column it carries.
  }];

  let methods = [
    InterfaceMethod<
      "Fill `carrySet` with the run of operands the op carries row for row into a run of its results; false where it carries none",
      "bool", "getCarrySet",
      (ins "::mlir::db::CarrySet&":$carrySet), [{}],
      [{ return false; }]>,
    InterfaceMethod<
      "The column each row of `result` holds the value of, at the input row the row comes from; null where the op makes the result",
      "::mlir::Value", "getRowSource",
      (ins "::mlir::OpResult":$result), [{}],
      [{ return ::mlir::db::carrySetRowSource($_op.getOperation(), result); }]>,
    InterfaceMethod<
      "Append the columns `value`, a result of the op or an argument of one of its regions, carries; none where the op makes it",
      "void", "collectCarriedColumns",
      (ins "::mlir::Value":$value, "::llvm::SmallVectorImpl<::mlir::Value>&":$carried), [{}],
      [{ ::mlir::db::collectRowSource(value, carried); }]>,
    InterfaceMethod<
      "Fill `carrySet` with the run of operands the op carries into `region` as a run of its arguments; false where it carries none",
      "bool", "getRegionCarrySet",
      (ins "::mlir::Region&":$region, "::mlir::db::RegionCarrySet&":$carrySet), [{}],
      [{ return false; }]>,
    InterfaceMethod<
      "The column of the carry set into the op's regions that the op's rows come from: it answers once for each of its rows. Null where every column the op carries holds one value for every row, or where it carries none",
      "::mlir::Value", "getCardinalityColumn",
      (ins), [{}],
      [{ return {}; }]>,
    InterfaceMethod<
      "Set `resultOffset` to the result the first column `region` yields comes out as, each next one coming out as the next result with the rows the region left it; false where the op pads or merges what its regions yield",
      "bool", "getYieldedResultOffset",
      (ins "::mlir::Region&":$region, "size_t&":$resultOffset), [{}],
      [{ return false; }]>,
    InterfaceMethod<
      "The operands of the carry set, as a range that keeps the operand segment holding them sized to match",
      "::mlir::MutableOperandRange", "getCarrySetMutable",
      (ins), [{}],
      [{ return ::mlir::db::unsegmentedCarrySet($_op.getOperation()); }]>,
    InterfaceMethod<
      "The operands of the carry set into the op's regions, one run every region shares, as a range that keeps the operand segment holding them sized to match",
      "::mlir::MutableOperandRange", "getRegionCarrySetMutable",
      (ins), [{}],
      [{ return ::mlir::db::unsegmentedRegionCarrySet($_op.getOperation()); }]>,
    InterfaceMethod<
      "Whether each row of a carried result is a row of the input, no input row coming back twice",
      "bool", "keepsRowsAtMostOnce",
      (ins), [{}],
      [{ return false; }]>,
    InterfaceMethod<
      "Whether `region` may forward columns it computes to every region after it, each of which sees a subset of its rows and takes the columns of every forwarding region before it, in region order, as its leading arguments",
      "bool", "forwardsColumns",
      (ins "::mlir::Region&":$region), [{}],
      [{ return false; }]>,
    InterfaceMethod<
      "The columns `region`, one that forwards columns, forwards to the regions after it",
      "::mlir::MutableOperandRange", "getForwardedColumnsMutable",
      (ins "::mlir::Region&":$region), [{}],
      [{ return ::mlir::MutableOperandRange($_op.getOperation(), 0, 0); }]>
  ];
}

def DistinctValuesOpInterface : OpInterface<"DistinctValuesOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op some of whose results hold a different value on every row, as a scan of nodes
    holds each node once.
  }];

  let methods = [
    InterfaceMethod<
      "Whether no two rows of `result` hold the same value",
      "bool", "holdsDistinctValues",
      (ins "::mlir::OpResult":$result)>
  ];
}

def RowOrderOpInterface : OpInterface<"RowOrderOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op stating what it does with the order of the rows it reads. An op without the
    interface may read that order: a LIMIT keeps the first rows, a collect lists them in turn
    and an output hands them on as they come.
  }];

  let methods = [
    InterfaceMethod<
      "Whether the rows of the op's results come in an order that follows the order of the rows it reads",
      "bool", "forwardsRowOrder",
      (ins), [{}],
      [{ return true; }]>,
    InterfaceMethod<
      "Whether a value the op computes depends on the order of the rows it reads",
      "bool", "readsRowOrder",
      (ins), [{}],
      [{ return false; }]>
  ];
}

def AggregateOpInterface : OpInterface<"AggregateOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op reducing the rows it reads to one row per group, the rows holding one value of its
    grouping keys. With no grouping key it makes one row, however many rows it reads, none
    included.
  }];

  let methods = [
    InterfaceMethod<
      "The columns the op groups the rows it reads by; none where it reduces them all to one row",
      "::mlir::OperandRange", "getGroupingKeys",
      (ins), [{}],
      [{ return $_op->getOperands().take_front(0); }]>
  ];
}

def RowCostOpInterface : OpInterface<"RowCostOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op computing a row of its result at a cost other than a comparison of two scalar
    columns, which is 1 on this scale and the cost of every op without the interface. The
    costs come from the CostModelSettings of the run.
  }];

  let methods = [
    InterfaceMethod<
      "The cost of computing one row of the op's result",
      "double", "getRowCost", (ins "const ::mlir::db::CostModelSettings&":$costModel)>
  ];
}

def ElementBodyOpInterface : OpInterface<"ElementBodyOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op running its body once per element of the list each row holds.
  }];

  let methods = [
    InterfaceMethod<
      "The column of lists whose elements the body runs over",
      "::mlir::Value", "getElementList",
      (ins), [{}],
      [{ return $_op.getSource(); }]>
  ];
}

def EdgeTypesOutputOpInterface : OpInterface<"EdgeTypesOutputOpInterface"> {
  let cppNamespace = "::mlir::db";

  let description = [{
    An op outputting, beside a column of edges, the type of each of those edges: the column a
    db.get_edge_types of the edges would read. A scan or a hop outputs its `etypes` beside its
    `eids`.
  }];

  let methods = [
    InterfaceMethod<
      "The result holding the type of each edge `edges` holds, row for row; null where the op outputs none beside it",
      "::mlir::Value", "getEdgeTypesOf",
      (ins "::mlir::OpResult":$edges), [{}],
      [{
        if (edges != $_op.getEids()) {
            return {};
        }

        return $_op.getEtypes();
      }]>
  ];
}

#endif
