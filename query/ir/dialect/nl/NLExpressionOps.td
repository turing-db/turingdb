#ifndef TURINGDB_NL_EXPRESSION_OPS
#define TURINGDB_NL_EXPRESSION_OPS

include "mlir/Interfaces/InferTypeOpInterface.td"
include "mlir/Interfaces/SideEffectInterfaces.td"
include "mlir/IR/BuiltinAttributeInterfaces.td"

include "StorageAttributes.td"

include "NLDialect.td"
include "NLTypes.td"

def Constant : NLOp<"constant", [Pure, ConstantLike, InferTypeOpAdaptor, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Materialize a constant scalar as a single-row chunk";
  let description = [{
      Represents a ColumnVector<T> with a single row
      %c = nl.constant(30 : i64) : !nl.chunk<i64>
  }];

  let arguments = (ins AnyAttrOf<[TypedAttrInterface, DenseF32ArrayAttr, ArrayAttr, MapAttr]>: $value);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "`(` $value `)` attr-dict";
}

def BroadcastConstant : NLOp<"broadcast_constant", [Pure, RowAlignedThroughOperands, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Repeat a constant chunk's single value over the rows of a step";
  let description = [{
      A constant chunk holds one value standing for every row rather than one per
      row, so a step that walks rows - an aggregate's fold, a grouped fold - cannot
      read it: it would see the single row the constant is, not the rows the step
      has. This lays that value out over the rows of the driving relation, whose
      chunk the cardinality operand is, giving a row-aligned nullable value chunk
      the folds read like any column. The projection's sibling is nl.output's own
      cardinality operand, against which its constants broadcast as it emits.

      %r = nl.broadcast_constant %c, %n : (!nl.chunk<i64>, !nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.nullable<i64>>

      The cardinality operand is absent when no relation drives the projection -
      RETURN 1 AS x, count(x) with no MATCH - which is one row of its own, so the
      value is laid out over that single row:

      %r = nl.broadcast_constant %c : (!nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  // The cardinality is the only variable-length operand, so MLIR can tell it apart
  // from the value without operand-segment sizes (as nl.for's limit handle is).
  let arguments = (ins NLChunk:$value, Optional<NLChunk>:$cardinality);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$value (`,` $cardinality^)? attr-dict `:` functional-type(operands, results)";
}

/**
* RowConstant
*/
def RowConstant : NLOp<"row_constant", [Pure, ConstantResult, SameOperandsAndResultType, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Read the single row a computation over constants produced as a constant";
  let description = [{
      A row-wise op whose operands are all constants is computed once, ahead of the loops,
      over the single row its constants are laid out on. This reads that row as the constant
      it is, standing for every row of whichever step reads it:

      %from = nl.broadcast_constant %one : (!nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
      %to = nl.broadcast_constant %thousand : (!nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
      %row = nl.range %from, %to : (...) -> !nl.chunk<!storage.nullable<!storage.list<i64>>>
      %list = nl.row_constant %row : !nl.chunk<!storage.nullable<!storage.list<i64>>>

      A body run once per row reads each row of an nl.each_row step as a constant for the
      same reason, which is what db.row_constant lowers to:

      %rows = nl.each_row {%p} : {!nl.chunk<!storage.node_id>}
      nl.for %row in %rows : !nl.iter<!nl.chunk<!storage.node_id>> {
        %pc = nl.row_constant %row : !nl.chunk<!storage.node_id>
        ...
      }

      A subquery or a pattern comprehension handed no row answers for the single empty
      row, and its answer is read the same way.

      No row of any other step may reach the operand.
  }];

  let arguments = (ins NLChunk:$row);
  let results   = (outs NLChunk:$result);
  let hasVerifier = 1;

  let assemblyFormat = "$row attr-dict `:` type($row)";
}

/**
* Add
*/
def Add : NLOp<"add", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise addition of two value chunks";
  let description = [{
      Result type is determined by the types (e.g. int -> double promotion
      on double + double), and nullability (e.g. null + non-null = null).

      %r = nl.add %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Concat : NLOp<"concat", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise concatenation of two string or two list chunks";
  let description = [{
      %r = nl.concat %x, %y : (!nl.chunk<!storage.string>, !nl.chunk<!storage.string>) -> !nl.chunk<!storage.string>
      %l = nl.concat %s, %t : (!nl.chunk<!storage.list<none>>, !nl.chunk<!storage.list<none>>) -> !nl.chunk<!storage.list<none>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Sub : NLOp<"sub", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise subtraction of two value chunks";
  let description = [{
      Result type is determined by the types (e.g. int -> double promotion
      on double - double), and nullability (e.g. null - non-null = null).

      %r = nl.sub %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Mul : NLOp<"mul", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise multiplication of two value chunks";
  let description = [{
      Result type is determined by the types (e.g. int -> double promotion
      on double * double), and nullability (e.g. null * non-null = null).

      %r = nl.mul %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Div : NLOp<"div", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise division of two value chunks";
  let description = [{
      Result type is determined by the types (e.g. int -> double promotion
      on double / double), and nullability (e.g. null / non-null = null).
      Division by zero throws.

      %r = nl.div %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Mod : NLOp<"mod", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise modulo of two value chunks";
  let description = [{
      Modulo by zero throws.

      %r = nl.mod %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Pow : NLOp<"pow", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise exponentiation of two value chunks";
  let description = [{
      %r = nl.pow %x, %y : (!nl.chunk<i64>, !nl.chunk<i64>) -> !nl.chunk<f64>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Eq : NLOp<"eq", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise equality of two value chunks";
  let description = [{
      %r = nl.eq %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>

      Neither operand is the null literal; a test for a null is nl.is_null.
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def Neq : NLOp<"neq", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise inequality of two value chunks";
  let description = [{
      %r = nl.neq %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def IsNull : NLOp<"is_null", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether a chunk holds no value";
  let description = [{
      Imperative counterpart of db.is_null, over any chunk as it stands: an absent value, an
      invalid ID, the null path and a cell holding null are null, and the result never is.

      %r = nl.is_null %x : (!nl.chunk<!storage.nullable<i64>>) -> !nl.chunk<!storage.bool>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLBoolChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

def IsNotNull : NLOp<"is_not_null", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether a chunk holds a value";
  let description = [{
      Imperative counterpart of db.is_not_null, the negation of nl.is_null.

      %r = nl.is_not_null %x : (!nl.chunk<!storage.node_id>) -> !nl.chunk<!storage.bool>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLBoolChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

def Gt : NLOp<"gt", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise greater-than comparison of two value chunks";
  let description = [{
      %r = nl.gt %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def Lt : NLOp<"lt", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise less-than comparison of two value chunks";
  let description = [{
      %r = nl.lt %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def Gte : NLOp<"gte", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise greater-than-or-equal comparison of two value chunks";
  let description = [{
      %r = nl.gte %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def Lte : NLOp<"lte", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise less-than-or-equal comparison of two value chunks";
  let description = [{
      %r = nl.lte %x, %y : (!nl.chunk<!storage.nullable<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def StartsWith : NLOp<"starts_with", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether each string chunk value starts with the given prefix";
  let description = [{
      %r = nl.starts_with %x, %y : (!nl.chunk<!storage.string>, !nl.chunk<!storage.string>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def EndsWith : NLOp<"ends_with", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether each string chunk value ends with the given suffix";
  let description = [{
      %r = nl.ends_with %x, %y : (!nl.chunk<!storage.string>, !nl.chunk<!storage.string>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Contains : NLOp<"contains", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether each string chunk value contains the given substring";
  let description = [{
      %r = nl.contains %x, %y : (!nl.chunk<!storage.string>, !nl.chunk<!storage.string>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def In : NLOp<"in", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether each chunk value is an element of the given list";
  let description = [{
      %r = nl.in %x, %y : (!nl.chunk<i64>, !nl.chunk<!storage.list<i64>>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";

  let hasVerifier = 1;
}

def MembershipTable : NLOp<"membership_table", [Pure]> {
  let summary = "Hash the elements of a list that holds one value for every row";
  let description = [{
      Builds the table nl.in_table looks values up in, where the list is computed, so the
      loops that read the list below it do not hash it again:

      %list = nl.row_constant %range : !nl.chunk<!storage.nullable<!storage.list<i64>>>
      %table = nl.membership_table %list : !nl.chunk<!storage.nullable<!storage.list<i64>>>

      A null list, or one too short to be worth hashing, leaves the table empty, and
      nl.in_table then scans the list as nl.in does.
  }];

  let arguments = (ins NLChunk:$list);
  let results   = (outs NLMembershipTable:$table);
  let hasVerifier = 1;

  let assemblyFormat = "$list attr-dict `:` qualified(type($list))";
}

def InTable : NLOp<"in_table", [Pure, RowAlignedWithFirstOperand]> {
  let summary = "Row-wise test of whether each chunk value is an element of a hashed list";
  let description = [{
      nl.in against the list an nl.membership_table hashed, looked up in its table:

      %r = nl.in_table %x, %table : !nl.chunk<i64> -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$value, NLMembershipTableHandle:$table);
  let results   = (outs NLChunk:$result);
  let hasVerifier = 1;

  let extraClassDeclaration = [{
    // The nl.membership_table that built the table, where it stands or kept by an
    // nl.lazy_fill; null when neither built it
    MembershipTable getBuiltTable();
  }];

  let assemblyFormat = "$value `,` $table attr-dict `:` qualified(type($value)) `->` qualified(type($result))";
}

/**
* LazySlot
*/
// NOT Pure: each nl.lazy_slot is a slot of its own, so two must never be CSE'd into one,
// and emptying it each time its block runs is a side effect, as resetting an nl.count is.
// ConstantResult: each value it holds stands for every row of the run.
def LazySlot : NLOp<"lazy_slot", [MemoryEffects<[MemAlloc]>, ConstantResult, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Open an empty slot for the values an nl.lazy_fill computes";
  let description = [{
    Each run of the block holding it opens the slot empty, so the nl.lazy_fill naming it
    computes again in the first step of that run a row reaches it. The values are the ones
    that fill keeps, read as constants anywhere in the block, as C++ reads a function-local
    static anywhere past its declaration. Every op reading them runs after the fill, in its
    loop or in a later fill. The state's type is buildable and omitted.

      %slot, %list = nl.lazy_slot : !nl.chunk<!storage.list<i64>>
  }];

  let results = (outs NLLazyStateHandle:$state, Variadic<AnyTypeOf<[NLChunk, NLMembershipTableHandle]>>:$values);
  let assemblyFormat = "attr-dict ( `:` qualified(type($values))^ )?";
  let hasVerifier = 1;

  let extraClassDeclaration = [{
    // The one nl.lazy_fill naming the slot
    LazyFill getFill();
  }];
}

/**
* LazyFill
*/
// NOT Pure: it fills its slot, and its region may raise, so it runs exactly where it sits.
def LazyFill : NLOp<"lazy_fill", [RecursiveMemoryEffects, MemoryEffects<[MemWrite]>, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getRegionStepBlock"]>]> {
  let summary = "Compute values over constants in the first step a row reaches, and keep them";
  let description = [{
    The region computes over the one row its argument holds and yields one row of each
    value the slot holds. In the first step of a run whose rows chunk holds a row, the op
    runs the region and keeps each row in the slot, read as the constant it is; a membership
    table is kept as the region built it. Every later step of the run reads the kept values.
    A step with no row runs nothing and leaves the slot empty, so the region raises only
    where a row reaches the op, in the first step one does:

      %slot, %list = nl.lazy_slot : !nl.chunk<!storage.list<i64>>
      nl.for %i in %rows {
        nl.lazy_fill %slot, %i : !nl.chunk<!storage.nullable<i64>> {
        ^bb0(%row):
          %from = nl.broadcast_constant %one, %row
          %to = nl.broadcast_constant %n, %row
          %range = nl.range %from, %to
          nl.lazy_yield %range
        }
        ...
      }
  }];

  // The slot, then a chunk of the step's rows, which says whether a row reaches the op
  let arguments = (ins NLLazyStateHandle:$state, NLChunk:$rows);

  // One block, whose one argument is the row it computes over, ending in an nl.lazy_yield
  let regions = (region SizedRegion<1>:$body);

  let assemblyFormat = [{
    $state `,` $rows attr-dict `:` qualified(type($rows)) $body
  }];
  let hasVerifier = 1;

  let extraClassDeclaration = [{
    // The nl.lazy_slot holding what the fill keeps
    LazySlot getSlot();
  }];
}

/**
* LazyYield
*/
def LazyYield : NLOp<"lazy_yield", [Pure, Terminator, HasParent<"LazyFill">]> {
  let summary = "Name the values an nl.lazy_fill's region computes over its one row";

  let arguments = (ins Variadic<AnyTypeOf<[NLChunk, NLMembershipTableHandle]>>:$values);

  let assemblyFormat = "( $values^ `:` qualified(type($values)) )? attr-dict";
}

def IndexOf : NLOp<"index_of", [Pure, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise position of the first element of a list equal to a value, or -1";
  let description = [{
      %r = nl.index_of %xs, %x : (!nl.chunk<!storage.list<i64>>, !nl.chunk<i64>) -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def And : NLOp<"and", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise logical AND of two boolean chunks";
  let description = [{
      Three-valued (Kleene) logic: null AND false is false, null AND true is
      null, so the result is nullable when either operand is.

      %r = nl.and %x, %y : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<i1>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Or : NLOp<"or", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise logical OR of two boolean chunks";
  let description = [{
      Three-valued (Kleene) logic: null OR true is true, null OR false is
      null, so the result is nullable when either operand is.

      %r = nl.or %x, %y : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<i1>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Xor : NLOp<"xor", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise logical XOR of two boolean chunks";
  let description = [{
      %r = nl.xor %x, %y : (!nl.chunk<!storage.nullable<i1>>, !nl.chunk<i1>) -> !nl.chunk<!storage.nullable<i1>>
  }];

  let arguments = (ins NLChunk:$lhs, NLChunk:$rhs);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$lhs `,` $rhs attr-dict `:` functional-type(operands, results)";
}

def Not : NLOp<"not", [MayRaise, ConstantThroughOperands, RowAlignedThroughOperands]> {
  let summary = "Row-wise logical NOT of a boolean chunk";
  let description = [{
      Three-valued logic: NOT null is null, so the result is nullable when the
      operand is.

      %r = nl.not %x : (!nl.chunk<i1>) -> !nl.chunk<!storage.bool>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

def ToNullable : NLOp<"to_nullable", [Pure, ConstantThroughOperands, RowAlignedThroughOperands, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Read a plain value chunk as a nullable value chunk holding a value in every row";
  let description = [{
      %r = nl.to_nullable %x : (!nl.chunk<ui64>) -> !nl.chunk<!storage.nullable<ui64>>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

def CheckedCast : NLOp<"checked_cast", [MayRaise, RowAlignedThroughOperands]> {
  let summary = "Read the node or the relationship each tagged cell of a chunk holds";
  let description = [{
      db.checked_cast lowers to this. A null cell, and every row of a null literal, reads
      as the invalid ID; a cell holding another value raises.

      %p = nl.checked_cast %v : (!nl.chunk<!storage.any>) -> !nl.chunk<!storage.node_id>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

def ToAny : NLOp<"to_any", [Pure, ConstantThroughOperands, RowAlignedThroughOperands, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Read a chunk as values of type any";
  let description = [{
      The chunk a column takes where its rows hold values of different types, each row
      keeping the type it has: a scalar, an entity, a list or a map becomes a tagged cell,
      and a null an absent one. A scalar is read out of a nullable chunk, never a plain
      one. A list chunk read as lists of the type its elements join into - tagged cells,
      or the one type an empty list's none joins to - keeps the views it holds, whose
      elements are tagged cells already.

      %r = nl.to_any %x : (!nl.chunk<!storage.nullable<i64>>) -> !nl.chunk<!storage.any>
      %l = nl.to_any %y : (!nl.chunk<!storage.list<!storage.string>>)
                          -> !nl.chunk<!storage.list<!storage.any>>
      %e = nl.to_any %z : (!nl.chunk<!storage.list<none>>)
                          -> !nl.chunk<!storage.list<!storage.node_id>>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
  let hasVerifier = 1;
}

def Case : NLOp<"case", [Pure, RowAlignedThroughOperands, AttrSizedOperandSegments, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Row-wise selection of the first branch whose condition holds";
  let description = [{
      The lowered db.case: parallel condition and value chunks, an optional default, and
      a nullable value chunk holding the branch each row took - an entity chunk when the
      branches are nodes or edges, whose null is the invalid ID rather than an absent
      optional. Every operand carries rows - a constant among them was laid out over the
      driving relation during lowering - so the selection reads one cell of each per row
      it writes.

      %r = nl.case({%c0}, {%v0}, %d) : (!nl.chunk<i1>, !nl.chunk<!storage.nullable<i64>>,
                                        !nl.chunk<!storage.nullable<i64>>)
                                        -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins Variadic<NLChunk>:$conditions,
                       Variadic<NLChunk>:$values,
                       Optional<NLChunk>:$defaultValue);
  let results   = (outs NLChunk:$result);

  let hasVerifier = 1;

  let assemblyFormat = [{
    `(` `{` $conditions `}` `,` `{` $values `}` (`,` $defaultValue^)? `)`
    attr-dict `:` functional-type(operands, results)
  }];
}

def CaseMerge : NLOp<"case_merge", [Pure, RowAlignedWithFirstOperand, AttrSizedOperandSegments, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Row-wise selection of the first branch whose condition holds, out of branches computed only over the rows reaching them";
  let description = [{
      The lowered db.lazy_case. Its operands are cut down the way the CASE reads its rows:
      the first condition holds one row per row of the CASE, each later one a row per row
      no earlier condition held for, each value a row per row its condition held for, and
      the default a row per row no condition held for. The kernel walks the rows of the
      first condition, with a cursor into every other operand.

      %r = nl.case_merge({%c0, %c1}, {%v0, %v1}, %d) : (!nl.chunk<i1>, !nl.chunk<i1>,
                                                        !nl.chunk<!storage.nullable<i64>>,
                                                        !nl.chunk<!storage.nullable<i64>>,
                                                        !nl.chunk<!storage.nullable<i64>>)
                                                        -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins Variadic<NLChunk>:$conditions,
                       Variadic<NLChunk>:$values,
                       Optional<NLChunk>:$defaultValue);
  let results   = (outs NLChunk:$result);

  let hasVerifier = 1;

  let assemblyFormat = [{
    `(` `{` $conditions `}` `,` `{` $values `}` (`,` $defaultValue^)? `)`
    attr-dict `:` functional-type(operands, results)
  }];
}

def FillNulls : NLOp<"fill_nulls", [Pure, RowAlignedWithFirstOperand, DeclareOpInterfaceMethods<ViewSourceOpInterface, ["getViewSource"]>]> {
  let summary = "Row-wise fill of the null rows of a chunk, in order, from the rows of another";
  let description = [{
      The merge of a lowered db.coalesce. `null_rows` is the mask of the rows of `value`
      its argument left null, before the value was converted to the coalesce's chunk, and
      `fill` holds one row per row it marks, in their order. The result holds the row of
      `value` where the mask does not hold and the next row of `fill` where it does.
      `value`, `fill` and the result are of one type. The arguments of a coalesce are
      merged back to front: each one's null rows take the merge of the arguments behind
      it, which was computed over those rows alone.

      %r = nl.fill_nulls %v, %nulls, %f : (!nl.chunk<!storage.nullable<i64>>,
                                           !nl.chunk<!storage.bool>,
                                           !nl.chunk<!storage.nullable<i64>>)
                                           -> !nl.chunk<!storage.nullable<i64>>
  }];

  let arguments = (ins NLChunk:$value, NLChunk:$null_rows, NLChunk:$fill);
  let results   = (outs NLChunk:$result);

  let hasVerifier = 1;

  let assemblyFormat = "$value `,` $null_rows `,` $fill attr-dict `:` functional-type(operands, results)";
}

def IsNotTrue : NLOp<"is_not_true", [Pure, RowAlignedThroughOperands]> {
  let summary = "Row-wise test of whether a condition is false or null";
  let description = [{
      The rows a CASE condition lets through to the next branch.

      %r = nl.is_not_true %c : (!nl.chunk<!storage.nullable<i1>>) -> !nl.chunk<!storage.bool>
  }];

  let arguments = (ins NLChunk:$operand);
  let results   = (outs NLChunk:$result);

  let assemblyFormat = "$operand attr-dict `:` functional-type(operands, results)";
}

#endif // TURINGDB_NL_EXPRESSION_OPS
