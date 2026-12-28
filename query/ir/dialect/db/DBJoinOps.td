#ifndef TURINGDB_JOIN_OPS
#define TURINGDB_JOIN_OPS

include "mlir/Interfaces/SideEffectInterfaces.td"

include "DBDialect.td"
include "DBInterfaces.td"
include "DBTypes.td"

/**
* CrossProduct
*/
def CrossProduct : TuringOp<"cross_product", [RecursiveMemoryEffects, RecursivelySpeculatable, DeclareOpInterfaceMethods<ColumnCarrierOpInterface, ["getRowSource", "getYieldedResultOffset"]>, RowOrderOpInterface]> {
  let summary = "Cross every row of one column dataflow with every row of another";

  let description = [{
    Models a Cypher disconnected pattern, e.g. `MATCH (a)-->(b), (c)-->(d)`: two
    column dataflows that share no variable, whose result is the cartesian
    product of their rows. Each side is a self-contained db dataflow held in its
    own region - `leftFactor` and `rightFactor` - with no operands and no block
    arguments, so the two factors share no SSA value.

      %a, %b = db.cross_product factor {
        %x = db.scan_nodes() : !db.column<!storage.node_id>
        db.yield %x : !db.column<!storage.node_id>
      } factor {
        %y = db.scan_nodes() : !db.column<!storage.node_id>
        db.yield %y : !db.column<!storage.node_id>
      }

    Because the factors are disconnected, which columns end up in the result
    cannot be read off a data dependency (unlike get_out_edges' carry set within
    a connected traversal) - it must be stated. Each region ends with a db.yield
    naming exactly the columns that factor contributes, and the op's results are
    the left factor's yielded columns followed by the right factor's. Each factor
    must yield at least one column: a side's row count is read from its first
    yielded column, so a factor that surfaces none cannot be sized and the
    verifier rejects an empty db.yield.

    The result types are not spelled after the regions; the parser recovers them
    from the two yields and the verifier checks they line up. Reading the graph
    is deterministic, so the op has the effects of its regions alone.
  }];

  // The results are the concatenation of the two factors' yielded columns; the
  // count and types are recovered from the yields, never spelled out.
  let results = (outs Variadic<Column>:$results);

  // Each factor is exactly one block: a self-contained dataflow ending in a
  // db.yield, with no operands and no block arguments.
  let regions = (region SizedRegion<1>:$leftFactor, SizedRegion<1>:$rightFactor);

  let hasCustomAssemblyFormat = 1;
  let hasVerifier = 1;

  // The only builder takes the result types and creates the two empty factor
  // blocks; the caller fills each region and terminates it with a db.yield
  // whose operands match the result types contributed by that factor.
  let skipDefaultBuilders = 1;
  let builders = [
      OpBuilder<(ins "::mlir::TypeRange":$resultTypes)>
  ];
}

/**
* HashJoin
*/
def HashJoin : TuringOp<"hash_join", [RecursiveMemoryEffects, RecursivelySpeculatable, DeclareOpInterfaceMethods<ColumnCarrierOpInterface, ["getRowSource", "getYieldedResultOffset"]>, RowOrderOpInterface]> {
  let summary = "Cross two column dataflows, keeping the rows their key columns agree on";

  let description = [{
    The fused form of a db.cross_product whose product one db.filter cuts by a
    single db.eq between a column of each factor - an inner equi-join. It holds
    each side the way the product does, in its own region ending in a db.yield,
    and its results are the left factor's yielded columns followed by the right
    factor's.

      %a, %ka, %b, %kb = db.hash_join factor {
        %x = db.scan_nodes() : !db.column<!storage.node_id>
        %k = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
        db.yield %x, %k : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
      } factor {
        %y = db.scan_nodes() : !db.column<!storage.node_id>
        %k = db.get_node_properties(%y, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
        db.yield %y, %k : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
      } on 1, 1

    `on` names the key column of each side as an index into that factor's
    db.yield - the left factor's first, the right factor's second. A result row
    pairs a left row with a right row whose keys `=` holds equal, so the two keys
    need not share a type: 32 joins 32.0. A row whose key is null joins with
    nothing, which is what the equality it replaces did: `=` against a null gives
    null and the filter keeps only the true rows.

    The right factor is the built side and the left the probed one, so a left
    row's matches come out together and in right-factor order, however either
    side was chunked. That is not the order the product and its filter emitted
    the surviving rows in: the product re-runs its right factor once per chunk
    of the left, so a right side spanning several chunks interleaves them. Row
    order is what an ORDER BY is for, so the fusion is free to change it - but
    a LIMIT with no ORDER BY over a join can keep other rows than the same
    LIMIT over the product.

    As on db.cross_product the result types are not spelled after the regions;
    the parser recovers them from the two yields and the verifier checks they line
    up. Reading the graph is deterministic, so the op has the effects of its regions alone.
  }];

  // Which column of each factor's yield carries the join key: the left factor's,
  // then the right factor's.
  let arguments = (ins UI64Attr:$leftKey, UI64Attr:$rightKey);

  // The results are the concatenation of the two factors' yielded columns; the
  // count and types are recovered from the yields, never spelled out.
  let results = (outs Variadic<Column>:$results);

  // Each factor is exactly one block: a self-contained dataflow ending in a
  // db.yield, with no operands and no block arguments.
  let regions = (region SizedRegion<1>:$leftFactor, SizedRegion<1>:$rightFactor);

  let hasCustomAssemblyFormat = 1;
  let hasVerifier = 1;

  // The only builder takes the result types and the two key indices and creates
  // the two empty factor blocks; the caller fills each region and terminates it
  // with a db.yield whose operands match the result types contributed by that
  // factor.
  let skipDefaultBuilders = 1;
  let builders = [
      OpBuilder<(ins "::mlir::TypeRange":$resultTypes, "uint64_t":$leftKey, "uint64_t":$rightKey)>
  ];
}

/**
* DependentFactor
*/
def DependentFactor : TuringOp<"dependent_factor", [RecursiveMemoryEffects, RecursivelySpeculatable, KeepsRowsApart]> {
  let summary = "Hold a dataflow over a key, whose rows every join naming it reads once per key";

  let description = [{
    The dependent side of a db.dependent_join: a dataflow that reads the columns of a
    row of its key and nothing else of the rows in flight. Its body takes the key as its
    arguments, one row per key, and ends in a db.yield that leads with the key as the body
    left it, filtered and repeated by its ops, then names the columns the factor adds:

      %board = db.dependent_factor {
      ^bb0(%station: !db.column<!storage.node_id>):
        %from, %edge, %type, %first = db.get_out_edges_by_type_and_label(%station, ["WED"], ["MODE"], {}) : ...
        %depart = db.get_node_properties(%first, "depart") : ...
        db.yield %from, %first, %depart : ...
      }

    The body reads its arguments, query parameters, constants and other factors, and
    nothing else defined outside it, so the factor sits anywhere below what it reads and
    above the joins naming it, and two equal factors are one. Its ops have no effect but a
    raise, and the rows it makes for a key do not depend on the other keys it runs over: each
    op of its block computes a value per row, is a constant, or keeps the rows apart
    (KeepsRowsApart), and a column an op reads ahead of the rows, as db.explore_paths reads
    its end nodes, holds one value for the run.

    The op only names the dataflow. Each join runs the body for the keys no join before
    it brought, and every join naming one factor reads one table of its rows.
  }];

  let results = (outs DependentFactorType:$factor);

  // Exactly one block, taking the key and ending in a db.yield.
  let regions = (region SizedRegion<1>:$body);

  let assemblyFormat = "$body attr-dict";

  let hasVerifier = 1;
  let hasRegionVerifier = 1;

  // The only builder creates the body's block, taking one argument per key column; the
  // caller fills it and ends it with a db.yield.
  let skipDefaultBuilders = 1;
  let builders = [
      OpBuilder<(ins "::mlir::TypeRange":$keyTypes)>
  ];

  let extraClassDeclaration = [{
    // The db.yield ending the body
    Yield getBodyYield();

    // The number of key columns, the arguments of the body
    size_t getKeyCount();

    // verify()'s checks, which a join verified ahead of its factor runs itself
    ::mlir::LogicalResult verifyKeyAndYield();
  }];
}

/**
* DependentJoin
*/
def DependentJoin : TuringOp<"dependent_join", [MayRaise, DeclareOpInterfaceMethods<ConditionallySpeculatable>, AttrSizedOperandSegments, DeclareOpInterfaceMethods<ColumnCarrierOpInterface, ["getCarrySet", "getRowSource", "getCarrySetMutable", "getRegionCarrySet", "getRegionCarrySetMutable"]>, RowOrderOpInterface, KeepsRowsApart, DeclareOpInterfaceMethods<RowCostOpInterface>]> {
  let summary = "Join each row in flight to the rows a db.dependent_factor makes for its key";

  let description = [{
    A hop whose dependent side is any dataflow. `keys` are the columns of a row the
    factor reads, one per argument of its body, and `columns_to_carry` the columns the
    join repeats beside each row it makes:

      %station, %first, %depart, %arrival = db.dependent_join(%board, %prevCalling, {%arrival}) : ...

    Each input row comes out once per row its key has in the factor, in the order the
    factor made them, and the input rows keep their order. A row whose key has no row in
    the factor is dropped, as a hop drops a node with no edge. The results are the key,
    the columns the factor adds - its yield past the key - and the carry set.

    The rows of a key are those the body makes when it runs over that key alone. A join
    runs the body once for each key no join of the factor brought before, and keeps its
    rows for the rest of the run. It raises where the body raises on a key it brings.

    A join may hold a condition, which keeps the pairs it answers true for:

      %station, %first, %depart = db.dependent_join(%board, %prevCalling, {}) where({%after}) {
      ^bb0(%firstIn: !db.column<!storage.node_id>, %departIn: !db.column<!storage.nullable<i64>>, %afterIn: !db.column<!storage.any>):
        %late = db.gte %departIn, %afterIn : ...
        db.yield %late : !db.column<!storage.bool>
      } : ...

    The condition takes the columns the factor adds, then `condition_columns`, the columns
    of a row it reads: for each row of a key in the factor it sees that row beside the
    input row. It computes its answer from those alone, with constants and parameters,
    and raises on no row. A pair it answers false or null for does not come out.
  }];

  let arguments = (ins DependentFactorType:$factor,
                       Variadic<Column>:$keys,
                       Variadic<Column>:$columns_to_carry,
                       Variadic<Column>:$condition_columns);

  let results = (outs Variadic<Column>:$results);

  // No block, or one taking the factor's columns and the condition columns and ending in a
  // db.yield of the answer
  let regions = (region MaxSizedRegion<1>:$condition);

  let assemblyFormat = [{
    `(` $factor `,` custom<KeysAndCarrySet>($keys, $columns_to_carry) `)`
    (`where` `(` `{` $condition_columns `}` `)` $condition^)?
    attr-dict `:` functional-type(operands, results)
  }];

  let hasVerifier = 1;
  let hasRegionVerifier = 1;

  let extraClassDeclaration = [{
    // The db.dependent_factor the join reads the rows of
    DependentFactor getFactorOp();

    // The results holding the key, the columns the factor adds, and the carry set
    ::mlir::ResultRange getKeyResults();
    ::mlir::ResultRange getFactorResults();
    ::mlir::ResultRange getCarriedResults();

    // The db.yield ending the condition, null for a join with none
    Yield getConditionYield();

    ::mlir::LogicalResult verifyCondition();
  }];
}

/**
* Yield
*/
def Yield : TuringOp<"yield", [Pure, Terminator, ParentOneOf<["CrossProduct", "HashJoin", "Union", "Conditional", "ExplorePaths", "LazyConstant", "DependentFactor", "DependentJoin"]>]> {
  let summary = "Name the columns a region contributes to the result of the op holding it";

  let description = [{
    Terminates a factor region of a db.cross_product or a db.hash_join, naming
    the columns that factor contributes. Either op's results are the left
    factor's yielded columns followed by the right factor's. A factor must yield
    at least one column - the holder's verifier rejects an empty yield, since a
    side's row count is read from its first yielded column.

    It also terminates each branch of a db.union that has results and of a
    db.conditional, naming the rows that branch adds to them. It terminates each
    condition of a db.conditional and the hop region of a db.explore_paths too, yielding
    one boolean column: whether the row takes the branch, or which candidates of a hop
    pass its predicate. It ends the body of a db.lazy_constant with the one value it keeps,
    and the body of a db.dependent_factor with its key, then the columns it adds.
  }];

  let arguments = (ins Variadic<Column>:$columns);

  // The yielded column types vary from query to query and cannot be built from
  // a recipe, so - when present - they are spelled after the colon, as in
  // db.output. The optional group, anchored on the operands, keeps the syntax
  // total: an empty yield (`db.yield`) still parses, then the holder's verifier
  // rejects it with a clear db-level diagnostic.
  let assemblyFormat = "( $columns^ `:` qualified(type($columns)) )? attr-dict";
}

#endif // TURINGDB_JOIN_OPS
