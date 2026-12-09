# CALL subqueries in the v3 engine

Implementation plan for `CALL { ... }` subqueries in the MLIR engine. It records what the
engine had before the work, the semantics to implement, the design, and the order of the
work. Phases 1 to 3 are implemented as of 2026-09-16; section 7 records what the
implementation settled that the plan left open.

## 1. Semantics

Neo4j is the reference; openCypher 9 does not have the clause.

The body runs once per incoming row. The variables it can read are the ones the scope
clause `CALL (a, b) { ... }` names, or the ones a leading importing `WITH a, b` names.
An importing WITH holds plain variable references only, with no alias, WHERE, DISTINCT,
ORDER BY, SKIP or LIMIT. `CALL () { ... }` and a body opening on no WITH import nothing.

What the scope clause imports stays readable through the whole body: "A subsequent WITH
within the subquery cannot descope an imported variable", and a clause of the body cannot
declare an imported name again. Both rules are the scope clause's; a name imported through
a leading WITH is an ordinary projection, which an ordinary WITH below it descopes.

A returning subquery ends on RETURN. Each of its rows is appended to the input row it
came from, so the row count after the CALL is the sum over input rows of the inner row
counts, and an input row the body produces nothing for is dropped. Aggregation, DISTINCT,
ORDER BY, SKIP and LIMIT inside the body apply per input row: `RETURN x ORDER BY x.name
LIMIT 2` is a top 2 for each input row. A keyless aggregate over zero inner rows still
yields one row, `count` giving 0.

A unit subquery ends on an updating clause and has no RETURN. Every input row passes
through once, whatever the body wrote and however many rows it walked.

A returned name may not already exist in the outer scope; an imported variable can only
be returned under an alias.

`OPTIONAL CALL` keeps an input row the body produces nothing for, with the returned
columns null, exactly as OPTIONAL MATCH does. Over a unit body it does nothing: such a body
yields nothing for every input row and every row passes through whatever it wrote, so there
is no row to pad. `OPTIONAL CALL (p) { CREATE (:Audit) }` answers as the same query without
the keyword.

A body can be a UNION of queries. Each branch imports through its own leading WITH, or all
of them through the scope clause, and every branch returns the same column names. The
branches run once per input row and a UNION dedups the rows of that input row alone, so
`UNWIND [1, 1] AS x CALL { RETURN 1 AS y UNION RETURN 1 AS y } RETURN x, y` returns 2 rows.

Out of scope: `CALL { ... } IN TRANSACTIONS`.

```
MATCH (p:Person)
CALL (p) {
  MATCH (p)-[:INTERESTED_IN]->(i)
  RETURN i ORDER BY i.name LIMIT 2
}
RETURN p.name, i.name

MATCH (p:Person)
CALL { WITH p MATCH (p)-->(x) RETURN count(x) AS degree }
RETURN p.name, degree

MATCH (p:Person)
CALL (p) { CREATE (p)-[:VISITED]->(:Place {name: 'Paris'}) }
RETURN count(p)
```

## 2. What exists

### Parser and AST

The grammar recognises every shape and rejects it as not implemented:
`CALL OBRACE query CBRACE`, `CALL OPAREN CPAREN OBRACE query CBRACE` and
`CALL OPAREN callCapture CPAREN OBRACE query CBRACE` at `query/parser/CypherParser.y:979`.
`callCapture` accepts `symbol AS symbol`, which Neo4j forbids, and there is no `CALL (*)`.
The nonterminal `query` yields a `QueryCommand*` and also covers `LOAD GRAPH`, `CHANGE`,
`EXPLAIN` and the UNION stub, so the body has to be checked to be a `SinglePartQuery`.

`CallStmt` (`query/AST/stmt/CallStmt.h`) is the procedure call: an invocation, a YIELD, an
optional flag and a standalone flag. `Stmt::Kind` has no subquery kind and
`Stmt::isUpdating` decides which half of a part a clause belongs to.

`SinglePartQuery::create` (`query/AST/SinglePartQuery.cpp:17`) creates a `DeclContext` with
no parent and appends the query to `CypherAST::_queries`. `CypherAnalyzer::analyze` walks
that list, and `DBProgramGenerator::generate` throws "Multiple queries not yet supported"
when it holds more than one, so a nested query must not be registered there.

### Analyzer

Scoping is already the right shape. `DeclContext::getDecl` reads its own map and never
walks the parent (`query/AST/decl/DeclContext.cpp:30`). `CypherAnalyzer::openWithScope`
(`query/analyzer/CypherAnalyzer.cpp:340`) creates a fresh context holding one declaration
per published column and points the expression, read and write analyzers at it, so the
statements after a WITH resolve nothing the projection dropped. A subquery scope is the
same mechanism seeded with the imported declarations.

`CypherAnalyzer::analyze(const SinglePartQuery*)` at line 193 holds the per-query rules
the body needs again: `throwOnReadAfterUpdate` and the RETURN being mandatory unless the
query writes.
`ReadStmtAnalyzer::analyze(const CallStmt*)` at `query/analyzer/ReadStmtAnalyzer.cpp:151`
rejects `OPTIONAL CALL` for procedures. WITH is v3 only and is rejected under v2 at
`CypherAnalyzer.cpp:263`; subqueries follow the same rule.

### Codegen

`DBProgramGenerator::generateQueryParts` (`query/ir/codegen/DBProgramGenerator.cpp:1076`)
splits the statements at each WITH and at each cut, and `generateOptionalParts` splits
again at each OPTIONAL MATCH. Each part is generated by `generatePart` over a fresh
variable dependency graph.

OPTIONAL MATCH is the template for a correlated region, `generateOptionalMatch` at line
3851. It collects every column in scope with `collectPublishedColumns` (line 4104,
deduplicated by name and sorted), makes each an argument of a scratch block, adds a
`!db.column<ui64>` row tag argument, rebinds the scope to those arguments through
`rebindScopeKeepingWrittenEntities`, registers the tag as a bound variable under
`optionalTagName` (line 223, a backtick name no query can spell), calls `generatePart` in
the block, and terminates with `db.optional_yield` listing the inputs as the pattern left
them then the pattern's own variables. The op's results take the scope over.

WITH is the template for the inner RETURN. `generateWith` at line 3822 runs
`generateGroupAggregate`, `translateProjection`, `translateProjectionTail` (line 4230,
DISTINCT then ORDER BY then SKIP then LIMIT over every column in flight) and
`publishBoundColumns`, and emits no `db.output`.

Procedure CALL holds the uncorrelated case. `generateCall` at line 2438 checks whether the
call reads any in-flight column, and `generateCrossedCall` at line 2846 crosses the rows
of one that does not with the rows in flight.

`collectInFlightColumns` at line 1460 only takes columns bound in the current block, which
is what keeps a region's carry sets to the rows of its own step.

### db dialect

`db.optional_match` at `query/ir/dialect/db/DBOps.td:2146` and `db.optional_yield` at line
2204 are the region op and terminator to copy: one `SizedRegion<1>`, one block argument
per input column plus the trailing tag, results lined up with the yield.
`db.cross_product` and `db.hash_join` at lines 833 and 888 hold regions with no block
arguments and recover their result types from their `db.yield`s.

### Lowering

`DBLowering::lowerOptionalMatch` (`query/ir/lowering/DBLowering.cpp:1572`) maps each block
argument to the input chunk, finds the step block with `deepestOwnerBlock`, creates the
`nl.optional_buffer` there, roots the body's loops in that block by swapping `_rootBlock`,
`_innermostLoopBody` and `_innermostCardinality` and restoring them after, lowers the body
op by op with `lowerOperation`, places `nl.optional_collect` at the deepest yielded chunk
and drives `nl.optional_drain` through `buildLoopForSource`.

Every pipeline breaker hoists its state to the function entry block, and every site says a
correlated form would hoist into its enclosing loop body instead: limit handles in the
pre-scan at line 814, `lowerSort` 2023, `lowerRemoveDuplicates` 2090, `lowerCount` 2127,
`lowerAggregate` 2220, `lowerGroupAggregate` 2314, `lowerCollect` 2432,
`lowerShortestPath` 2497, `lowerUnwindCollect` 2561, `lowerCallProcedure` 2656. The limit
pre-scan walks the whole function, nested regions included, and `detectTopKFusion` runs
ahead of it.

### Runtime

The translator already resets a state op per step of the loop whose body holds it:
`translateLimit` at `query/ir/exec/NLTranslator.cpp:2463` says "once at function
scope for a top-level LIMIT, per enclosing step for a nested one", and `translateSortBuffer`
at line 2701 empties its buffers each time its block runs. `nl.optional_buffer`,
`nl.optional_collect` and `nl.optional_drain` (`query/ir/dialect/nl/NLOps.td:2561`) are the
working example of per-step state: `NLOptionalState` at `query/ir/exec/NLProgram.h:3364`
borrows the step's input chunks, keeps one matched flag per input row and one buffer per
yielded column, `runOptionalReset` at `NLExecutor.cpp:5599` clears it and lays the tag out
as 0..n-1, and `runOptionalDrainLoop` at line 5639 re-chunks the matched rows then pads
the missed ones.

## 3. Design

### Front end

Add `Stmt::Kind::CALL_SUBQUERY` and a `CallSubqueryStmt` holding the imported symbols, the
optional flag and the nested `SinglePartQuery*`. `Stmt::isUpdating` answers true for a body
with no RETURN that writes (`SinglePartQuery::writesToTheGraph`, which recurses through a
nested subquery), so `CypherAnalyzer::analyze(SinglePartQuery)` and `generatePartStatements`
place a unit subquery with the updating clauses and a returning one with the reading ones.
A body that only reads is the reading clause it is, and what it is told about is the RETURN
it is missing.

The parser builds the body with a constructor that creates the `DeclContext` and skips
`CypherAST::addQuery`, and rejects a body that is not a `SinglePartQuery`. A leading WITH
of the body whose items are all plain symbols is the importing form; the parser leaves it
in place and the analyzer reads it as the import list.

The analyzer, for one subquery: check each imported name resolves in the current context;
create a `DeclContext` and declare one variable per import with the outer declaration's
type and list shape; save `_ctxt`, point the three analyzers at the new context, run the
body through `analyze(SinglePartQuery)`, restore `_ctxt`; for a returning
body, declare each published name of the inner projection in the outer context and reject
a name already declared there; reject an importing WITH carrying WHERE, DISTINCT, ORDER
BY, SKIP, LIMIT or an alias; reject under v2.

### db op

```
%p2, %h2, %x = db.call_subquery(%p, %h) ({
  ^bb0(%pIn: !db.column<!storage.node_id>, %hIn: !db.column<none>, %tag: !db.column<ui64>):
    %s, %e, %et, %x, %hIn2, %tag2 = db.get_out_edges(%pIn, {%hIn, %tag}) : ...
    db.subquery_yield %tag2, {%s, %hIn2, %x} : {...}
}) {unit = false, optional = false} : (!db.column<!storage.node_id>, !db.column<none>) -> (...)
```

`db.call_subquery` is `db.optional_match` with two attributes. `input_columns` are every
column in scope, one block argument each plus the trailing row tag. The terminator lists
the tag, then the inputs as the body left them, then the RETURN columns, and the results
line up with it, the `db.optional_yield` contract. A unit subquery yields nothing, has no
results, and is not Pure, so the outer columns stay bound to the operands and the op
survives dead-code elimination.

Every in-flight column enters the region so the body's hops carry it through. A column the
scope clause does not import is bound inside under a hidden name, `` `hidden_<name>``,
which the body cannot spell and cannot collide with, and comes back under its own name.

### Codegen

`generateCallSubquery` copies `generateOptionalMatch`: collect the published columns, split
out the constants, build the scratch block and its arguments, rebind the scope with the
imports under their names and the rest under hidden names, register the tag. Inside the
block run `generateQueryParts` on the body, then for a returning body a `generateWith`-style
projection of the inner RETURN that publishes rather than outputs. Collect the published
columns again, yield inputs first then the RETURN columns, create the op, rebind the outer
scope to its results under the outer names. A unit body ends on `generateUpdates` and
yields nothing.

Codegen emits the breakers of the body as it would at top level, `db.sort`, `db.limit`,
`db.group_aggregate` inside the region, and does not choose how they run. That is the
lowering's decision, in line with the no-optimisation-in-codegen rule.

### Lowering

Two strategies, chosen by whether the region holds a pipeline breaker: a sort, skip,
limit, remove_duplicates, count, aggregate, group_aggregate or collect. A procedure call is
not one: `generateCrossedCall` crosses its rows with the rows in flight, so each row it
makes still carries the input row it was paired with, and `statementCarriesRows` classes it
with the clauses that keep the pairing.

Inline, for a body with none. This is `lowerOptionalMatch` without the buffer, collect and
drain: map the block arguments to the step chunks, root the body in the step block, lower
it, map the results to the yielded chunks. The body's hops fan the step's rows out and
carry the inputs along, which is what the rows after the CALL are. A unit body lowers the
same way and maps nothing back.

```
nl.for %p in %persons {
  %edges = nl.get_out_edges(%p, {})
  nl.for %s, %e, %et, %x in %edges {
    nl.output(%s, %x)
  }
}
```

Per row, for a body with a breaker. A new iterator `nl.each_row {%p, %h}` yields one-row
chunks of the step's input columns. The body roots in the `nl.for` over it, and every
hoist site that writes `_builder.setInsertionPointToStart(_entryBlock)` writes
`_rootBlock` instead, so a breaker's state sits in that body and the translator resets it
once per input row. Nothing in the breakers changes: a top 2 is a top 2 of one row's inner
rows, `nl.count_result` emits its one row at the body's scope so an empty count gives 0,
and a distinct dedups one row's rows. A breaker that drops its carried columns, a grouped
aggregate, gets them back through an `nl.cross_product {%p1, %h1} {yielded}` of the
one-row chunks against its emitted chunks.

```
nl.for %p in %persons {
  %rows = nl.each_row {%p}
  nl.for %p1 in %rows {
    %state = nl.sort_buffer ... top_k 2
    %edges = nl.get_out_edges(%p1, {})
    nl.for %s, %e, %et, %i in %edges {
      %name = nl.get_node_properties(%i, %nameType)
      nl.sort_collect %state, (%s, %i, %name)
    }
    %sorted = nl.sort(%state)
    nl.for %s2, %i2, %name2 in %sorted {
      nl.output(%s2, %i2, %name2)
    }
  }
}
```

Per-row driving costs one handler dispatch per input row plus one reset per breaker. The
inner traversal stays chunked over the row's own adjacency. The vectorised forms come
later as lowering specialisations of the same db op: a grouped aggregate keyed by the row
tag for an aggregating body, and a partitioned top-k for `ORDER BY ... LIMIT`.

The limit pre-scan hoists every `db.limit` handle to the entry block. A limit inside a
subquery region hoists into the region's root block, so the pre-scan has to record which
region each limit sits in.

A loop that carries a limit's handle stops once the budget is spent, and asks its source
for what the budget still needs rather than for a chunk: that count first, then twice its
last request while the body leaves the budget unspent, up to a chunk (`NLStepBudget`). Two
cases keep a loop off that rule. A loop whose rows a write takes before the limit counts
them carries no handle: `UNWIND range(1, 30) AS x CREATE (:N) RETURN x LIMIT 1` creates 30
nodes and returns 1 row. And a cross product or a distinct exploration hands rows on in an
order that moves with the steps it is fed, so the scans, unwinds and drains of a limit whose
rows reach one keep whole chunks (`nl.limit(3) whole_steps`).

The pair loop of a cross product or a hash join cuts its step to exactly what the budget
still needs. Behind a filter, a skip or a dedup that can leave the budget unspent step after
step, so there the loop keeps whole chunks and the budget only stops it
(`nl.for %a, %b in %pairs limit %h whole_steps`): `MATCH (a:A), (b:B) WHERE a.v + b.v > 100
RETURN a.v, b.v LIMIT 5` over 70,000 nodes on each side stops after one step of 65,536 pairs.

### When a write is seen

A query answers as if each clause ran one row at a time, in row order, and a CALL body or
a WHEN ran once per incoming row, each run after the one before:

- A clause sees every write of the clauses before it, for every row, and none of the
  clauses after it.
- Inside a write clause, a row reads what the rows before it wrote.
- A body's run for a row reads what its runs for the rows before it wrote.

Codegen emits that form plainly. Every write clause, and every CALL or WHEN that writes,
stands between two `db.all_rows`, which take in every row before they hand any on. A write
clause, or a body that carries its rows, also stands behind a `db.each_row`, which hands
the rows on one at a time. The `remove_unobserved_barriers` pass then drops the ones
nothing can tell from their absence:

- a `db.each_row`, when no read behind it can observe a write behind it made for another
  row, and no two writes behind it can overwrite each other;
- a `db.all_rows`, when it stands between no read and a write that read can observe, and
  between no two writes that can overwrite each other.

A read can observe a write when both touch the same thing (a property key, the nodes a scan
finds, the edges a hop finds, a bound entity) and two rows can hold the same node or edge.
Rows are known to hold different entities when their column comes straight from a scan of
the nodes in the query's own block, or from a CREATE, through filters and cuts alone. Where
that is not proved the rows are taken to repeat.

Two writes made by two ops can overwrite each other when both write one property key, or
one of them deletes, and two rows can hold the same node or edge. Creating nodes or edges
commutes with every write but a delete. One op writes its rows in row order by itself, so a
batch of `SET h.last = i` keeps the last row's value. `CALL (i, h) { WHEN i <> 2 THEN { SET
h.last = i } ELSE { SET h.last = -i } }` over the rows 1, 2 and 3 of one node runs once per
row and leaves 3.

So `MATCH (n:L) SET n.c = n.c + 1` writes in batches, and
`MATCH (n:L), (h:Hub) SET h.n = h.n + 1` applies its rows in turn and leaves `h.n` at the
number of rows. `MATCH (n:L), (h:Hub) WHERE h.state = 'free' SET h.state = 'taken'` takes
in every row first, since the WHERE belongs to the MATCH. `UNWIND $rows AS row CREATE (...)`
keeps streaming: nothing reads what it writes.

### OPTIONAL CALL

`optional = true` wraps either strategy in the existing `nl.optional_buffer`,
`nl.optional_collect` and `nl.optional_drain`: the body's yielded chunks are collected
against the tag, and the drain pads each input row nothing came back for with null in the
RETURN columns. It hands the rows on in the order of the input rows, a padded row where its
input row stands. An OPTIONAL MATCH drains the same way, unless no op past it reads the order
of its rows, as a count does not: then its matched rows leave first and the padded ones after.

## 4. Phases

Phase 1. Parser, AST and analyzer, `db.call_subquery` and `db.subquery_yield` with their
verifiers, codegen, inline lowering. Covers every unit subquery and every returning body
with no breaker.

Phase 2. `nl.each_row`, `_rootBlock` hoisting, the limit pre-scan per region, the cross
product rejoin. Covers aggregation and cuts inside the body.

Phase 3. `optional = true` over the optional buffer.

Later. Tag-keyed grouped aggregation and partitioned top-k as lowering specialisations.
`CALL (*)`.

## 5. Tests

One new test file per phase under `test/query/ir/`, on simpledb, in the
`WithMultiPartTest.cpp` harness. Expected rows are derived from the fixture when the test is
written.

```
Phase 1
  scope: a body reading a variable the scope clause did not import is rejected
  scope: a returned name already in the outer scope is rejected
  scope: an importing WITH with WHERE, DISTINCT, ORDER BY, SKIP, LIMIT or an alias is rejected
  scope: a variable the body declares and does not return is invisible after the CALL
  rows:  MATCH (p:Person) CALL (p) { MATCH (p)-->(x) RETURN x } RETURN count(x)
         equals MATCH (p:Person)-->(x) RETURN count(x)
  rows:  an input row the body matches nothing for is dropped
  unit:  MATCH (p:Person) CALL (p) { CREATE (p)-[:VISITED]->(:Place) } RETURN count(p)
         returns the Person count, and one edge per Person is written
  codegen: the region takes every in-flight column, the non-imported ones under hidden names

Phase 2
  top-k per row: RETURN i ORDER BY i.name LIMIT 2 inside gives at most 2 rows per Person
  count per row: RETURN count(x) AS degree inside gives one row per Person, 0 included
  distinct per row: RETURN DISTINCT labels(x) inside dedups within a Person only
  duplicates: UNWIND [1, 1] AS k MATCH (p:Person {name: 'Remy'}) CALL (p) { ... RETURN count(x) AS c }
              gives two rows, not one
  nesting: a subquery inside a subquery, and an OPTIONAL MATCH inside a subquery

Phase 3
  OPTIONAL CALL keeps the Persons the body matched nothing for, with null returned columns
```

## 6. Open points

Whether the scope clause keeps accepting `a AS b`, which the grammar allows and Neo4j does
not.

Whether an inner `RETURN p.name` without an alias is accepted. A WITH requires the alias
today, and treating the inner RETURN as a WITH inherits that.

Whether `TrimUnreadColumns` should trim the carry sets inside the region. It does not
descend into `db.optional_match` today, so an untrimmed region is the existing behaviour.

## 7. What the implementation settled

The block arguments are every column in flight, imported or not, in both forms. The
imports are bound in the body under the declarations the body's own `DeclContext` holds
for them. A body carrying its scope binds every input under a hidden name too,
`` `hidden_<name>``, that no clause can spell; a body run per row binds the imports
alone, since the lowering re-attaches the row. A barrier inside the body appends the hidden
columns to what it publishes (`appendHiddenColumns`), which is how a WITH in the body keeps
the input rows beside what it projects.

The op carries three unit attributes. `unit` is a body with no RETURN: no results, the
rows in flight stay the operands. `carries_scope` is a body none of whose clauses
aggregates, sorts, cuts, dedups or runs a SHORTESTPATH
(`DBProgramGenerator::subqueryCarriesRows`): a returning one yields the inputs as its rows
left them, read off the hidden names, then the RETURN columns, and either lowers in place.
Without it the body runs one input row at a time, a unit one writing over one row per step;
a returning one yields the RETURN columns alone and `lowerSubqueryPerRow` drives it through
`nl.each_row`, hoists its accumulators and limit handles into the row loop, and crosses the
row's one-row chunks with what the body yielded. `optional` wraps either in the optional
buffer, collect and drain; the body carries the row tag itself only when it carries the
scope over input rows it has. It is set for a returning body alone
(`optional = returning && subquery->isOptional()`): OPTIONAL over a unit body is accepted
and does nothing, since there is no row it yields for the drain to pad.

Every pipeline breaker now hoists its state to `_rootBlock` rather than `_entryBlock`, which
is the entry block at top level and the row loop's body inside a per-row subquery. The
limit pre-scan became `hoistLimitHandles`, run once at function level for the limits held
by no per-row body and once per per-row body for its own.

The importing WITH is the body's leading WITH when the CALL has no scope clause; the
analyzer reads its items as the import list and then analyzes it as an ordinary WITH.
`CALL () { ... }` and a body opening on no WITH import nothing. A returned name already in
the outer scope is rejected. A returning subquery after an updating clause of the same
part is rejected by the read-after-update rule when its body goes to the graph for rows,
which is what the buffered write above it would be invisible to: a body holding a MATCH, a
procedure call, a SHORTESTPATH, a LOAD CSV or a vector search, or a nested subquery whose
own body holds one (`Stmt::readsTheGraph`). A body that only writes is kept, since there is
no read for the write to hide from: `CREATE (n:A) CALL { CREATE (m:B) RETURN m } RETURN n,
m` runs. So is a body that merges, since a MERGE matches the buffered writes as well as the
graph. A WITH between the write and the subquery lifts the rule either way.

Tests: `CallSubqueryTest.cpp` (carrying bodies and scoping), `CallSubqueryWriteTest.cpp`
(unit bodies), `CallSubqueryPerRowTest.cpp` (aggregation, ORDER BY, SKIP, LIMIT and
DISTINCT per input row), `CallSubqueryOptionalTest.cpp`, `CallSubqueryCodegenTest.cpp`.

A barrier of the body carries the imports it does not project: `carrySubqueryImports`
appends each of them to the projection as a bare variable item, so they ride the barrier
the way its own items do, a cut keeps them with the rows it keeps and a dedup reads them
beside the rest of the row. This holds because an import has one value per invocation, so
it tells no two rows of that invocation apart. The one barrier it stops at is a reduction
over no grouping key: carrying the import would key the reduction, and a keyed reduction
over no row reports no group where a keyless one still reports its single row.

Past that barrier, and past a NEXT segment, the analyzer declares the import again in the
new scope under the body's own declaration (`CypherAnalyzer::redeclareDroppedImports`)
and records it on the WITH or the segment. Both barriers only occur in a body run one
input row at a time, where an import holds one value for the whole run, as Postgres's
correlated parameter of a subplan does. The code generator reads each argument of such a
body through a `db.row_constant` at its top, so an import is a constant there: nothing
carries it, and an op reading it per row has it laid out over its own rows. Each body
records its constant imports (`_runConstants`), and a barrier binds the ones it declared
again from there. Tests: `PerRunImportTest.cpp`.

Tested against the 21 examples of Neo4j's CALL subquery manual page on its own dataset.
Every example whose other features the engine has returns Neo4j's rows, and each example
the page marks as rejected is rejected. The rest need `CALL (*)`, conditional
`WHEN ... THEN`, `REMOVE`, `range()` or `rand()`, none of which is about subqueries.

A body that is a UNION always runs one input row at a time. Its codegen is a `db.union`
with results inside the body, each branch ending in a `db.yield`; the lowering collects
every branch into one `nl.row_buffer` and the rest of the body lowers into the loop over
`nl.row_drain`.

The branches of a UNION or a WHEN may return different types in one column. Each row then
keeps the type its branch returned, as Neo4j answers it: `RETURN 1 AS x UNION ALL RETURN
2.5 AS x` returns the integer 1 and the float 2.5. The column holds the type the branches
agree on, a list of tagged cells for lists of different elements, and `!storage.any`
otherwise. A null takes the type of the other branches, a node or an edge included. The
lowering picks the type once every branch is lowered (`DBLowering::unionResultType`) and
converts each branch before the dedup the branches share, a scalar through `nl.to_any`.
CASE and coalesce follow the same rule (`selectedValueElement`).

A property holds one type, so a value whose type varies per row also has a common type
(`Expr::getCommonType`): the type all its values convert to without loss, Double for an
integer beside a float, and Any when there is none. SET, CREATE and MERGE create a property
with that type, and codegen converts the value to it before the write
(`DBProgramGenerator::assignedColumn`), as SQL casts a value to the column it is assigned to.
A value with no common type creates no property. SET writes it to an existing property and
checks each row against the property's type.

A body can be a WHEN: `CALL (p) { WHEN p.age > 60 THEN { ... } WHEN ... ELSE { ... } }`.
For each input row the first branch whose predicate is true runs, a null predicate counting
as false, and the ELSE branch runs when none is. With no ELSE and no predicate true the row
is dropped, or padded under OPTIONAL CALL. Every branch returns the same columns, or none.
A standalone `WHEN ... THEN ... ELSE` query is the same body with no CALL around it. The
body is a `db.conditional` whose regions alternate predicate and branch, each ending in a
`db.yield`. A WHEN whose branches carry their rows runs over the rows of a step at once, a
write in a branch included, unless one of its reads can observe one of its writes made for
another row: it then runs once per row, as "When a write is seen" says. Any other WHEN
runs one input row at a time. A branch carries
its rows when it is a single query a CALL would run carrying its scope (`bodyCarriesRows`).
The rows then enter each region as its arguments (`carries_scope`), and the lowering
computes each predicate over the rows no earlier branch took, as `db.lazy_case` does. It
roots a branch in an `nl.for` over `nl.all_rows` of the rows its predicate held for, and a
branch of a WHEN run per row in an `nl.for` over `nl.each_row` of that row. A branch no row
takes therefore does not run, and an aggregate in it produces no row. A computation over
constants alone goes into that loop too, so
`WHEN k = 0 THEN RETURN 0 AS r ELSE RETURN 10 / k AS r` divides by no zero. The branches
collect into one `nl.row_buffer`, as a UNION body does. In a WHEN that carries its rows each
row is collected beside the tag of its input row (`nl.row_tags`), and the drain hands the
rows on in the order of the input rows, whichever branch returned them. A WHEN with an ELSE
whose branches each hand every row they take back once needs neither: each predicate
filters the rows, each branch computes over the rows it took, and one `nl.case_merge` per
returned column puts the values back where the rows stand. A branch can return
an entity a MERGE wrote: each branch yields its pending mask, `false` in a branch that did not
write it. A column one branch created and another did not gets a mask too, `true` in each
branch that created it. A UNION can combine a WHEN, in braces, with another WHEN or any
other query: `{ WHEN ... } UNION { WHEN ... }`, and a WHEN branch can be a UNION or a WHEN.

A body is a `RegularQuery` (`query/AST/RegularQuery.h`): a `SinglePartQuery`, or a
`UnionQuery` or a `ConditionalQuery` whose branches are regular queries again. The top
level, a CALL, a NEXT segment, EXISTS, COUNT and COLLECT all hold one, and every `{ }`
holding a query takes the same ones: a single query, a UNION, a WHEN or a NEXT chain. The analyzer reads a
body through `analyzeSubqueryBody` and the code generator through `generateSubqueryBody`.
Each single query of a body, and each WHEN, holds the declarations it imports
(`RegularQuery::getImportDecls`), and the code generator binds them to the row the body
runs for. A branch that is a UNION or a WHEN of its own nests its `db.union` or
`db.conditional` in the region of the branch holding it.

`CALL (*) { ... }` imports every variable in scope: the analyzer fills the import list from
the scope's named declarations (`CypherAnalyzer::importEveryVariable`), and the body then
reads them as it reads what a scope clause names. `FOREACH (x IN list | updates)` is parsed
as `CALL (*) { UNWIND list AS x updates }` (`ParserUtils::createForeach`), a unit
subquery: the rows pass through, and nothing the body declares is visible after it. The
body takes updating clauses only, FOREACH included. Tests: `ForeachTest.cpp`,
`CallSubqueryImportEverythingTest.cpp`.

Still open: the vectorised forms of section 4, and trimming inside the region. The scope
clause alias is settled: the grammar rejects `CALL (t AS teams)`, as Neo4j does.
