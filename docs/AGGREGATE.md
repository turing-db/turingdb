# Aggregation — implementation study

Background research for implementing **grouped (`GROUP BY`) aggregation** in TuringDB.
This document is the literature / systems study: how the operator works, the design
space, and what ClickHouse, Kùzu, and Neo4j actually do. The closest existing analog
in our engine (a multi-row pipeline breaker) is [`ORDER_BY.md`](ORDER_BY.md). Section 10
lists the techniques of other engines that TuringDB's group-by does not use yet.

Scope: in-memory, column-oriented, chunk-at-a-time execution — the regime TuringDB
operates in.

---

## 1. What an aggregation operator does

A grouped aggregate maintains a map `grouping-key → aggregate-state` and, for each input
row, finds or creates the group and folds the row into its state. Every engine decomposes
each aggregate function into four primitives, and this decomposition governs everything
that follows (parallelism, spilling, mergeability):

- **init(state)** — zero the accumulator.
- **update(state, value)** — fold one input value (the hot path).
- **merge(stateA, stateB)** — combine two *partial* states for the same key.
- **finalize(state) → value** — produce the output cell.

Functions split by how much state `merge` needs — the Gray et al. data-cube taxonomy,
which directly sizes the state struct:

| Class | Examples | State | Mergeable? |
|---|---|---|---|
| **Distributive** | `COUNT`, `SUM`, `MIN`, `MAX` | one value | yes — `merge` is the same function |
| **Algebraic** | `AVG`, `STDDEV` | fixed-size tuple of distributive sub-aggregates | yes — via the tuple |
| **Holistic** | `MEDIAN`, `PERCENTILE`, exact `COUNT(DISTINCT)` | unbounded (full multiset) | no bounded state — need a per-group set or an approximate sketch (HyperLogLog, t-digest) |

Two consequences worth internalising:

- **`AVG` must be carried as `(sum, count)`** and divided only at `finalize` — pre-divided
  averages cannot be merged.
- **Design `merge` in from day one**, even for a single-threaded first implementation. It
  costs nothing now and is the difference between "extends to parallel / partitioned
  aggregation" and "rewrite." Holistic aggregates are the category that breaks a
  fixed-width-blob state assumption; plan for them as a separate path.

---

## 2. The two foundational strategies: hash vs. sort

| | **Hash aggregation** | **Sort aggregation** |
|---|---|---|
| Cost | O(n), random memory access | O(n log n) sort + O(n) linear pass, sequential access |
| Live state | O(#groups) — whole table resident | O(1) — only the current run's group |
| Wins when | low / moderate group cardinality (large fold factor) | high cardinality, tight memory, **or input already sorted on the key** |
| Output order | unordered | sorted on the grouping key (a free `ORDER BY`) |
| Spilling | needs partitioning to spill cleanly | external merge-sort, entirely natural |

The empirical rule (Müller/Sanders/Leis, *Cache-Efficient Aggregation: Hashing Is
Sorting*[^hashissort]): hashing wins when the *distinct/total* ratio is low (lots of
collapsing); the gap shrinks as cardinality rises and reverses under memory pressure or
when output must be ordered. They further prove the two have identical cache complexity in
the external-memory model and build one framework that starts hashing and falls back to
sorting.

**Implication:** hash is the right default; sort-based aggregation is best kept as a
*specialization* for input already ordered on the grouping key, where it degenerates to a
streaming O(n) pass with O(1) state and no hash table. That special case is Neo4j's
`OrderedAggregation` (§9) and ClickHouse's `optimize_aggregation_in_order` (§7).

---

## 3. Parallel strategies

Three ways to parallelize, differing entirely in how they handle the cross-thread merge:

- **(a) Partitioned / radix.** Partition rows by hash of the key into P partitions; equal
  keys always hash identically, so each partition owns a disjoint key-space and one thread
  aggregates it to completion with **no cross-thread merge of the same key**. Scales to high
  thread counts and high cardinality; risks are **skew** (a hot partition overloads one
  thread) plus the shuffle cost. Also what makes spilling clean — a partition evicts and
  finalizes independently.
- **(b) Partial (thread-local) pre-aggregation + merge.** Each thread folds its input into a
  private table, then a second phase merges the partials. Contention-free, and *extremely*
  cheap at low cardinality (each small table absorbs almost everything). Downside:
  **memory blow-up at high thread × high cardinality** — every thread materialises a
  near-full table (a 2025 analysis measured ≈39 GB thread-local vs ≈5 GB partitioned at 48
  threads / 100M keys[^ghtsb]).
- **(c) Shared global table with atomics / latching.** One table, per-slot atomic updates.
  Memory-optimal; when purpose-built it is competitive with or better than partitioning at
  *low* cardinality, but suffers contention on hot groups and resize stalls[^ghtsb].

No single method dominates — it is a function of cardinality and skew. High cardinality with
skew → partitioning is the safe fallback. This is why modern systems went adaptive.

---

## 4. The modern convergence: adaptive two-phase

HyPer, Umbra, and DuckDB independently land on the same design, and the adaptivity is
largely **emergent from a fixed-size thread-local table acting as a cache/filter**[^morsel][^duckdb-agg]:
phase 1, each thread pre-aggregates into a small, cache-resident table; when it fills, it
flushes into radix partitions and resets. Phase 2 finalises partitions independently in
parallel.

- **Low cardinality** → the small table catches the heavy hitters, most rows collapse
  locally, little spills; also **skew-resistant**, because hot keys are pre-collapsed by
  every thread before partitioning.
- **High cardinality** → the table constantly overflows and the scheme degrades gracefully
  to pure partitioning.

DuckDB makes the switch concrete: thread-local until a thread's table crosses a fixed entry
limit (reported ≈10k — a version-specific tunable, not an invariant), then partitioned mode;
it also *abandons* the probe table when it detects pre-aggregation is not reducing[^duckdb-agg].
Umbra/Umami make the cardinality tiers explicit (local → larger-local / global → partition →
spill).

---

## 5. The hash-table micro-design (industry consensus)

DuckDB, Kùzu, and ClickHouse independently converged on the same structure:

- **Open addressing + linear probing** — contiguous, cache-friendly, no per-entry allocation.
- **Salted / fingerprinted slots** — store a few bits/bytes of the hash *inline in the slot*
  and compare the tag before dereferencing the payload; rejects the vast majority of negative
  probes with no cache miss. Kùzu packs a **7-bit fingerprint + 57-bit pointer** into one
  `uint64_t`[^kuzu-src]; DuckDB uses 1–2 salt bytes[^duckdb-agg].
- **Payload row = `[key columns | packed aggregate states | cached hash]`** — a *row-oriented*
  record inside the otherwise columnar engine, because the aggregate state is the hot object
  and you want key + state on one cache line. Caching the hash in the row lets a **resize
  reallocate only the slot array without rehashing**.
- **Vectorized / batch probing** — hash a whole chunk, gather salts, compare tags, then apply
  updates. Hides memory latency by overlapping independent probes; fits a fixed-chunk model
  directly.

---

## 6. Spilling / out-of-core

Out-of-core aggregation piggybacks on partitioning: partition boundaries are independent, so
a partition spills and finalises without touching others. DuckDB over-partitions (more
partitions than threads) so any one partition likely fits in phase 2, and recursively
repartitions any that does not; thread-local tables are not resized — when full they reset and
unpin pages, letting the buffer manager decide what spills[^duckdb-ext]. Sort-based
aggregation spills even more naturally (external merge sort), the classic reason to keep a
sort path for high-cardinality, memory-starved queries.

---

## 7. ClickHouse

Verified against `master` source. The design centres on the `Aggregator` class plus the
`IAggregateFunction` state protocol.

- **~50 specialised hash-table variants** (`AggregatedDataVariants`) chosen at runtime from
  the key types: directly-addressed arrays for `key8`/`key16` (256 / 65 536 slots, no hashing,
  no collisions); CRC32-hashed open addressing for `key32`/`key64`; a 5-way length-dispatched
  `StringHashMap` (short strings become register-width integer keys); bit-packed multi-key
  `keysN`; a `serialized` universal fallback; and crucially **`low_cardinality_*`**, which
  groups on dictionary *indices* rather than strings. Philosophy: **match the physical table
  to the key** so the common case hits a branchless array or a register-width probe.
- **Two-level hash table** — 256 buckets keyed on the **top 8 bits** of the hash (high bits,
  to decorrelate from the low-bit slot index). A thread starts single-level and converts once
  it crosses `group_by_two_level_threshold` (100 000 keys / 50 MB). Two-level is the
  prerequisite for both **contention-free parallel merge** (bucket *b* holds disjoint keys
  across all threads → one thread merges each bucket) and **bucket-by-bucket spilling** (only
  ≈1/256 resident at once).
- **Aggregate states + combinators** — the elegant core. `IAggregateFunction` defines state as
  a fixed-footprint blob (`create`/`add`/`merge`/`serialize`/`insertResultInto`); all
  aggregates in a query pack their states **contiguously in one arena allocation** at fixed
  offsets. Combinators (`-If`, `-Array`, `-Map`, `-State`, `-Merge`, …) are decorators over that
  interface. The payoff: **the intermediate state is one unified representation** serving
  per-thread merge, disk spill, network transfer, *and* `AggregatingMergeTree` / projection
  pre-aggregation — one concept, not four[^ch-combinators].
- **Vectorization** — columnar batches (65 536 rows), batch entry points (`addBatch`,
  `addBatchSinglePlace`, `addBatchLookupTable8`, which skips hashing for 8-bit keys), hardware
  CRC32, and optional JIT-compilation of the combined `add` of all aggregates into one
  function.

---

## 8. Kùzu (KuzuDB)

Blog offline (Kùzu Inc. wound down in 2025); claims re-verified against GitHub `master`. The
most architecturally relevant system here — a vectorized columnar *graph* engine.

- **Vectorized, pull-based, morsel-driven parallel.** Aggregation is a **sink** that terminates
  its pipeline, split across **three** operators: `HashAggregate` (thread-local partial),
  `HashAggregateFinalize` (which is *also a source* — that is what lets finalize parallelise),
  and `HashAggregateScan`. This three-op split mirrors a `sort_buffer` / `sort_collect` / `sort`
  decomposition — external validation of the pipeline-breaker shape TuringDB already uses for
  `ORDER BY`.
- **Hash table** — `[groupKeys… | aggStates… | hash]` payload rows in a row-major
  `FactorizedTable`, plus a slot array of 7-bit-fingerprint + 57-bit-pointer tagged
  `uint64_t`s, `checkFingerprint()` fast-reject, linear probing (§5)[^kuzu-src].
- **Factorization × aggregation** (the graph-critical technique): Kùzu represents many-to-many
  join intermediates as a *factorized* (Cartesian-product-of-vector-groups) representation, and
  threads a per-row **multiplicity** through `append`/`updateAggStates`, with specialised update
  kernels per flat/unflat combination of key vs value vector — so it aggregates over compressed
  intermediates *without flattening* the m×n explosion. A 2-hop neighbourhood of size k² is
  aggregated from `k + k` stored values instead of k² rows[^kuzu-cidr].
- **Distinct aggregation** — each distinct aggregate gets its *own* hash table keyed on
  `(groupKeys…, distinctValue)`; only first-seen values update the real state.
- **Parallel** — fixed-size per-thread table → radix-partition on the **MSB of the hash** →
  lock-free MPSC per-partition queues → each partition finalised by whichever thread wins its
  `try_lock` (no cross-partition contention, since same key → same partition).

---

## 9. Neo4j — Cypher semantics & operators

The system to match on **semantics** (OpenCypher) rather than mechanism.

### 9.1 Semantics (the part an OpenCypher engine must replicate exactly)

- **There is no `GROUP BY` clause.** The grouping key is *inferred* from each `RETURN`/`WITH`
  projection: **every projected expression that does not contain an aggregate becomes part of
  the grouping key; every one that does contain an aggregate is an aggregation.** In
  `RETURN a, b, count(*)`, the key is `(a, b)` and one row is emitted per distinct `(a,b)`.
  `WITH` groups identically — that is how aggregation chains[^neo4j-agg].
- **The mixed-expression rule** (Neo4j error `42I18`): inside an aggregating projection, only a
  bare variable / property access / map access counts as an implicit grouping key. `n.a +
  count(*)` is legal (`n.a` is a key); `n.a + n.b + count(*)` is **rejected** because `n.b` is
  not itself projected. The fix is to project the compound key in a preceding `WITH`[^neo4j-42i18].
- **Empty-input rules split on whether a grouping key is present.** A *bare* aggregate over zero
  rows still emits one row (`count`→0, `sum`→0, `collect`→[], but `avg`/`min`/`max`→null). A
  *grouped* aggregate over zero rows emits **no rows** — the engine refuses to invent a null
  key[^neo4j-zero].
- **DISTINCT operates inside an aggregate** (`count(DISTINCT x)`, `collect(DISTINCT x)`),
  distinct from `RETURN DISTINCT` (whole-row dedup). `count(*)` counts every row incl. nulls;
  `count(expr)` counts non-nulls only; `collect` drops nulls; nested aggregation is disallowed.

### 9.2 Operators & runtimes

- **`EagerAggregation`** — hash-based, a pipeline breaker: buffers the whole grouping map before
  emitting. **`OrderedAggregation`** — *not eager*: streams when input is already sorted on the
  key, holding only the current group's state. The planner picks ordered when an index or prior
  sort delivers the order for free; a related rewrite lets `min()`/`max()` skip aggregation
  entirely by reading the first/last index entry. Mirrored by `Distinct` / `OrderedDistinct`[^neo4j-ops].
- **Grouping structure** — hash map from grouping-key tuple → per-function accumulator
  (`count`→counter, `avg`→(sum,count), `collect`→growing list); `OrderedAggregation` keeps only
  the current group + last-seen key.
- **Runtimes** — interpreted (pull) → slotted (pull, fixed register offsets) → **pipelined**
  (default Enterprise, push-based, fused operators exchanging ~100–1000-row morsels,
  single-threaded per task) → **parallel** (multi-threaded pipelined, read-only). Aggregation is
  a hard pipeline break in all of them; the standard morsel-driven strategy is thread-local
  partial tables merged at the break[^neo4j-runtime].

---

## 10. Techniques TuringDB does not use yet

Sections 1 to 9 are the study the engine's group-by was built from. This section lists what
other engines do that TuringDB's group-by and `collect` do not, as of 2026-12-05. Every "TuringDB
today" cell was checked against the source, or against the lowered program of the query it
quotes.

What the engine has: `NLGroupHashTable::chooseTable` picks one table per group-by from the
shapes of its keys, as ClickHouse picks a variant (§7).

| Keys | Table |
|---|---|
| none | one group, no table |
| fixed-width values that pack into 1 or 2 bytes | an array of 256 or 65,536 groups, indexed by the packed key |
| fixed-width values that pack into 8, 16 or 32 bytes | open addressing with linear probing; the cell holds the packed key |
| one string | open addressing; the cell holds the hash and a view of the bytes |
| anything else | the key serialised to bytes; a string, list or map key is numbered first, and the key holds the number |

A packed key holds each value at the full width of its type, 8 bytes for a node ID or an
integer, and one bit for each nullable key. A row whose packed key equals that of the row
before it takes that row's group without a probe. A table is kept at most half full and doubles
when it passes that. The group-by runs on one thread.

### 10.1 Smaller keys

| Technique | Who does it | TuringDB today |
|---|---|---|
| One lookup for a chunk whose keys are all constant | ClickHouse `optimize_group_by_constant_keys`, DuckDB `TryAddConstantGroups` | Only for a key the compiler proves constant. A key that holds one value at run time is hashed for every row |
| Drop a key that the other keys determine | ClickHouse `optimize_group_by_function_keys`, Postgres `remove_useless_groupby_columns` | Not done. `RETURN p, p.name, count(f)` groups on 2 keys |
| Pack each key into the bits its range needs | Velox value IDs and `kNormalizedKey`, DuckDB compressed materialization | Not done. Each value keeps its full width |
| Index an array by the key | Velox `kArray`, DuckDB `PhysicalPerfectHashAggregate`, ClickHouse `key8` and `key16` | Only for keys that pack into 1 or 2 bytes |
| Group on dictionary codes | DuckDB `TryAddDictionaryGroups`, ClickHouse `LowCardinality` | Not done. `RETURN type(r), count(*)` groups on the name of the type, a string written for every row |
| Hold a short string key in the cell | ClickHouse `StringHashMap` | The cell holds a view. A probe whose hash matches follows the view to compare the bytes |

- **Constant keys.** ClickHouse documents its setting as "Optimize GROUP BY when all keys in
  block are constant", and it is on by default[^ch-groupby]. DuckDB takes its path when every
  group column of a chunk is a constant vector: it hashes one row, finds the group once and
  gives every row of the chunk that group's state[^duckdb-aht]. Both need every key to be
  constant; neither drops one constant key out of several. In TuringDB, codegen leaves out a
  grouping key computed from literals and parameters alone (`yieldsConstantColumn`). In
  `MATCH (a:Person {name: $name})-[:KNOWS]->(b) RETURN a, count(b)`, `a` is the same node in
  every row when one person has that name, and every row is still packed and hashed.
- **Keys the other keys determine.** ClickHouse documents its setting as "Eliminates functions of
  other keys in GROUP BY section", on by default[^ch-groupby]. Postgres removes the GROUP BY
  columns that other GROUP BY columns determine through a unique index over NOT NULL columns, a
  primary key in the usual case, which saves sorting or hashing them[^pg-groupby]. The Cypher
  shape is a node beside its own properties: in
  `MATCH (p:Person)-[:KNOWS]->(f) RETURN p, p.name, count(f)`, `p` determines `p.name`. TuringDB
  groups on both. The key is then a node ID and a string, which no packed table takes, so the
  group-by serialises a key for every row. With `p` alone the key is 8 bytes. `id(n)` and
  `labels(n)` beside `n`, and `type(r)` beside `r`, are the same case.
- **Range packing.** Velox's `VectorHasher` tracks the range and the distinct values of each key
  column. A value ID is `value - min`, or a consecutive number given to each distinct value,
  which also covers strings. In `kNormalizedKey` mode the IDs of all the key columns are
  combined into one 64-bit key, `valueId(col0) + valueId(col1) * multiplier1 + ...`[^velox-ht].
  DuckDB does it in the optimizer: a projection under the aggregate narrows each GROUP BY key
  from its statistics, an integer to the smallest type that holds its range and a string of
  bounded length to an unsigned integer. The inputs of the aggregates are left as they
  are[^duckdb-cm]. In TuringDB three nullable integer keys pack into 25 bytes, 8 for each value
  and 1 for the null bits, and take the 4-word table. If every value is below 1,000, the three
  need 30 bits. A key that holds one value at run time has a range of 1, so range packing
  spends on it at most the bits that stand for NULL: it also covers a constant key among
  several, which the two paths above do not.
- **Array indexed by the key.** Velox describes its `kArray` mode as "Direct array lookup". It is
  used when the product of the ranges, or of the distinct counts, of the key columns is under
  2 M entries[^velox-ht]. DuckDB plans a `PhysicalPerfectHashAggregate` when the keys are
  integers with min and max statistics and the bits they need together fit in
  `perfect_ht_threshold`, 12 by default, so an array of 4,096 entries. The index is each key's
  `value - min + 1` shifted into its own bits, and 0 stands for NULL[^duckdb-perfect]. Gaffney
  and Patel put perfect hash functions into DuckDB and measured 3.1 times end to end on
  aggregate queries[^phf]. Building one needs all the keys first[^ghtsb]. TuringDB indexes an
  array only when the keys pack into 1 or 2 bytes. A node ID is below the number of nodes the
  graph has allocated (`GraphReader::getTotalNodesAllocated`), so the range of a node key is
  known without statistics.
- **Dictionary codes.** DuckDB takes this path for one group column that arrives as a dictionary
  vector from storage. It looks each dictionary entry up once and keeps the group of each entry,
  under the dictionary's id, from one chunk to the next. A row then reads its group at its
  dictionary offset. The path is taken when the dictionary has under 20,000 entries, or, for a
  dictionary without an id, under half the rows of the chunk[^duckdb-aht]. ClickHouse's
  `low_cardinality_*` variants group on dictionary indices (§7). In TuringDB an edge type and a
  label set are stored as IDs, and `type(r)` writes the name of the type for every row:
  `MATCH (p:Person)-[r]->(f) RETURN type(r), count(*)` groups on one string per edge. The ID is
  the dictionary code, and the name can be read once per group. The serialised table does number
  the values of a string, list or map key as it meets them (`NLNumberedKey`), but by hashing the
  bytes of each value, except where a row holds the view of the row before it.
- **Short strings in the cell.** ClickHouse's `StringHashMap` picks a sub-table by the length of
  the key. Strings of 1 to 8, 9 to 16 and 17 to 24 bytes "are stored as numbers" of 64, 128 and
  192 bits, and a longer one as a view with its saved hash[^ch-stringhash]. TuringDB's string
  table holds the hash, the group and a view of the bytes for every key, 32 bytes a cell. A
  probe compares the hash first and follows the view when it matches.

### 10.2 No hash table

| Technique | Who does it | TuringDB today |
|---|---|---|
| Aggregate rows that arrive grouped by the key (§2) | Neo4j `OrderedAggregation`, ClickHouse `optimize_aggregation_in_order` | Not built |
| Read a node's degree instead of its edges | Neo4j `GetDegree`, Kùzu's multiplicities (§8) | Only a count over a whole node scan is answered without reading rows (`count_from_metadata`) |

- **Ordered aggregation.** The operator holds the state of one group and emits it when the key
  changes. It needs no table, and a `LIMIT` above it stops the scan early. The most common
  graph aggregation groups by the source of a hop, as in
  `MATCH (n:Person)-->(m) RETURN n, count(m)`. In TuringDB the out-edges of a node are one span
  of a datapart (`EdgeIndexer::getNodeOutEdges`), and a hop writes the spans of its source nodes
  in turn, one datapart after the other (`GetOutEdgesIterator::nextValid`). So the rows of a
  hop are grouped by source inside a datapart, and a node with edges in 3 dataparts has 3
  runs. The group-by uses this today only to skip the probe of a row that repeats the key of
  the row before it.
- **Degree.** In Neo4j, `size((n)-[]-())` shows in the profile as `GetDegree(n,None,BOTH)` and
  `size((n)-[:ACTED_IN]->())` as `GetDegree(n,Some(ACTED_IN),OUT)`. The knowledge base says of
  it: "we do not actually perform a traversal of relationships from `(n)` but rather consult
  the degree value stored with the given node"[^neo4j-degree]. Current Neo4j writes the pattern
  `COUNT { (n)-->() }`. In TuringDB `MATCH (n:Person) RETURN n, COUNT { (n)-->() }` lowers to a
  hop and a tally of every edge. The size of the span `getNodeOutEdges` returns is the node's
  out-degree in that datapart, before deleted edges are taken out.

### 10.3 Collect and the aggregate functions

| Technique | Who does it | TuringDB today |
|---|---|---|
| Run a collect idiom as the aggregate it stands for | ClickHouse `any` and `groupArray(max_size)`, DuckDB `any_value`, `min(arg, n)` and `arg_min(arg, val, n)` | No pass. The list is built for every group, then read |
| Collect then UNWIND as one op | | `db.unwind_collect` and `nl.unwind_collect` exist and run, but nothing creates them |
| Percentile by selection | ClickHouse `quantileExact` | The values of each group are sorted in full |

- **Collect idioms.** Cypher has no arg-min, no bounded collect and no window function, so a
  query spells them with a list.

  | Cypher | What it asks for | Elsewhere |
  |---|---|---|
  | `head(collect(x))` | the first non-null `x` of the group | ClickHouse `any(x)`, DuckDB `any_value(x)` |
  | `collect(x)[..k]` | the first `k` of them | ClickHouse `groupArray(k)(x)` |
  | `size(collect(x))` | `count(x)` | |
  | `head(collect(x))` after an `ORDER BY y` | the `x` of the row with the smallest `y` | DuckDB `arg_min(x, y)`, and `arg_min(x, y, n)` for the `n` smallest |

  ClickHouse's documentation relates the first two: "`groupArray(1)(x)` is equivalent to
  `[any(x)]`"[^ch-grouparray]. DuckDB's `arg_min(arg, val, n)` "returns a `LIST` containing the
  `arg` expressions for the bottom `n` rows ordered by `val` ascending"[^duckdb-aggfn]. Each of
  these keeps a bounded state per group, where the list holds every value of the group. In
  TuringDB `WITH p, collect(f.name) AS names RETURN head(names), size(names)` lowers to
  `nl.collect`, and the two functions read the list it built.
- **Collect then UNWIND.** `WITH k, collect(x) AS xs UNWIND xs AS y`, where only the UNWIND
  reads `xs`, returns the rows grouped by `k`. `db.unwind_collect` emits one row for each
  collected value and never builds the list. The op verifies, lowers to `nl.unwind_collect` and
  runs (`runUnwindCollectLoop`). No codegen path and no pass creates it, so the query above
  lowers to `nl.collect` followed by `nl.unwind`.
- **Percentile by selection.** A percentile reads one position of the sorted values of a group,
  or two adjacent ones when it interpolates. ClickHouse's `quantileExact` gets there with a
  partial sort: "all the passed values are combined into an array, which is then partially
  sorted"[^ch-quantile]. Selection costs O(n) where a sort costs O(n log n). In TuringDB
  `percentileCont` and `percentileDisc` collect the values of the group, and `sortListNumbers`
  sorts them all with `std::ranges::sort`.

### 10.4 Covered above and not built

- Ordered aggregation (§2, §9.2): see §10.2.
- Partitioning a large table so that each part fits in the cache (§3, §4).
- Parallel aggregation (§3, §4).
- Spilling (§6).

### 10.5 Judged not worth building now

Judged on 2026-12-05, each with its reason.

- **Tag bytes and SIMD probing (§5).** A tag saves following a pointer to a key kept outside the
  slot array. The packed tables hold the key in the cell and the string table holds the hash,
  so a probe rejects a wrong cell without leaving it.
- **Compiling the aggregate loops**, as ClickHouse compiles the combined `add` (§7). It needs a
  JIT, and each aggregate is already folded a chunk at a time over a typed column.
- **Presizing the table from statistics.** The engine keeps no count of the distinct values of a
  property, so it has nothing to size from. A table that doubles moves each key about once.

---

## References

[^hashissort]: Müller, Sanders, Lacurie, Lehner, Färber — *Cache-Efficient Aggregation: Hashing Is Sorting* (SIGMOD 2015). <https://dl.acm.org/doi/10.1145/2723372.2747644>
[^morsel]: Leis, Boncz, Kemper, Neumann — *Morsel-Driven Parallelism* (SIGMOD 2014). <https://db.in.tum.de/~leis/papers/morsels.pdf>
[^ghtsb]: Xue, Marcus — *Global Hash Tables Strike Back! An Analysis of Parallel GROUP BY Aggregation* (VLDB 2025). <https://arxiv.org/abs/2505.04153>
[^duckdb-agg]: DuckDB — *Parallel Grouped Aggregation in DuckDB* (2022). <https://duckdb.org/2022/03/07/aggregate-hashtable>
[^duckdb-ext]: DuckDB — *No Memory? No Problem — External Aggregation* (2024). <https://duckdb.org/2024/03/29/external-aggregation>; Kuiper, Boncz, Mühleisen — *Robust External Hash Aggregation in the Solid State Age* (ICDE 2024).
[^ch-combinators]: ClickHouse — *Aggregate function combinators*. <https://clickhouse.com/docs/sql-reference/aggregate-functions/combinators>. Source: `src/Interpreters/Aggregator.h`, `AggregatedDataVariants.h`, `src/Common/HashTable/TwoLevelHashTable.h`, `src/AggregateFunctions/IAggregateFunction.h`.
[^kuzu-cidr]: Jin et al. — *Kùzu Graph Database Management System* (CIDR 2023). <https://www.cidrdb.org/cidr2023/papers/p48-jin.pdf>
[^kuzu-src]: kuzudb/kuzu `master` — `src/include/processor/operator/aggregate/aggregate_hash_table.h`, `src/processor/operator/aggregate/hash_aggregate.cpp`; v0.8.0 release notes (parallel hash aggregation).
[^neo4j-agg]: Neo4j — *Aggregating functions*. <https://neo4j.com/docs/cypher-manual/current/functions/aggregating/>
[^neo4j-zero]: Neo4j — *Understanding aggregations on zero rows*. <https://neo4j.com/developer/kb/understanding-aggregations-on-zero-rows/>
[^neo4j-ops]: Neo4j — *Operator summary*. <https://neo4j.com/docs/cypher-manual/current/execution-plans/operator-summary/>
[^neo4j-42i18]: Neo4j — implicit-grouping-expression error `42I18`. <https://github.com/neo4j/neo4j/issues/13200>
[^neo4j-runtime]: Neo4j — *Runtime concepts*. <https://neo4j.com/docs/cypher-manual/current/planning-and-tuning/runtimes/concepts/>
[^ch-groupby]: ClickHouse — *optimize_group_\* session settings*. <https://clickhouse.com/docs/reference/settings/session-settings/optimize-group>
[^duckdb-aht]: duckdb/duckdb `main` — `src/execution/aggregate_hashtable.cpp` (`TryAddCompressedGroups`, `TryAddConstantGroups`, `TryAddDictionaryGroups`).
[^pg-groupby]: postgres/postgres `master` — `remove_useless_groupby_columns` in `src/backend/optimizer/plan/initsplan.c`.
[^velox-ht]: Velox — *Hash table*. <https://facebookincubator.github.io/velox/develop/hash-table.html>
[^duckdb-cm]: duckdb/duckdb `main` — `src/include/duckdb/optimizer/compressed_materialization.hpp`, `src/optimizer/compressed_materialization.cpp`, `src/optimizer/compressed_materialization/compress_aggregate.cpp`.
[^duckdb-perfect]: duckdb/duckdb `main` — `CanUsePerfectHashAggregate` in `src/execution/physical_plan/plan_aggregate.cpp`, `src/execution/perfect_aggregate_hashtable.cpp`; DuckDB — *Configuration* (`perfect_ht_threshold`). <https://duckdb.org/docs/stable/configuration/overview>
[^phf]: Gaffney, Patel — *Is Perfect Hashing Practical for OLAP Systems?* (CIDR 2024). <https://db.cs.cmu.edu/papers/2024/p65-gaffney.pdf>
[^ch-stringhash]: ClickHouse/ClickHouse `master` — `src/Common/HashTable/StringHashTable.h`.
[^neo4j-degree]: Neo4j knowledge base — *How do I improve the performance of counting number of relationships on a node*. <https://neo4j.com/developer/kb/how-do-i-improve-the-performance-of-counting-number-of-relationships-on-a-node/>
[^ch-grouparray]: ClickHouse — *groupArray*. <https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/grouparray>
[^duckdb-aggfn]: DuckDB — *Aggregate functions*. <https://duckdb.org/docs/stable/sql/functions/aggregates>
[^ch-quantile]: ClickHouse — *quantileExact*. <https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/quantileexact>

## Verification caveats

- DuckDB's ≈10k thread-local switch threshold and the exact salt-byte / entry sizes are
  **version-specific tunables** — verify against current source before hard-coding.
- The *Global Hash Tables Strike Back* figures are directional (read via summary, not
  line-by-line from the tables).
- Neo4j's thread-local-then-merged parallel aggregation state and whether `EagerAggregation`
  spills to disk are **by-design inference / third-party-corroborated**, not spelled out in the
  primary Neo4j docs consulted.
- Kùzu's blog/docs were unreachable; every Kùzu claim above was re-verified against current
  GitHub source, which reflects the post-0.8.0 engine (not necessarily the 2023 paper).
- Section 10 was read from the `main` and `master` sources and the docs named in its footnotes
  on 2026-12-05. Its thresholds are tunables of those versions: 20,000 dictionary entries and
  12 bits in DuckDB, 2 M array entries in Velox.
- DuckDB's docs give `perfect_ht_threshold` "in bytes". The planner compares it with a number of
  bits, and §10.1 follows the planner.
- The bodies of DuckDB's compress functions were not read. That an integer is stored as its
  offset from the minimum, and how a string is packed into an integer, are inferred from the
  arguments and the result types of those functions.
- The 3.1 times of Gaffney and Patel is the figure of the paper's abstract, not one read from
  its tables. That the measurement was made inside DuckDB is as *Global Hash Tables Strike
  Back* describes it.
- Neo4j's degree read comes from a knowledge-base article written for `size((n)-->())`, with
  its profiles as images. The planner's source was not read, and neither was the condition
  under which a degree is stored with a node.
- The "TuringDB today" cells of §10 describe the engine on 2026-12-05. Check them against
  `NLGroupHashTable::chooseTable` and the lowered program of the quoted query before relying
  on one.
