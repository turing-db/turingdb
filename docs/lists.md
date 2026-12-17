We wish to support the CYPHER list type; https://neo4j.com/docs/cypher-manual/current/values-and-types/lists/.

# Theory

Lists can be heterogeneous; storing multiple different types in the same list.


Lists would interact with the `UNWIND` keyword, expanding each value as input to subsequent statements.


Lists are supported both as ephemeral objects in a query and as stored property values.
> NOTE: Neo4j only supports homogeneous lists as properties; a stored list here may be heterogeneous
> and may hold nested lists.


An approach that would support ephemeral query-scoped lists as well as enduring property lists, involves serving
`ColumnVector<List::Primitive>` as a viewing span onto backed memory which stores the list elements.


A query-scoped "list buffer" could be a contiguous block of elements of all lists.


This ensures:

1. for a given list, the views of all its elements are stored contiguously in memory, and so are
   their bytes when the buffer stores them
2. for lists a and b which are allocated (entered into the buffer) one after another,
   the elements of a and the elements of b are contiguous with respect to each other


This allows us to keep a slim interface on columns, whilst maintaining good locality of both intra- and inter-
elements of lists.


Moreover, since a column of lists is merely a vector of spans, operations which involve copying rows (e.g.
Cartesian Product, Joins, etc.) have constant time complexities - as opposed to storing list data directly
in the columns, which would scale with the size of the lists.


`ListContainer` is the non-ephemeral counterpart of the query-scoped list buffer, owning the lists a
datapart's property container holds.


Since a list buffer may have views into it, the data must be stable. Since we may need to add new lists to
an existing buffer, it also need be dynamically sized. We cannot use `std::vector` as it does not guarantee
pointer stability.

# Implementation

`storage/ListBuffer.h` implements the required datastructure. `ListBuffer` provides stable references to
the contiguously stored views of a list's elements, one `CellView` per element.


Each list element is stored packed and type erased: a "type tag" (`CellTag`) followed by the bytes
of the value of the element. Each element must be trivially copyable.


A `CellView` is a slim wrapper over a pointer to the element's type tag. Helper functions are provided
to interpret the tag. The type tag is used to determine the number of bytes of the value of the element, which
can then be read into a generic `T` with the `getAs` helper function.


Since the `ListBuffer` guarantees that the `CellViews` of a single list are stored contiguously, a `ListView`
is a span over the `CellViews` which make up the elements of the list.


We can then have `using types::List::Primitive = ListView`, with the desired properties outlined above.


A list's views are always stored together, but its elements' bytes need not be. `ListBuffer::reserveViews`
builds a list over cells stored elsewhere, which must outlive it. A collect of type-erased cells emits its
lists this way, over the cells its value store already holds. Every reader goes through the views, one
element at a time.

## List properties

`ValueType::List` is a stored property type, held by `TypedPropertyContainer<types::List>` the way a string
is held by `TypedPropertyContainer<types::String>`: one `ListView` per entity, over elements the container
owns.


`storage/list/ListContainer.h` owns those elements. A `ListBuffer` alone is not enough: a string or embedding
element holds only a view of its payload, and a list handed over by a query points into buffers that query
frees. So everything entering a `ListContainer` is deep-copied - string payloads into its `StringBuffer`,
embedding payloads into its float `SpanBuffer`, nested lists recursively - and the views it hands out stay
valid for as long as it does.


A view cannot leave the buffers that built it, so a list that has to outlive them travels as an `EncodedList`
(`storage/list/EncodedList.h`): a self-describing byte sequence carrying the whole value, nested lists and
payloads included. It is the owning form the write buffer stages a `CREATE` / `SET` value in until the commit
builds its datapart, and the same encoding the dumper writes to disk and the loader reads back.

## A list named by handle

A `+` that builds a path one leg at a time copies the path once per leg, and a path of n legs
is copied n times. A handle names a list without copying it, so the join of two lists copies
no element.

**The type.** `!storage.list_ref<!storage.list<!storage.node_id>>` names the list type a handle
stands for. A chunk of handles is a column of 8-byte `ListRef` values, its own `NLChunkKind`, and
null is 0. A handle is the address of a slot (`storage/list/ListTable.h`). A slot is a flat list,
its elements where they are, or the join of two handles. Its size is stored with it.

**Where handles come from.** `nl.list_refs` names each list of a chunk where it is, in a slot of
the op's step buffers, and copies nothing. `nl.join_lists` writes a join slot. A `+` or `||` of
two lists lowers to a join where one side is named by handle, or where `IRListSettings` joins
every list (`TURING_TEST_JOIN_EVERY_LIST=1` in the tests). A dependent factor names the lists it
yields, so a join reading its buffer joins them by handle. Where a list handle and a plain list
of the same type meet in a merge (the branches of a WHEN, the two paths of a dependent join),
the plain one is named by `nl.list_refs`.

**Lifetime.** A step slot lives in the op's `ListSlotStorage` until the op runs again. A buffer
that keeps rows past the step (a sort, a row buffer, a dependent buffer, a record table) owns each
handle it stores, as it owns a view, in its `NLValueStore`. A store whose buffer sits in the
function body owns handles in the program's list table, emptied when a run starts. Any other
store owns them in slots of its own, emptied with it, so a buffer emptied at every step of a loop
leaves nothing in the table. `own` copies a slot into its destination, a join's parts first, and a
flat one's cells and bytes as `ListContainer::copy` copies them, unless the elements live as long
as the destination: the slots of `nl.list_refs` record how long the lists they name live, from the
owner the translator's view walk gives them. It keeps a slot whose storage lives as long as the
destination. A storage lives for the interval of the step block it is
emptied with, in a numbering where a block's interval holds the intervals of the blocks inside
it; a storage whose interval is not set outlives no other, and the table outlives every storage.
A copy leaves a forward on the slot it copied, valid until its destination is emptied, so a slot
owned twice in one step is copied once. Under ASan an emptied storage frees its slots, so a handle
read past its step is reported.

**Where handles are read.** An op that moves rows takes a handle as it is: a filter, a hop, a
sort's payload, a LIMIT, a WHEN, the columns of a dependent join, a map a record is kept from.
Every other op reads the list: `nl.lay_out_lists` hands back a flat slot's own view, and lays a
join's elements out into the op's step buffers. A map holds the list laid out, and a record kept
by handle holds the handle. No layout is kept, and the table never grows when one is read. The
verifiers of the ops that read a value (`nl.output`, the comparisons, the keys of a sort, a group,
a dedup or a hash join) reject a chunk of handles, and a runtime switch over the chunk kind throws
on one.

**Not named by handle yet.** A list collected, unwound, walked by a comprehension or sliced is
laid out first. So is a list in an OPTIONAL MATCH, a CALL body, a hash join or a cross product,
and a handle meeting a plain list of another element type in a merge. `l + x` is a join: codegen
spells it `l + [x]`, null where `x` is.

## Paths

A list element or a map value may be a path, tagged `CellTag::Path`. Its value is a `PathView`
(`storage/PathView.h`): a span over the path's IDs, node, edge, node, ... as `GraphPath` lays
them out, held in a buffer beside the elements. The query buffers view the IDs of the path
column they read from, and `ListContainer`, `MapContainer` and `NLValueStore` copy them into a
`SpanBuffer<uint64_t, PathView>` of their own, the way they copy an embedding's floats.

A path is a value of the query that matched it, so a property cannot hold one: a write of a list
or a map holding a path, at any depth, is rejected. `EncodedList` and `EncodedMap` still encode a
path, as its ID count then its IDs, since they also compare query values.

## Schema IDs

A list element or a map value may be the ID of a label, an edge type or a property type, or a
value type: what `db.labels()`, `db.edgeTypes()` and `db.propertyTypes()` yield. Each has a tag of
its own, `CellTag::LabelID`, `EdgeTypeID`, `PropertyTypeID` and `ValueType`, and is laid out as a
node ID is: the tag, then the fixed-width value.

An element equals a value of its own kind holding the same number, and nothing else: label 3 is
not edge type 3, nor the integer 3. A list holding schema IDs sorts as their columns sort, an ID by
its number and a value type by its ordinal, and the four kinds sort after every number and before
null. `<` and its siblings order none of them.

A schema ID is a value of the query, as a path is, so a property cannot hold one: a write of a list
or a map holding one, at any depth, is rejected. `EncodedList` and `EncodedMap` encode it as its
fixed-width value, since they also compare query values.

