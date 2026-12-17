#pragma once

#include <stddef.h>
#include <stdint.h>

#include "columns/ColumnOperator.h"
#include "metadata/PropertyType.h"

#include "NLExecutionContext.h"
#include "NLProgram.h"

namespace db {

class GraphView;
class NLOutputSink;
class LocalMemory;
class MetadataBuilder;
class NLSystemContext;
class NLVectorSearchLoopData;

enum class FloatFunctionKind : uint8_t;

// Executes a translated NLProgram against a graph view
class NLExecutor {
public:
    NLExecutor(const GraphView* view,
               const NLProgram* prog,
               NLOutputSink* sink,
               CommitWriteBuffer* writeBuffer = nullptr,
               const NLSystemContext* system = nullptr,
               MetadataBuilder* metadataBuilder = nullptr);
    ~NLExecutor();

    void run();

    NLExecutionContext& getContext() { return _ctxt; }

    static void runScanNodesLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runScanNodesByLabelLoop(NLExecutionContext* context, NLFunctionData* data);

    // The property-equality sibling of runScanNodesByLabelLoop: emit the nodes whose
    // property holds the loop data's literal, scanning each part's property column in place.
    static void runScanNodesByPropertyValueLoop(NLExecutionContext* context, NLFunctionData* data);

    // The fixed sibling of runScanNodesLoop: emit the loop data's constant node ID
    // list one chunk at a time - no graph walk - running the body over each slice.
    static void runConstScanNodesLoop(NLExecutionContext* context, NLFunctionData* data);

    // The literal-list sibling of runConstScanNodesLoop: stream the loop data's
    // ListView one chunk at a time into its value column - a nullable value column
    // for a homogeneous list, a ColumnVector<CellView> for a heterogeneous one -
    // running the body over each slice. A null limit leaves it unbounded.
    static void runUnwindConstLoop(NLExecutionContext* context, NLFunctionData* data);

    // The file sibling of runUnwindConstLoop: resolve the loop data's path against the
    // data directory and its header names against the file's header line, then stream the
    // records one chunk at a time into the field columns, running the body over each
    // slice. A null limit leaves it unbounded; a bounded loop stops reading the file as
    // soon as the budget is spent.
    static void runLoadCSVLoop(NLExecutionContext* context, NLFunctionData* data);

    // The neighbour sibling of runUnwindConstLoop: search the named vector index for the
    // loop data's query vector, then stream the neighbours it found one chunk at a time
    // into the ID and score columns, running the body over each slice. A null limit
    // leaves it unbounded.
    static void runVectorSearchLoop(NLExecutionContext* context, NLFunctionData* data);

    // The per-row sibling of runUnwindConstLoop: expand the loop data's source column,
    // emitting one row per element of each of its cells - none for a null - one chunk at
    // a time, with the carry set gathered by the source row each emitted row came from.
    static void runUnwindLoop(NLExecutionContext* context, NLFunctionData* data);

    // Count out the integers each row's bounds span one chunk at a time, with the carry
    // set gathered by the row each integer came from. A null limit leaves it unbounded.
    static void runUnwindRangeLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runUnwindComputedLoop(NLExecutionContext* context, NLFunctionData* data);

    // Walk the loop data's columns one row at a time: each step gathers row k of every
    // column into its one-row output and runs the body over it. A null limit leaves it
    // unbounded.
    static void runEachRowLoop(NLExecutionContext* context, NLFunctionData* data);

    // Run the body once over the loop data's rows, and not at all when there is none or
    // the limit's budget is spent
    static void runAllRowsLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runScanEdgesLoop(NLExecutionContext* context, NLFunctionData* data);

    // The edge sibling of runConstScanNodesLoop: emit the rows of the listed edges one chunk
    // at a time, running the body over each slice
    static void runConstScanEdgesLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runScanEdgesByTypeLoop(NLExecutionContext* context, NLFunctionData* data);

    // One loop per labelled endpoint rather than per op: both hop directions of a
    // source-labelled scan read the index keyed by the source's label set, and both of a
    // target-labelled one the index keyed by the target's.
    static void runScanEdgesBySourceLabelLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runScanEdgesByTargetLabelLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runScanEdgesByEndpointLabelsFromSourceLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runScanEdgesByEndpointLabelsFromTargetLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runGetOutEdgesLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runGetInEdgesLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runGetEdgesLoop(NLExecutionContext* context, NLFunctionData* data);

    // The by-type edge hops: like runGetOutEdgesLoop / runGetInEdgesLoop, but the
    // chunk writer keeps only the edges of the loop data's resolved edge type. An
    // unmatchable type (a name absent from the schema) emits nothing.
    static void runGetOutEdgesByTypeLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runGetInEdgesByTypeLoop(NLExecutionContext* context, NLFunctionData* data);

    // The by-label edge hops: like runGetOutEdgesLoop / runGetInEdgesLoop, but the chunk
    // writer keeps only the edges whose far endpoint carries the loop data's label set -
    // the target of an out-edge, the source of an in-edge. An unmatchable conjunction (a
    // name absent from the schema) emits nothing.
    static void runGetOutEdgesByLabelLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runGetInEdgesByLabelLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runGetOutEdgesByTypeAndLabelLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runGetInEdgesByTypeAndLabelLoop(NLExecutionContext* context, NLFunctionData* data);

    // The variable-length hop: drive a PathExplorator over the input chunk the way the
    // edge loops drive their chunk writers, the hop predicate - when the loop has one -
    // evaluated over each frame of candidates through the loop data's hop statements.
    // An unmatchable edge type never expands, so only a min of zero emits its rows.
    static void runExplorePathsLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runNodeSetReset(NLExecutionContext* context, NLFunctionData* data);

    static void runNodeSetCollect(NLExecutionContext* context, NLFunctionData* data);

    // Expand each path handle of a chunk into a list (nl.expand_path), and read each
    // handle's hop count (nl.path_length)
    static void runExpandPath(NLExecutionContext* context, NLFunctionData* data);
    static void runPathLength(NLExecutionContext* context, NLFunctionData* data);
    static void runMakePath(NLExecutionContext* context, NLFunctionData* data);

    // Read the nodes, the relationships or the length of each named path of a chunk
    // (nl.path_elements)
    static void runPathElements(NLExecutionContext* context, NLFunctionData* data);
    static NLPathReadFunction selectPathRead(const Column* paths);

    static void runGetNodeLabelSet(NLExecutionContext* context, NLFunctionData* data);
    static void runGetEdgeTypes(NLExecutionContext* context, NLFunctionData* data);

    // Fills a boolean mask
    template <typename MaskColumn>
    static void runCheckLabelConstraint(NLExecutionContext* context, NLFunctionData* data);
    template <typename MaskColumn>
    static void runCheckEdgeTypeConstraint(NLExecutionContext* context, NLFunctionData* data);

    // Drive the pairs of a cross product, running the body once per chunk of them.
    static void runCrossProductLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty a lazy slot; runs each time its block runs
    static void runLazySlot(NLExecutionContext* context, NLFunctionData* data);

    // Run a lazy fill's region in the first step of the slot's run its rows chunk holds a row
    // in, and keep each row it yields as the constant it is
    static void runLazyFill(NLExecutionContext* context, NLFunctionData* data);
    static void runIf(NLExecutionContext* context, NLFunctionData* data);
    static void runCall(NLExecutionContext* context, NLFunctionData* data);
    static void runGather(NLExecutionContext* context, NLFunctionData* data);

    // Reset a limit counter to its budget; runs each time its block runs.
    static void runLimitInit(NLExecutionContext* context, NLFunctionData* data);
    static void runLimitRemaining(NLExecutionContext* context, NLFunctionData* data);

    // Charge the representative chunk's rows against a limit counter, recording
    // how many rows the truncate should copy this step. The sole counter mutator.
    static void runLimitUpdate(NLExecutionContext* context, NLFunctionData* data);

    // Copy the first emitThisStep rows of each column into a fresh chunk, so a
    // downstream consumer reads a genuinely truncated chunk. Reads the counter,
    // never mutates it.
    static void runLimitTruncate(NLExecutionContext* context, NLFunctionData* data);

    // Reset a skip counter to its rows-to-drop; runs each time its block runs.
    static void runSkipInit(NLExecutionContext* context, NLFunctionData* data);

    // Charge the representative chunk's rows against a skip counter, recording how
    // many rows the truncate should drop off the front this step and how many
    // survive. The sole skip-counter mutator.
    static void runSkipUpdate(NLExecutionContext* context, NLFunctionData* data);

    // Copy the surviving suffix of each column into a fresh, front-aligned chunk,
    // so a downstream consumer reads a genuinely skipped chunk. Reads the counter,
    // never mutates it.
    static void runSkipTruncate(NLExecutionContext* context, NLFunctionData* data);

    // Empty the buffers of a sort accumulator; runs each time its block runs.
    static void runSortReset(NLExecutionContext* context, NLFunctionData* data);

    // Append the current chunk of every column to its sort buffer. Runs once per
    // producing-loop step, growing the buffers row-aligned.
    static void runSortCollect(NLExecutionContext* context, NLFunctionData* data);

    // The emit phase of an ORDER BY: sort the accumulator once, then re-chunk the
    // sorted rows - gathering each chunk-sized permutation slice into the loop
    // variables and running the body (the nl.output) per chunk.
    static void runSortLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty the buffers of a row accumulator; runs each time its block runs
    static void runRowReset(NLExecutionContext* context, NLFunctionData* data);
    static void runRelease(NLExecutionContext* context, NLFunctionData* data);

    // Append the current chunk of every column to its buffer, and the tag of each row
    // where the collect names one
    static void runRowCollect(NLExecutionContext* context, NLFunctionData* data);

    // Number the rows of a chunk by their position
    static void runRowTags(NLExecutionContext* context, NLFunctionData* data);

    // The emit phase of a row accumulator: re-chunk the collected rows in the order they
    // were collected, or in the order of their tags, running the body per chunk
    static void runRowLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty the buffers and matched flags of an OPTIONAL MATCH accumulator and lay its row
    // tag out over this step's input rows; runs each time its block runs.
    static void runOptionalReset(NLExecutionContext* context, NLFunctionData* data);

    // Append this step's chunk of every column the pattern contributes to its buffer, and
    // mark as matched each input row the row tag names. The sole matched-flag mutator.
    static void runOptionalCollect(NLExecutionContext* context, NLFunctionData* data);

    // The emit phase of an OPTIONAL MATCH: re-chunk the collected rows, running the body
    // per chunk, then sweep the matched flags and emit one null-padded row per input row
    // the pattern missed.
    static void runOptionalDrainLoop(NLExecutionContext* context, NLFunctionData* data);

    // Clear the answers of an EXISTS or COUNT accumulator and lay its row tag out over this
    // step's input rows; runs each time its block runs.
    static void runSubqueryExpressionReset(NLExecutionContext* context, NLFunctionData* data);

    // Mark as matched each input row the row tag names, or - for an accumulator with no
    // input column - the single empty row, when this step holds a row at all.
    static void runExistsMark(NLExecutionContext* context, NLFunctionData* data);

    // The counting sibling of the EXISTS mark: count this step's rows toward the input rows
    // they came from
    static void runCountSubqueryTally(NLExecutionContext* context, NLFunctionData* data);

    // Empty a row lists accumulator and lay its row tag out over this step's rows; runs
    // each time its block runs.
    static void runRowListsReset(NLExecutionContext* context, NLFunctionData* data);

    // Stage what this step of the body's rows contributes, each value under the row its
    // tag names.
    static void runRowListsCollect(NLExecutionContext* context, NLFunctionData* data);

    // The build phase: one list per row of the step, holding the values that row's body
    // rows staged, as one contiguous run of the query's list buffer.
    static void runRowListsResult(NLExecutionContext* context, NLFunctionData* data);

    // Empty the buffers and the key index of a hash join's build side; runs each time
    // its block runs.
    static void runHashJoinReset(NLExecutionContext* context, NLFunctionData* data);

    // Append the current chunk of every build column to its buffer and index each row
    // under its key. Runs once per build-loop step, growing the buffers row-aligned; a
    // row whose key is null is buffered but left out of the index.
    static void runHashJoinCollect(NLExecutionContext* context, NLFunctionData* data);

    // Emit each probe row paired with the build rows its key matches: look each probe
    // row's key up in the index, then gather the probe columns and the build buffers by
    // the matched pairs into fresh output chunks. A null probe key matches nothing.
    static void runHashJoinProbeLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty a dependent factor's table, once at the start of the run.
    static void runDependentReset(NLExecutionContext* context, NLFunctionData* data);

    // Number the keys of the step in a dependent factor's table and choose whether the table
    // keeps the step's rows. A kept step gets the slot of each row, and the rows of the keys
    // new to the table for the factor's body to run over.
    static void runDependentEnter(NLExecutionContext* context, NLFunctionData* data);

    // File the rows the factor's body made under the slots of their keys, and append the
    // columns the table keeps. Rows that would take the table past its cap drop the batch.
    static void runDependentCollect(NLExecutionContext* context, NLFunctionData* data);

    // Whether the table still keeps the step's rows once the body has run.
    static void runDependentKept(NLExecutionContext* context, NLFunctionData* data);

    // Seal the rows the body filed, then emit each row of the step paired with the rows of
    // its slot, in order, a chunk at a time.
    static void runDependentProbeLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty the seen-set of a DISTINCT; runs each time its block runs.
    static void runDistinctReset(NLExecutionContext* context, NLFunctionData* data);

    // Keep only the rows of this step's chunk not seen before: map each row's key
    // across all columns to a group of the seen-set's hash table, and gather the rows
    // that created a group into fresh output chunks. The sole seen-set mutator.
    static void runDistinctFilter(NLExecutionContext* context, NLFunctionData* data);

    // The same for one node or edge ID column: test and set each row's ID in the seen-set's
    // ID set, and gather the rows whose ID was new into a fresh output chunk
    static void runDistinctIDFilter(NLExecutionContext* context, NLFunctionData* data);

    // The handle collecting the new rows of a chunk / a nullable chunk of this kind into an
    // ID set, or null for a kind holding no node or edge ID
    static NLDistinctIDCollectFunction selectDistinctIDCollect(NLChunkKind kind);
    static NLDistinctIDCollectFunction selectOptDistinctIDCollect(NLChunkKind kind);

    // Apply a mask to the entire carry set
    static void runFilter(NLExecutionContext* context, NLFunctionData* data);

    // Keep the rows whose ID cell names a node, with that node, and cut the carry set to them
    static void runFetchNodes(NLExecutionContext* context, NLFunctionData* data);

    // Keep the rows whose ID cell names an edge, with that edge's four columns, and cut the
    // carry set to them
    static void runFetchEdges(NLExecutionContext* context, NLFunctionData* data);

    // Zero the tally of a COUNT; runs each time its block runs.
    static void runCountReset(NLExecutionContext* context, NLFunctionData* data);

    // Add this step's chunk's non-null row count to the tally. The sole tally
    // mutator.
    static void runCountUpdate(NLExecutionContext* context, NLFunctionData* data);

    // The emit step of a COUNT: materialize the final tally as the output chunk's
    // single unsigned i64 row. Runs once, after the producing loop; nl.output emits
    // the chunk at function scope.
    static void runCountResult(NLExecutionContext* context, NLFunctionData* data);

    // The whole of a COUNT the graph already knows the answer to: read one node count
    // per listed label conjunction and write their product into the output chunk's single
    // unsigned i64 row. Walks no row, so it runs once at function scope.
    static void runCountScanRows(NLExecutionContext* context, NLFunctionData* data);

    // Re-initialize an aggregate accumulator; runs each time its block runs.
    static void runAggregateReset(NLExecutionContext* context, NLFunctionData* data);

    // Fold this step's chunk's non-null values into the accumulator. The sole
    // accumulator mutator.
    static void runAggregateUpdate(NLExecutionContext* context, NLFunctionData* data);

    // The emit step of an aggregate: materialize the reduced value as the output
    // chunk's single nullable value row. Runs once, after the producing loop;
    // nl.output emits the chunk at function scope.
    static void runAggregateResult(NLExecutionContext* context, NLFunctionData* data);

    // Empty a grouped accumulator's group table, key buffers and per-group state;
    // runs each time its block runs.
    static void runGroupAggregateReset(NLExecutionContext* context, NLFunctionData* data);

    // Assign this step's rows to their groups (creating groups on first sight) and
    // fold each aggregate input into the per-group state. The sole mutator of the
    // group table.
    static void runGroupAggregateUpdate(NLExecutionContext* context, NLFunctionData* data);

    // The emit phase of a grouped aggregation: re-chunk the accumulated groups -
    // each step materializes a chunk of group rows (the key values sliced from the
    // buffers, the aggregates finalized from the per-group state) into the loop
    // variables and runs the body (the nl.output) per chunk.
    static void runGroupAggregateLoop(NLExecutionContext* context, NLFunctionData* data);

    // The reset and the update of a grouped aggregation taking the row tags, the end of a step
    // of one, and its drain, which first moves the groups to the order the tags make them in
    static void runTaggedGroupAggregateReset(NLExecutionContext* context, NLFunctionData* data);
    static void runTaggedGroupAggregateUpdate(NLExecutionContext* context, NLFunctionData* data);
    static void runGroupAggregateRestoreStepOrder(NLExecutionContext* context, NLFunctionData* data);
    static void runTaggedGroupAggregateLoop(NLExecutionContext* context, NLFunctionData* data);

    // Empty a collect accumulator's group table, key buffers, value buffer and
    // per-group positions; runs each time its block runs.
    static void runCollectReset(NLExecutionContext* context, NLFunctionData* data);

    // Assign this step's rows to their groups (creating groups on first sight) and
    // append each present value to its group's list. The sole mutator of a collect
    // accumulator.
    static void runCollectUpdate(NLExecutionContext* context, NLFunctionData* data);

    // The reset and the update of a collect taking the row tags, and the end of a step of one
    static void runTaggedCollectReset(NLExecutionContext* context, NLFunctionData* data);
    static void runTaggedCollectUpdate(NLExecutionContext* context, NLFunctionData* data);
    static void runCollectRestoreStepOrder(NLExecutionContext* context, NLFunctionData* data);

    // The per-element drain of a collect: walk every (group, element) pair in group
    // order, emitting one row per element (the group's key values repeated, then the
    // element value) chunk by chunk and running the body over each.
    static void runUnwindCollectLoop(NLExecutionContext* context, NLFunctionData* data);

    // The per-group drain of a collect: walk the groups, emitting one row per group
    // (the key values sliced, then a list cell spanning the group's elements) chunk by
    // chunk and running the body over each.
    static void runCollectLoop(NLExecutionContext* context, NLFunctionData* data);

    // The drains of a collect taking the row tags, which first move the groups to the order the
    // tags make them in
    static void runTaggedUnwindCollectLoop(NLExecutionContext* context, NLFunctionData* data);
    static void runTaggedCollectLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runShortestPathReset(NLExecutionContext* context, NLFunctionData* data);

    static void runShortestPathUpdate(NLExecutionContext* context, NLFunctionData* data);

    static void runShortestPathLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runCreateNode(NLExecutionContext* context, NLFunctionData* data);

    static void runCreateEdge(NLExecutionContext* context, NLFunctionData* data);

    // Bind one MERGE pattern per row of the op's input chunks, writing the pattern for
    // the rows the graph and this query's earlier writes do not already hold it for.
    static void runMerge(NLExecutionContext* context, NLFunctionData* data);

    static void runSetNodeProperty(NLExecutionContext* context, NLFunctionData* data);

    static void runSetEdgeProperty(NLExecutionContext* context, NLFunctionData* data);

    static void runSetNodeProperties(NLExecutionContext* context, NLFunctionData* data);

    static void runSetEdgeProperties(NLExecutionContext* context, NLFunctionData* data);

    static void runDeleteNode(NLExecutionContext* context, NLFunctionData* data);

    static void runDeleteEdge(NLExecutionContext* context, NLFunctionData* data);

    // The drive loop of a row-producing procedure: rewind it, then run it once per step
    // - each call refilling the loop variables in place - rebuild any carried column,
    // and run the body over every step that produced rows, until the procedure declares
    // itself finished. One entry covers one chunk of arguments, however many chunks of
    // rows the procedure answers it with.
    static void runProcedureInitLoop(NLExecutionContext* context, NLFunctionData* data);

    static void runOutput(NLExecutionContext* context, NLFunctionData* data);

    // Run a row-wise binary op (nl.add): invoke the typed kernel bound at
    // translation, which fills the pre-allocated result chunk from the two operands.
    static void runBinary(NLExecutionContext* context, NLFunctionData* data);

    // Get the binary function pointer to execute this op
    template <ColumnOperator Op>
    static NLBinaryFn selectBinary(const Column* lhs, const Column* rhs,
                                   LocalMemory* memory, Column*& result);

    static void runMembershipTable(NLExecutionContext* context, NLFunctionData* data);
    static void runInTable(NLExecutionContext* context, NLFunctionData* data);

    static NLMembershipTableBuildFn selectMembershipTableBuild(const Column* list);

    // The IN that scans @param list, as selectBinary<OP_IN> gives it, and in @param probe the
    // lookup of @param values in a table of that list, null where no table holds them
    static NLBinaryFn selectInTable(const Column* values,
                                    const Column* list,
                                    LocalMemory* memory,
                                    Column*& result,
                                    NLInTableProbeFn& probe);

    // Index a list whose cells all hold values of @param kind, reading each one out as that
    // kind. selectBinary<OP_INDEX> is the sibling for a list naming no one type.
    static NLBinaryFn selectValueListIndex(NLChunkKind kind, const Column* lhs, const Column* rhs,
                                           LocalMemory* memory, Column*& result);

    // Index a list of nodes or of edges, reading each element out as the entity column it
    // was gathered from. A position past the end reads as the invalid ID, which is how an
    // entity column spells a null.
    static NLBinaryFn selectEntityListIndex(NLChunkKind kind, const Column* lhs, const Column* rhs,
                                            LocalMemory* memory, Column*& result);

    static void runUnary(NLExecutionContext* context, NLFunctionData* data);
    static void runFillNull(NLExecutionContext* context, NLFunctionData* data);

    static NLUnaryFn selectNot(NLTruthColumnKind kind, LocalMemory* memory, Column*& result);
    static NLUnaryFn selectConstantNot(NLTruthColumnKind kind, LocalMemory* memory, Column*& result);

    // Whether each row of a column holds no value (nl.is_null) or one (nl.is_not_null), as a
    // mask; a constant column gives a constant answer
    template <bool TESTS_NULL>
    static NLUnaryFn selectNullTest(const Column* operand, LocalMemory* memory, Column*& result);

    // Whether each row of a CASE condition is false or null (nl.is_not_true), as a mask
    static NLUnaryFn selectIsNotTrue(NLTruthColumnKind kind, LocalMemory* memory, Column*& result);
    // Read a node or edge column as a nullable column of its IDs' integers, an invalid ID -
    // what an OPTIONAL MATCH leaves - reading as the null. The entity sibling of
    // selectToNullable, which reads a scalar value column.
    static NLUnaryFn selectEntityToNullable(NLChunkKind kind, LocalMemory* memory, Column*& result);

    static NLUnaryFn selectToNullable(NLChunkKind kind, const Column* operand, LocalMemory* memory, Column*& result);

    // Read the entity of @param kind each tagged cell holds (nl.checked_cast), a null cell
    // reading as the invalid ID; a cell holding another value raises
    static NLUnaryFn selectCheckedCast(NLChunkKind kind, const Column* operand, LocalMemory* memory, Column*& result);

    // Write each row of a CASE (nl.case): the value of the first branch whose condition
    // holds, the default when none does, and an absent value when there is no default.
    static void runCase(NLExecutionContext* context, NLFunctionData* data);

    // Write each row of a lazily evaluated CASE (nl.case_merge): as nl.case, reading each
    // condition and value through a cursor over the rows that reached it
    static void runCaseMerge(NLExecutionContext* context, NLFunctionData* data);

    // Write each row of a value, its null rows filled in order from another (nl.fill_nulls)
    static void runFillNulls(NLExecutionContext* context, NLFunctionData* data);

    // Build one list per row (nl.make_list): row r takes the cell each element column
    // holds at r, in operand order, as one contiguous run of the query's list buffer.
    static void runMakeList(NLExecutionContext* context, NLFunctionData* data);
    static void runToAny(NLExecutionContext* context, NLFunctionData* data);

    template <typename Result>
    static void runSubstring(NLExecutionContext* context, NLFunctionData* data);
    template <typename Result>
    static void runSplit(NLExecutionContext* context, NLFunctionData* data);
    template <typename Function, typename Result>
    static void runStringEnd(NLExecutionContext* context, NLFunctionData* data);
    template <typename Result>
    static void runReplace(NLExecutionContext* context, NLFunctionData* data);
    static void runPointDistance(NLExecutionContext* context, NLFunctionData* data);
    static void runPointWithinBBox(NLExecutionContext* context, NLFunctionData* data);

    // Build one map per row (nl.make_map): row r of the result maps each key to what its
    // value column holds at r, as one contiguous run of the query's map buffer.
    static void runMakeMap(NLExecutionContext* context, NLFunctionData* data);

    // Merge the maps of each row (nl.merge_maps), a later operand's entry replacing an
    // earlier one's under the same key. @tparam Result is a MapView, or an optional one
    // where an operand may hold no map.
    template <typename Result>
    static void runMergeMaps(NLExecutionContext* context, NLFunctionData* data);

    static void runStaticMapKey(NLExecutionContext* context, NLFunctionData* data);

    static void runRecordTablesReset(NLExecutionContext* context, NLFunctionData* data);
    static void runKeepRecords(NLExecutionContext* context, NLFunctionData* data);
    static void runRecordField(NLExecutionContext* context, NLFunctionData* data);
    static void runRecordMapField(NLExecutionContext* context, NLFunctionData* data);
    static void runRecordToMap(NLExecutionContext* context, NLFunctionData* data);

    static NLHandleRowsFunction selectHandleRows(bool handlesAreNullable);
    static NLMapFieldFunction selectMapFieldValueRead(bool mapsAreNullable, NLChunkKind kind);
    static NLMapFieldFunction selectMapFieldNodeRead(bool mapsAreNullable);
    static NLMapFieldFunction selectMapFieldEdgeRead(bool mapsAreNullable);
    static NLMapFieldFunction selectMapFieldPathRead(bool mapsAreNullable);
    static NLMapFieldFunction selectMapFieldCellRead(bool mapsAreNullable);
    static NLRecordToMapFunction selectRecordToMap(bool namesRecordsInLists, bool isNullable);

    static void runListTableReset(NLExecutionContext* context, NLFunctionData* data);
    static void runListHandles(NLExecutionContext* context, NLFunctionData* data);
    static void runLayOutLists(NLExecutionContext* context, NLFunctionData* data);

    static NLListHandlesFunction selectListRefs(bool listsAreNullable);
    static NLListHandlesFunction selectJoinLists(bool lhsIsNullable, bool rhsIsNullable);
    static NLLayOutListsFunction selectLayOutLists(bool handlesAreNullable);
    static NLMapValueReadFunction selectListRefMapValueRead(bool handlesAreNullable);
    static void runDynamicMapKey(NLExecutionContext* context, NLFunctionData* data);

    template <typename Element>
    static void runContainerIndex(NLExecutionContext* context, NLFunctionData* data);

    static NLHandlerFunction selectCellContainerIndex();
    static NLHandlerFunction selectEntityContainerIndex(NLChunkKind kind);
    static NLHandlerFunction selectValueContainerIndex(NLChunkKind kind);

    static NLContainerReadFunction selectContainerRead(const Column* input);
    static NLSubscriptReadFunction selectSubscriptRead(const Column* input);

    // Build one list per row (nl.range): row r counts from its start bound to its end
    // bound by its step, as one contiguous run of the query's list buffer.
    static void runRange(NLExecutionContext* context, NLFunctionData* data);

    // Read one run per row (nl.list_slice): row r views the elements of its list between
    // its bounds, which copies nothing - a slice of a list is a run of the same elements.
    static void runListSlice(NLExecutionContext* context, NLFunctionData* data);

    // Sort one list of maps per row (nl.sort_multi) on the keys its fields name, into the
    // step's own buffer, which the next run clears. With no field the row is a slice of its list.
    static void runSortMulti(NLExecutionContext* context, NLFunctionData* data);

    // Read one percentile per row (nl.percentile_cont / nl.percentile_disc) of the numbers
    // its list holds. The discrete one answers a value of the list as @tparam Result: a
    // nullable number where the list names its number type, a tagged cell where it does not.
    static void runPercentileCont(NLExecutionContext* context, NLFunctionData* data);

    template <typename Result>
    static void runPercentileDisc(NLExecutionContext* context, NLFunctionData* data);

    // Read the list one column holds at a row, for the slice that reads it
    static NLListReadFunction selectListRead(const Column* input);
    static NLKeyedReadFunction selectKeyedRead(const Column* input);
    static NLStringReadFunction selectStringRead(const Column* input);

    static NLStringArgumentRead selectStringArgumentRead(const Column* input);
    static NLStringListArgumentRead selectStringListArgumentRead(const Column* input);
    static NLIntegerArgumentRead selectIntegerArgumentRead(const Column* input);
    static NLPointArgumentRead selectPointArgumentRead(const Column* input);

    // Build one list per row (nl.list_comprehension): the body runs over the elements of
    // the step's cells, a chunkful at a time, and row r takes the ones it kept of its own
    // cell as one contiguous run of the query's list buffer.
    static void runListComprehension(NLExecutionContext* context, NLFunctionData* data);

    // Decide one truth value per row (nl.list_predicate): the body runs over the elements
    // the same way, and each row is decided from the tally of what its elements answered
    static void runListPredicate(NLExecutionContext* context, NLFunctionData* data);

    // Fold each row's list into one value (nl.reduce): the body runs once per element
    // position over the rows whose list reaches it, reading and replacing their accumulator
    static void runReduce(NLExecutionContext* context, NLFunctionData* data);

    // Decide one truth value per row (nl.all_reduce): the fold runs as nl.reduce's does,
    // and a row leaves it at the first step whose predicate is false
    static void runAllReduce(NLExecutionContext* context, NLFunctionData* data);

    // Size a type-erased accumulator to the step's rows, every cell a tagged null
    static NLCaseResetFn selectTaggedCellReset();
    static NLCaseWriteFn selectNullCellWrite();

    // Read one element's predicate: a mask, a nullable mask - where a null row is unknown
    // -, a type-erased cell holding a boolean or a null, or the null literal, which is
    // unknown for every row
    static NLTruthReadFunction selectTruthRead(NLTruthColumnKind kind);

    // Size the CASE result to the step's rows, all absent
    static NLCaseResetFn selectCaseReset(NLChunkKind kind);
    static NLCaseFinishFn selectCaseFinish(NLChunkKind kind);

    // Read one branch's condition column: a mask, a nullable mask - where a null row is
    // not a match - or the null literal, which matches no row at all
    static NLCaseTestFn selectCaseTest(NLTruthColumnKind kind);
    static NLCaseSplitFn selectCaseSplit(NLTruthColumnKind kind);

    // Copy one branch's value column into the result, which lowering resolved to the one
    // nullable column every branch promotes into. A branch of null writes nothing: the
    // reset already left the row absent.
    static NLCaseWriteFn selectCaseWrite(NLChunkKind kind,
                                         const Column* value,
                                         bool nullable,
                                         bool untypedNull);

    // The same write for the rows of a whole branch, and the two kernels a result written
    // that way needs: its reset to rows all present, and the write of absent rows
    static NLCaseScatterFn selectCaseScatter(NLChunkKind kind, bool nullable, bool untypedNull);
    static NLCaseResetFn selectCaseResetValid(NLChunkKind kind);
    static NLCaseScatterFn selectCaseScatterNulls(NLChunkKind kind);

    // The siblings of the two above for a selection whose branches are nodes, edges or
    // paths: such a column carries its null in a value of its own rather than in an
    // optional, so the reset writes that null and the write copies the branch's cell across
    static NLCaseResetFn selectOwnNullCaseReset(NLChunkKind kind);

    static NLCaseWriteFn selectOwnNullCaseWrite(NLChunkKind kind, bool untypedNull);

    // Fill the null rows of a nullable value or ID column, of a node, an edge or a path
    // column, which holds its null in a value of its own, and of a column of tagged cells
    static NLFillNullRowsFn selectFillNullRows(NLChunkKind kind);
    static NLFillNullRowsFn selectOwnNullFillNullRows(NLChunkKind kind);
    static NLFillNullRowsFn selectTaggedCellFillNullRows();

    // Lay a constant chunk's single value out over the driving relation's rows
    // (nl.broadcast_constant), so a fold that walks rows is handed the step's rows
    // rather than the one row a constant column is.
    static void runBroadcastConstant(NLExecutionContext* context, NLFunctionData* data);

    static void runLabels(NLExecutionContext* context, NLFunctionData* data);
    static void runEdgeTypes(NLExecutionContext* context, NLFunctionData* data);

    static void runUnaryFunction(NLExecutionContext* context, NLFunctionData* data);

    template <typename Functor>
    static NLUnaryFunctionKernel selectFunction(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    // A conversion reads whichever element the argument column holds, so the functor is
    // picked from that column rather than fixed by the op: the functor named here is what
    // a column of its own ArgType converts through.
    template <typename Conversion>
    static NLUnaryFunctionKernel selectConversion(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    // An OrNull conversion converts a typed column as its strict sibling does, and reads a
    // type-erased cell through a functor answering null where no conversion rule applies.
    template <auto StrictSelector, typename TaggedFunctor>
    static NLUnaryFunctionKernel selectOrNull(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    // size() counts the elements of a list or the characters of a string, so it picks
    // its functor from the argument column as a conversion does.
    static NLUnaryFunctionKernel selectSize(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLUnaryFunctionKernel selectIsEmpty(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLUnaryFunctionKernel selectId(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    template <TypedInternalID IDType>
    static NLUnaryFunctionKernel selectEntityIDOf(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLUnaryFunctionKernel selectReverse(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLUnaryFunctionKernel selectKeys(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);
    static NLUnaryFunctionKernel selectLabels(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);
    static NLUnaryFunctionKernel selectEdgeType(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);
    static NLUnaryFunctionKernel selectProperties(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    template <template <typename> typename NumberFunctor>
    static NLUnaryFunctionKernel selectNumberFunction(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLUnaryFunctionKernel selectNegateFunction(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);
    static NLUnaryFunctionKernel selectUnaryPlusFunction(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    template <FloatFunctionKind Kind>
    static NLUnaryFunctionKernel selectFloatFunction(const Column* input, bool inputNullable, LocalMemory* memory, Column*& result);

    static NLGatherFunction selectGatherFunction(NLChunkKind kind);

    // The null fill for a chunk of this kind: an invalid ID for an ID chunk, which is how
    // an entity an OPTIONAL MATCH did not match is spelled.
    static NLFillNullFunction selectFillNullFunction(NLChunkKind kind);

    // The null pad of every other chunk shape, the siblings of the gather selectors: an
    // absent value in a nullable column
    static NLFillNullFunction selectOptFillNullFunction(NLChunkKind kind);
    static NLFillNullFunction selectOptListFillNull();
    static NLFillNullFunction selectCellFillNull();

    // Gather for a nullable chunk of this kind (sort emit re-chunk).
    static NLGatherFunction selectOptGatherFunction(NLChunkKind kind);

    // Gather for the count result chunk: one non-nullable uint64 tally per row.
    static NLGatherFunction selectCountGatherFunction();

    // The mask survivor collector for an nl.filter, chosen by the mask chunk's shape: a
    // nullable mask drops null rows as well as false ones, a mask that is null itself
    // keeps nothing, and a type-erased cell keeps its row where it holds true.
    static NLMaskSurvivorFunction selectMaskSurvivorFunction(NLTruthColumnKind kind);

    // The fetch for an nl.fetch_nodes or an nl.fetch_edges reading its IDs out of entities of
    // its kind, integers or tagged cells
    template <TypedInternalID IDType>
    static NLFetchFunction<IDType> selectEntityFetchFunction();

    template <TypedInternalID IDType>
    static NLFetchFunction<IDType> selectIntegerFetchFunction(NLChunkKind kind, bool nullable);

    template <TypedInternalID IDType>
    static NLFetchFunction<IDType> selectTaggedFetchFunction();

    // Append (onto a buffer tail) for a chunk / a nullable chunk of this kind. Used by
    // nl.sort_collect.
    static NLAppendFunction selectAppendFunction(NLChunkKind kind);
    static NLAppendFunction selectOptAppendFunction(NLChunkKind kind);
    static NLAppendFunction selectCountAppendFunction();

    // The 3-way row comparator for a key column / a nullable key column of this kind.
    // Both throw for a kind with no order (an embedding), which cannot be a sort key.
    static NLCompareFunction selectCompareFunction(NLChunkKind kind);
    static NLCompareFunction selectOptCompareFunction(NLChunkKind kind);

    // The 3-way row comparator for a collected list chunk, ordering two lists
    // lexicographically over their elements.
    static NLCompareFunction selectListCompareFunction();

    // The appenders that key one row of a merge's property value column. A merge keys
    // the value a row asks for against the value the graph holds, and those arrive in a
    // plain (or constant) column and a nullable one respectively, so these write the
    // present-value tag byte selectOptKeyAppendFunction' appenders write.
    //
    // @param keyType is the type the schema holds the property as, which the row's own
    // value is keyed in: the analyzer lets an integer constrain a double-typed property,
    // and the graph side keys the double it reads back.
    static NLKeyAppendFunction selectPlainMergeKeyAppendFunction(NLChunkKind kind, ValueType keyType);
    static NLKeyAppendFunction selectConstMergeKeyAppendFunction(ValueType valueType, ValueType keyType);
    static NLKeyAppendFunction selectOptMergeKeyAppendFunction(NLChunkKind kind, ValueType keyType);
    static NLKeyAppendFunction selectNullMergeKeyAppendFunction();

    // Block-repeat for an ID chunk of this kind (outer column).
    static NLBroadcastFunction selectBlockRepeatFunction(NLChunkKind kind);

    // Block-repeat for the count result chunk, which a limit truncates with factor 1.
    static NLBroadcastFunction selectCountBlockRepeatFunction();

    // Block-repeat for a constant chunk, which a limit over a projection of
    // constants alone cuts down to the one row it holds or to no row at all.
    static NLBroadcastFunction selectConstBlockRepeatFunction();

    // Tile for an ID chunk of this kind (inner column).
    static NLBroadcastFunction selectTileFunction(NLChunkKind kind);

    // Block-repeat for a nullable chunk of this kind (outer column).
    static NLBroadcastFunction selectOptBlockRepeatFunction(NLChunkKind kind);

    // Tile for a nullable chunk of this kind (inner column).
    static NLBroadcastFunction selectOptTileFunction(NLChunkKind kind);

    // The fill that lays a constant column's single value out over a step's rows,
    // for a nullable chunk of this kind (nl.broadcast_constant). A chunk
    // standing for every row is a ColumnConst where a literal bound it and a single-row
    // column where a kernel computed it over literals, so the value column picks the fill
    // beside its kind.
    static NLBroadcastConstantFunction selectConstantBroadcast(NLChunkKind kind, const Column* value);

    // Reads the single row a computation over constants wrote as a constant column
    // (nl.row_constant), for a plain chunk of this kind, a nullable one and a chunk of
    // tagged cells
    static NLUnaryFn selectRowConstant(NLChunkKind kind, const Column* row, LocalMemory* memory, Column*& result);
    static NLUnaryFn selectOptRowConstant(NLChunkKind kind, const Column* row, LocalMemory* memory, Column*& result);
    static NLUnaryFn selectCellRowConstant(const Column* row, LocalMemory* memory, Column*& result);

    // The broadcast of the null literal, whose rows are the absent value rather than
    // copies of a value the constant holds
    static NLBroadcastConstantFunction selectNullConstantBroadcast();

    // The list, map and map entry siblings: the constant lays its one view out over the step's rows
    static NLBroadcastConstantFunction selectConstantListBroadcast();
    static NLBroadcastConstantFunction selectConstantMapBroadcast();
    static NLBroadcastConstantFunction selectConstantCellBroadcast();

    // The boolean, node, edge, path and walk siblings, which ride the plain chunk their kind names
    static NLBroadcastConstantFunction selectConstantPlainBroadcast(NLChunkKind kind, const Column* value);

    // Block-repeat (outer column) and tile (inner column) for a !storage.any chunk: a
    // tagged scalar carries its own type, so there is no value type to dispatch on.
    static NLBroadcastFunction selectCellBlockRepeatFunction();
    static NLBroadcastFunction selectCellTileFunction();

    // Sort-accumulator append, emit-phase gather and 3-way compare for a !storage.any
    // chunk, so a heterogeneous unwind can be sorted and its rows re-emitted.
    static NLAppendFunction selectCellAppendFunction();
    static NLGatherFunction selectCellGatherFunction();
    static NLCompareFunction selectCellCompareFunction();

    // Distinct row key and non-null tally for a !storage.any chunk, so a heterogeneous
    // unwind can be deduped and counted.
    static NLKeyAppendFunction selectCellKeyAppendFunction();
    static NLCountFunction selectCellCountFunction();

    // Key-buffer gather-append and emit-phase range copy for a !storage.any chunk, so a
    // heterogeneous unwind's cells can be a grouping key rather than only a counted column.
    static NLGroupKeyGatherFunction selectCellGroupKeyGatherFunction(bool owns);
    static NLCopyFunction selectCellCopyFunction();

    static NLBroadcastFunction selectOptListBlockRepeatFunction();
    static NLBroadcastFunction selectOptListTileFunction();
    static NLAppendFunction selectOptListAppendFunction();

    // The append an accumulator collects a column of views with, and nothing for a column
    // of values: the value goes into the accumulator's own store, so it stands once the
    // loop that built it has moved on
    static NLOwnedAppendFunction selectOwnedAppendFunction(const Column* buffer);

    // The copy of a column of views into another store, whole or for some rows, and nothing
    // for a column of values
    static NLReownFunction selectReownFunction(const Column* column);
    static NLReownRowsFunction selectReownRowsFunction(const Column* column);
    static NLSwapFunction selectSwapFunction(const Column* column);
    static NLGatherFunction selectOptListGatherFunction();
    static NLCompareFunction selectOptListCompareFunction();
    static NLKeyAppendFunction selectOptListKeyAppendFunction();
    static NLCountFunction selectOptListCountFunction();
    static NLGroupKeyGatherFunction selectOptListGroupKeyGatherFunction(bool owns);
    static NLCopyFunction selectOptListCopyFunction();

    // Range copy for an ID chunk of this kind (skip suffix copy).
    static NLCopyFunction selectCopyFunction(NLChunkKind kind);

    // Range copy for the count result chunk, which a skip lifts to a chunk front.
    static NLCopyFunction selectCountCopyFunction();

    // Gather for a constant chunk, whose one value stands for every row gathered
    static NLGatherFunction selectConstGatherFunction();

    // Range copy for a nullable chunk of this kind (skip suffix copy).
    static NLCopyFunction selectOptCopyFunction(NLChunkKind kind);

    // Row-key serialization for a chunk / a nullable chunk of this kind. Used by a
    // serialized group hash table to build each row's key.
    static NLKeyAppendFunction selectKeyAppendFunction(NLChunkKind kind);
    static NLKeyAppendFunction selectOptKeyAppendFunction(NLChunkKind kind);

    // The packing of a grouping key's values into a fixed-width key: a chunk or a nullable
    // chunk of this kind. A chunk whose values have no fixed width - a string, a
    // list - packs with no handle.
    static NLKeyPacking selectKeyPacking(NLChunkKind kind);
    static NLKeyPacking selectOptKeyPacking(NLChunkKind kind);

    // Hash, equality and match test for a join key: a chunk or a nullable chunk of this
    // kind, a type-erased cell.
    // Used by nl.hash_join_collect to chain a build row under its hash and by
    // nl.hash_join_probe to find and confirm the build rows a probe row matches. Two values
    // `=` holds equal hash alike whatever chunk holds them, so a probe key of another type
    // than the build key is confirmed by selectCrossTypeKeyEqualFunction.
    static NLJoinKeyFunctions selectJoinKeyFunctions(NLChunkKind kind);
    static NLJoinKeyFunctions selectOptJoinKeyFunctions(NLChunkKind kind);
    static NLJoinKeyFunctions selectCellJoinKeyFunctions();
    static NLKeyEqualFunction selectCrossTypeKeyEqualFunction(const Column* probe, const Column* build);

    // Non-null row count for a COUNT. An ID chunk has no null rows, so countAllRows
    // is its handle (the row count); a nullable chunk of this kind counts only its
    // present values. Used by nl.count_update.
    static size_t countAllRows(const Column* column);
    static NLCountFunction selectOptCountFunction(NLChunkKind kind);

    // Non-null row count for a COUNT over a node, edge or edge-type ID chunk, whose null
    // is an invalid ID rather than a missing optional; null for a kind that has no such
    // row, which then keeps countAllRows. The grouped sibling folds the same tally per
    // group.
    static NLCountFunction selectIDCountFunction(NLChunkKind kind);
    static NLGroupAggregateFoldFunction selectGroupCountValidIDFold(NLChunkKind kind);

    // The same tallies over a path column, whose null is the empty path
    static NLCountFunction selectPathCountFunction();
    static NLGroupAggregateFoldFunction selectGroupCountPresentPathFold();

    // The fold of a keyless aggregate, selected from the reduction and the input's value
    // type, into the state its grouped counterpart keeps per group. Throws for a value type
    // the reduction cannot handle: sum/avg need a numeric or a duration type, min/max an
    // orderable one. Used by nl.aggregate_update.
    static NLAggregateFoldFunction selectAggregateFold(AggregateKind kind, ValueType inputType, bool owns);

    // The siblings reading a type-erased input column: stdev reduces its numeric cells, sum
    // and avg keep a tagged sum, min and max a cell
    static NLAggregateFoldFunction selectTaggedAggregateFold(AggregateKind kind, bool owns);

    // The grouped counterparts, selected for one aggregate of a grouped
    // aggregation. The state type is what a group keeps for the aggregate, constructed
    // when the group appears and finalized into a slice of groups at emit; fold
    // reduces a chunk's rows into the states of their groups. A keyless aggregate keeps the
    // same state for its one group.
    // They throw for a value type the reduction cannot handle, exactly as the keyless
    // selectors do (sum/avg need numeric or duration, min/max orderable). count and
    // count_distinct keep only a tally per group, so their state ignores the
    // value type. count's fold has an all-rows form (count(*) over an ID chunk) and a
    // present-values form (count(x) over a nullable value chunk); count_distinct's
    // has a chunk form, keyed as a whole-row DISTINCT keys the row, and a present-values
    // form keyed on the value's bytes - so, unlike count, an embedding column is rejected.
    static void selectGroupAggregateState(GroupAggregateKind kind,
                                          ValueType accumulatorType,
                                          NLGroupAggregateStateType& stateType);
    static NLGroupAggregateFoldFunction selectGroupAggregateFold(GroupAggregateKind kind, ValueType inputType, bool owns);

    // The siblings reading a type-erased input column, as selectTaggedAggregateFold's are.
    // sum and avg keep a tagged sum per group, min, max and first a cell.
    static NLGroupAggregateFoldFunction selectTaggedGroupAggregateFold(GroupAggregateKind kind, bool owns);
    static void selectTaggedGroupAggregateState(GroupAggregateKind kind, NLGroupAggregateStateType& stateType);
    static NLGroupAggregateFoldFunction selectGroupCountAllFold();
    static NLGroupAggregateFoldFunction selectGroupCountDistinctChunkFold(NLChunkKind kind);

    // The grouped count / count(DISTINCT) folds of a nullable chunk of this kind
    static NLGroupAggregateFoldFunction selectGroupCountOptFold(NLChunkKind kind);
    static NLGroupAggregateFoldFunction selectGroupCountDistinctOptFold(NLChunkKind kind);

    // The grouped count / count(DISTINCT) folds of a type-erased column of tagged
    // scalars, the column a heterogeneous UNWIND produces
    static NLGroupAggregateFoldFunction selectGroupCountCellFold();
    static NLGroupAggregateFoldFunction selectGroupCountDistinctCellFold();
    static NLGroupAggregateFoldFunction selectGroupCountOptListFold();
    static NLGroupAggregateFoldFunction selectGroupCountDistinctOptListFold();

    // The append (onto a key buffer's tail) for a chunk / a nullable chunk of this kind.
    // Used by nl.group_aggregate_update to grow the key buffers with each new group's key
    // values.
    static NLGroupKeyGatherFunction selectGroupKeyGather(NLChunkKind kind, bool owns);
    static NLGroupKeyGatherFunction selectOptGroupKeyGather(NLChunkKind kind, bool owns);

    // The collect fold for a nullable column of this kind: appends each present value to
    // its group's list in the flat value buffer, copying the views into the store if @param owns.
    static NLCollectFoldFunction selectCollectFold(NLChunkKind kind, bool owns, bool rowTags);
    static NLCollectFoldFunction selectCollectDistinctFold(NLChunkKind kind, bool owns);

    // The unwind value-emit / collect list-emit for a column of this kind: the drain-side
    // siblings of selectCollectFold, baked from the same kind.
    static NLUnwindCollectValueEmitFunction selectUnwindCollectValueEmit(NLChunkKind kind);

    // The row counts an nl.unwind reads its source column with: a list column drains its
    // elements, a type-erased column drains a cell tagged as a list and drops one tagged
    // null, a nullable value column drops its nulls, and a column holding a value in every
    // row spreads each of them to the single row it is.
    static NLUnwindElementCountFunction selectListUnwindElementCount(bool sourceIsNullable);
    static NLUnwindElementCountFunction selectTaggedUnwindElementCount();
    static NLUnwindElementCountFunction selectOptUnwindElementCount(NLChunkKind kind);
    static NLUnwindElementCountFunction selectValueUnwindElementCount();

    // The drains filling an nl.unwind's element chunk from a column whose cells hold more
    // than the element: a drained list fills the column its own element type names, and
    // only one whose elements share no type fills the type-erased column. A scalar column
    // needs none - its cells are the elements, gathered through the carry set.
    static NLUnwindElementEmitFunction selectListUnwindElementEmit(bool sourceIsNullable);
    static NLUnwindElementEmitFunction selectListUnwindValueEmit(bool sourceIsNullable, NLChunkKind kind);
    static NLUnwindElementEmitFunction selectListUnwindNodeEmit(bool sourceIsNullable);
    static NLUnwindElementEmitFunction selectListUnwindEdgeEmit(bool sourceIsNullable);
    static NLUnwindElementEmitFunction selectListUnwindPathEmit(bool sourceIsNullable);
    static NLUnwindElementEmitFunction selectTaggedUnwindElementEmit();
    static NLCollectListEmitFunction selectCollectListEmit(NLChunkKind kind);

    // The reads an nl.make_list takes one element out of a column with: a nullable value
    // column gives the value it holds or a tagged null, an entity the ID it holds or that
    // same null where an OPTIONAL MATCH left the ID invalid, a path the IDs it runs through
    // or that null where it holds none, a nested list the cell it holds in every row, a
    // type-erased column the cell under the tag it already carries, and a column owning its
    // characters a copy of them.
    static NLListItemReadFunction selectValueListItemRead(NLChunkKind kind);
    static NLListItemReadFunction selectNodeListItemRead();
    static NLListItemReadFunction selectEdgeListItemRead();
    static NLListItemReadFunction selectPathListItemRead();
    static NLListItemReadFunction selectNestedListItemRead();
    static NLListItemReadFunction selectNestedMapListItemRead();
    static NLListItemReadFunction selectOptNestedListItemRead();
    static NLListItemReadFunction selectTaggedListItemRead();

    // The reads an nl.make_map takes one value out of a column with, one per column kind as
    // for nl.make_list, plus a nested map as the cell it holds in every row.
    static NLMapValueReadFunction selectValueMapValueRead(NLChunkKind kind);
    static NLMapValueReadFunction selectNodeMapValueRead();
    static NLMapValueReadFunction selectEdgeMapValueRead();
    static NLMapValueReadFunction selectPathMapValueRead();
    static NLMapValueReadFunction selectNestedListMapValueRead();
    static NLMapValueReadFunction selectOptNestedListMapValueRead();
    static NLMapValueReadFunction selectNestedMapValueRead();
    static NLMapValueReadFunction selectTaggedMapValueRead();

    // The read an nl.range takes one bound out of a column with, which is a nullable
    // integer one however the query wrote the bound.
    static NLRangeBoundReadFunction selectRangeBoundRead(ValueType valueType);

    // The read taking a bound out of a column of type-erased cells, which raises on a row
    // whose cell holds no integer
    static NLRangeBoundReadFunction selectCellBoundRead(const Column* input);

    static NLPercentileReadFunction selectPercentileRead(ValueType valueType);

    // The read taking a percentile out of a column of type-erased cells, which raises on a
    // row whose cell holds no number
    static NLPercentileReadFunction selectCellPercentileRead(const Column* input);

    // Whether a cell of a list comprehension's source holds no list: a null one where a
    // column carries nulls, a cell tagged null where it carries tagged scalars, and never
    // where every cell is a list of its own
    static NLCellAbsentFunction selectPresentCell();
    static NLCellAbsentFunction selectListCellAbsent();
    static NLCellAbsentFunction selectTaggedCellAbsent();
    static NLCellAbsentFunction selectValueCellAbsent(NLChunkKind kind);

    // The fold and list-emit for a chunk of this kind holding a value in every row: a node
    // or an edge, whose invalid ID is the null an OPTIONAL MATCH left, or a scalar.
    static void selectCollectPlainHandlers(NLChunkKind kind,
                                           bool distinctValues,
                                           bool owns,
                                           bool rowTags,
                                           NLCollectFoldFunction& fold,
                                           NLCollectListEmitFunction& listEmit);

    // The handlers a collect of a list or a map column reads, @tparam Container being a
    // ListView or a MapView: the cells nest into a list of lists or a list of maps.
    template <typename Container>
    static void selectCollectContainerHandlers(bool distinctValues,
                                               bool owns,
                                               bool rowTags,
                                               NLCollectFoldFunction& fold,
                                               NLCollectListEmitFunction& listEmit);

    // The handlers a collect of a type-erased column reads: each cell keeps the type its
    // tag names, and a cell tagged null is dropped as Cypher's collect drops a null.
    static void selectCollectTaggedHandlers(bool distinctValues,
                                            bool owns,
                                            bool rowTags,
                                            NLCollectFoldFunction& fold,
                                            NLCollectListEmitFunction& listEmit);

    template <typename Container>
    static void selectCollectOptContainerHandlers(bool distinctValues,
                                                  bool owns,
                                                  bool rowTags,
                                                  NLCollectFoldFunction& fold,
                                                  NLCollectListEmitFunction& listEmit);

    // The handlers a collect of a path column reads: each path is buffered as a tagged cell,
    // and the null path is dropped as an invalid ID is.
    static void selectCollectPathHandlers(bool distinctValues,
                                          bool owns,
                                          bool rowTags,
                                          NLCollectFoldFunction& fold,
                                          NLCollectListEmitFunction& listEmit);

    // The with-null property fetch handler for an ID type (NodeID/EdgeID) and a
    // value type (types::Double, ...). The translator picks the specialization
    // from the resolved property and stores it as the statement's handler; only
    // the explicitly instantiated (ID, T) pairs in NLExecutor.cpp are available.
    template <typename ID, typename T>
    static void runPropertyFetch(NLExecutionContext* context, NLFunctionData* data);

private:
    NLExecutionContext _ctxt;
    const NLProgram* _prog {nullptr};

    // Search the index the loop names and keep its neighbours on the loop data, in the
    // types the two chunks carry. Holds the index' reader lock for the search alone.
    static void searchVectorIndex(NLExecutionContext* context, NLVectorSearchLoopData* loopData);

    template <SupportedType T>
    static void runScanNodesByPropertyValueLoopAs(NLExecutionContext* context,
                                                  NLScanByPropertyValueLoopData* loopData,
                                                  const NLScanByPropertyValueLoopData::Literal& literal);
};

}
