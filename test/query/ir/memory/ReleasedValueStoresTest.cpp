#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "NLExecutor.h"
#include "NLFunctionData.h"
#include "NLProgramAggregates.h"
#include "NLProgramLists.h"
#include "NLProgramProperties.h"
#include "NLProgramRows.h"
#include "NLProgramScans.h"
#include "NLProgramSubqueries.h"
#include "NLValueStore.h"
#include "QueryStatus.h"

#include "ID.h"
#include "metadata/PropertyType.h"
#include "versioning/ChangeID.h"

#include "IRTestRows.h"
#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view COMPREHENSION = "MATCH (n:Person) RETURN [x IN [n.name, n.dob] | toUpper(x)] AS names";

constexpr std::string_view REDUCE = "MATCH (n:Person) RETURN reduce(s = '', x IN [n.name, n.dob] | s + x) AS joined";

constexpr std::string_view PATTERN_COMPREHENSION = "MATCH (n:Person) RETURN [(n)-->(m) | m.name] AS names";

// The CALL runs once per person, in a loop of rows inside the loop over the people. An extreme
// of the names it builds is copied, where one of the stored names would not be.
constexpr std::string_view AGGREGATE = "MATCH (n:Person) CALL (n) { MATCH (n)-->(m) RETURN min(toUpper(m.name)) AS least } "
                                       "RETURN n.name, least";

constexpr std::string_view GROUP_AGGREGATE = "MATCH (n:Person) CALL (n) { MATCH (n)-->(m) RETURN m.age AS age, max(toUpper(m.name)) AS most } "
                                             "RETURN n.name, age, most";

constexpr std::string_view COLLECT_AGGREGATE = "MATCH (n:Person) CALL (n) { MATCH (n)-->(m) RETURN collect(m.name) AS names, max(toUpper(m.name)) AS most } "
                                               "RETURN n.name, names, most";

// The second statement of a change reads the names the first one wrote out of the write buffer
constexpr std::string_view WRITES_THE_NAMES = "MATCH (n:Person) SET n.name = n.name + '!'";
constexpr std::string_view READS_THE_WRITTEN_NAMES = "MATCH (n:Person) RETURN n.name";

// The slot is emptied at each step of the loop over the people, and the fill keeps the first
// upper-cased name of a hop, which a loop inside it built
constexpr std::string_view LAZY_CONSTANT = R"mlir(
func.func @main() {
  %name = nl.get_property_type("name")
  %people = nl.scan_nodes_by_label(["Person"])
  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {
    %slot, %kept = nl.lazy_slot : !nl.chunk<!storage.nullable<!storage.string>>
    %edges = nl.get_out_edges(%p, {})
    nl.for %source, %edge, %type, %target in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {
      %names = nl.get_node_properties(%target, %name) : !nl.chunk<!storage.nullable<!storage.string>>
      %upper = nl.to_upper %names : (!nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
      nl.lazy_fill %slot, %target : !nl.chunk<!storage.node_id> {
      ^bb0(%row: !nl.chunk<!storage.node_id>):
        %first = nl.row_tags %row : !nl.chunk<!storage.node_id>
        %firstUpper = nl.gather %first, (%upper) : (!nl.chunk<ui64>, !nl.chunk<!storage.nullable<!storage.string>>) -> !nl.chunk<!storage.nullable<!storage.string>>
        nl.lazy_yield %firstUpper : !nl.chunk<!storage.nullable<!storage.string>>
      }
      nl.output(%names, %kept) : !nl.chunk<!storage.nullable<!storage.string>>, !nl.chunk<!storage.nullable<!storage.string>>
    }
  }
  func.return
}
)mlir";

// The data of the statement of @param stmts that @param handler runs
template <typename Data>
Data* findStmt(const NLStmtContainer* stmts, NLHandlerFunction handler) {
    for (const NLFunctionDescriptor& stmt : stmts->stmts()) {
        if (stmt.getFunction() == handler) {
            return static_cast<Data*>(stmt.getData());
        }
    }

    ADD_FAILURE() << "the loop runs no such statement";
    return nullptr;
}

const NLStmtContainer* scanBody(const NLFunctionData* scan) {
    return static_cast<const NLScanLoopData*>(scan)->getStmts();
}

// The body of the loop of rows that runs the CALL once per person
const NLStmtContainer* eachRowBody(const NLFunctionData* scan) {
    const NLEachRowLoopData* eachRow = findStmt<NLEachRowLoopData>(scanBody(scan), &NLExecutor::runEachRowLoop);
    return eachRow ? eachRow->getStmts() : nullptr;
}

size_t comprehensionValues(const NLFunctionData* scan) {
    NLListComprehensionData* comprehension = findStmt<NLListComprehensionData>(scanBody(scan), &NLExecutor::runListComprehension);
    return comprehension ? comprehension->stagedValues().getValueCount() : 0;
}

size_t accumulatorValues(const NLFunctionData* scan) {
    NLFoldData* fold = findStmt<NLFoldData>(scanBody(scan), &NLExecutor::runReduce);
    return fold ? fold->accumulatorValues().getActive().getValueCount() : 0;
}

size_t patternComprehensionValues(const NLFunctionData* scan) {
    const NLRowListsResetData* reset = findStmt<NLRowListsResetData>(scanBody(scan), &NLExecutor::runRowListsReset);
    return reset ? reset->getState()->stagedValues().getValueCount() : 0;
}

size_t aggregateValues(const NLFunctionData* scan) {
    const NLStmtContainer* body = eachRowBody(scan);
    const NLAggregateResetData* reset = body ? findStmt<NLAggregateResetData>(body, &NLExecutor::runAggregateReset) : nullptr;
    return reset ? reset->getState()->getValues().getActive().getValueCount() : 0;
}

size_t groupAggregateValues(const NLFunctionData* scan) {
    const NLStmtContainer* body = eachRowBody(scan);
    const NLGroupAggregateResetData* reset = body ? findStmt<NLGroupAggregateResetData>(body, &NLExecutor::runGroupAggregateReset) : nullptr;
    return reset ? reset->getState()->aggregates().getValues().getValueCount() : 0;
}

size_t collectAggregateValues(const NLFunctionData* scan) {
    const NLStmtContainer* body = eachRowBody(scan);
    const NLCollectResetData* reset = body ? findStmt<NLCollectResetData>(body, &NLExecutor::runCollectReset) : nullptr;
    return reset ? reset->getState()->aggregates().getValues().getValueCount() : 0;
}

size_t fetchedValues(const NLFunctionData* scan) {
    NLPropertyFetchData* fetch = findStmt<NLPropertyFetchData>(scanBody(scan), &NLExecutor::runPropertyFetch<NodeID, types::String>);
    return fetch ? fetch->fetchedValues().getValueCount() : 0;
}

size_t lazyValues(const NLFunctionData* scan) {
    const NLLazySlotData* slot = findStmt<NLLazySlotData>(scanBody(scan), &NLExecutor::runLazySlot);
    return slot ? slot->getState()->values().getValueCount() : 0;
}

}

// A loop the function body runs once frees, when it exits, the values that the aggregates,
// comprehensions, folds and lazy constants of its steps copied
class ReleasedValueStoresTest : public KeptViewsTest {
protected:
    // The values @param valueCount reads in the loop over the people once a run of @param query ended
    size_t heldAfterTheLoop(std::string_view query, ValueCountFunction valueCount) {
        size_t held = 0;
        storedValueCount(query, &NLExecutor::runScanNodesByLabelLoop, valueCount, held);
        return held;
    }
};

TEST_F(ReleasedValueStoresTest, freesWhatAListComprehensionStaged) {
    expectTheRowsOfOneStep(COMPREHENSION);
    EXPECT_EQ(heldAfterTheLoop(COMPREHENSION, &comprehensionValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesTheAccumulatorsOfAReduce) {
    expectTheRowsOfOneStep(REDUCE);
    EXPECT_EQ(heldAfterTheLoop(REDUCE, &accumulatorValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesWhatAPatternComprehensionStaged) {
    expectTheRowsOfOneStep(PATTERN_COMPREHENSION);
    EXPECT_EQ(heldAfterTheLoop(PATTERN_COMPREHENSION, &patternComprehensionValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesTheExtremeOfAnAggregate) {
    expectTheRowsOfOneStep(AGGREGATE);
    EXPECT_EQ(heldAfterTheLoop(AGGREGATE, &aggregateValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesTheExtremesOfAGroupedAggregate) {
    expectTheRowsOfOneStep(GROUP_AGGREGATE);
    EXPECT_EQ(heldAfterTheLoop(GROUP_AGGREGATE, &groupAggregateValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesTheExtremesOfTheAggregatesOfACollect) {
    expectTheRowsOfOneStep(COLLECT_AGGREGATE);
    EXPECT_EQ(heldAfterTheLoop(COLLECT_AGGREGATE, &collectAggregateValues), 0u);
}

TEST_F(ReleasedValueStoresTest, freesWhatALazyConstantKept) {
    Rows rows;
    size_t held = 0;
    runProgram(LAZY_CONSTANT, 2, &NLExecutor::runScanNodesByLabelLoop, &lazyValues, rows, held);

    EXPECT_FALSE(rows.empty());
    EXPECT_EQ(held, 0u);
}

TEST_F(ReleasedValueStoresTest, freesTheValuesAPropertyReadFetchedFromItsChange) {
    ChangeID changeID;
    openChange(changeID);

    const QueryStatus status = runWrite(WRITES_THE_NAMES, changeID);
    ASSERT_TRUE(status.isOk()) << status.getError();

    size_t held = 0;
    storedValueCount(READS_THE_WRITTEN_NAMES, changeID, &NLExecutor::runScanNodesByLabelLoop, &fetchedValues, held);
    EXPECT_EQ(held, 0u);
}
