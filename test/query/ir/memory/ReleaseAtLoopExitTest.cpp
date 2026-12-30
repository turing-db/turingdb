#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>

#include "IRListSettings.h"
#include "NLDependentBuffer.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLValueStore.h"

#include "buffers/RawBuffer.h"

#include "AllocationCounter.h"
#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The top-level loop over i runs a CALL per row, whose union meets in a row buffer of the body;
// the groups at the root copy the names they keep, and read them once the loop has exited
constexpr std::string_view GROUPS_AFTER_THE_LOOP = "UNWIND [1, 2, 3] AS i "
                                                   "CALL (i) { MATCH (n:Person) RETURN toUpper(n.name) AS name "
                                                   "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                                   "RETURN name, i % 2 AS odd, count(*) AS people";

constexpr std::string_view LIMITED_LOOP = "UNWIND [1, 2, 3] AS i "
                                          "CALL (i) { MATCH (n:Person) RETURN toUpper(n.name) AS name "
                                          "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                          "RETURN i, name LIMIT 5";

// Two top-level loops, one after the other: the second starts once the first has exited
constexpr std::string_view TWO_LOOPS = "UNWIND [1, 2] AS i "
                                       "CALL (i) { MATCH (n:Person) RETURN toUpper(n.name) AS name "
                                       "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                       "WITH collect(name) AS names "
                                       "UNWIND [3, 4] AS j "
                                       "CALL (j) { MATCH (n:Person) RETURN toLower(n.name) AS name "
                                       "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                       "RETURN size(names) AS kept, name, j";

// The lists are lazy constants, filled on the loop's first step and owned by the run: the sort at
// the root keeps them as they are and reads them once the loop has exited
constexpr std::string_view LAZY_CONSTANTS_PAST_THE_LOOP = "UNWIND [2, 1] AS n "
                                                          "RETURN n, split(['a,b', null][0], ',') AS parts, "
                                                          "split(['a,b', null][0], ',') + ['c'] AS joined ORDER BY n";

// The row buffer of the CALL is filled, drained and filled again on each row of i, in a loop
// nested in the top-level loop over the chunks of i. It copies the names @param firstName builds.
std::string refilledOnEachRow(size_t rowCount, std::string_view firstName) {
    return "UNWIND range(1, " + std::to_string(rowCount) + ") AS i "
           "CALL (i) { MATCH (n:Person) RETURN " + std::string(firstName) + " AS name "
           "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
           "RETURN count(name) AS names";
}

constexpr std::string_view NODES = "!db.column<!storage.node_id>";
constexpr std::string_view STRING = "!db.column<!storage.nullable<!storage.string>>";

// MATCH (s:Person)-->(d1) WITH s, d1 ORDER BY d1 MATCH (d1)-->(d2) RETURN s, d1, d2 and the
// upper case names of d1 and d2. %JOIN1% and %JOIN2% compute each hop.
constexpr std::string_view TWO_HOPS_AROUND_A_SORT = R"mlir(
func.func @main() {
%FACTOR%  %s = db.scan_nodes_by_label(["Person"]) : %NODES%
%JOIN1%  %ss, %sd, %su = db.sort(%sa, %d1, %u1) keys [1] ascending [true] : (%NODES%, %NODES%, %STRING%) -> (%NODES%, %NODES%, %STRING%)
%JOIN2%  db.output(%first, %d1b, %firstUpper, %d2, %u2) names ["s", "d1", "name1", "d2", "name2"] : %NODES%, %NODES%, %STRING%, %NODES%, %STRING%
  return
}
)mlir";

// The hops as a dependent factor both joins call: the second, in the loop draining the sort,
// runs after the first loop exited, and keys on d1, so it adds the rows of new keys
constexpr std::string_view DEPARTURES = R"mlir(  %departures = db.dependent_factor {
  ^bb0(%k: %NODES%):
    %k1, %e, %t, %d = db.get_out_edges(%k, {}) : (%NODES%) -> (%NODES%, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, %NODES%)
    %name = db.get_node_properties(%d, "name") : (%NODES%) -> %STRING%
    %upper = db.to_upper(%name) : (%STRING%) -> %STRING%
    db.yield %k1, %d, %upper : %NODES%, %NODES%, %STRING%
  }
)mlir";

constexpr std::string_view FIRST_JOIN = R"mlir(  %sa, %d1, %u1 = db.dependent_join(%departures, %s, {}) : (!db.dependent_factor, %NODES%) -> (%NODES%, %NODES%, %STRING%)
)mlir";

constexpr std::string_view SECOND_JOIN = R"mlir(  %d1b, %d2, %u2, %first, %firstUpper = db.dependent_join(%departures, %sd, {%ss, %su}) : (!db.dependent_factor, %NODES%, %NODES%, %STRING%) -> (%NODES%, %NODES%, %STRING%, %NODES%, %STRING%)
)mlir";

constexpr std::string_view FIRST_HOP = R"mlir(  %sa, %e1, %t1, %d1 = db.get_out_edges(%s, {}) : (%NODES%) -> (%NODES%, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, %NODES%)
  %n1 = db.get_node_properties(%d1, "name") : (%NODES%) -> %STRING%
  %u1 = db.to_upper(%n1) : (%STRING%) -> %STRING%
)mlir";

constexpr std::string_view SECOND_HOP = R"mlir(  %d1b, %e2, %t2, %d2, %first, %firstUpper = db.get_out_edges(%sd, {%ss, %su}) : (%NODES%, %NODES%, %STRING%) -> (%NODES%, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, %NODES%, %NODES%, %STRING%)
  %n2 = db.get_node_properties(%d2, "name") : (%NODES%) -> %STRING%
  %u2 = db.to_upper(%n2) : (%STRING%) -> %STRING%
)mlir";

void replaceAll(std::string& text, std::string_view from, std::string_view to) {
    for (size_t at = text.find(from); at != std::string::npos; at = text.find(from, at + to.size())) {
        text.replace(at, from.size(), to);
    }
}

void twoHopsAroundASort(std::string_view factor, std::string_view firstJoin, std::string_view secondJoin, std::string& program) {
    program = TWO_HOPS_AROUND_A_SORT;
    replaceAll(program, "%FACTOR%", factor);
    replaceAll(program, "%JOIN1%", firstJoin);
    replaceAll(program, "%JOIN2%", secondJoin);
    replaceAll(program, "%NODES%", NODES);
    replaceAll(program, "%STRING%", STRING);
}

// The store a release names, alone or as a row buffer's
NLValueStore* releasedStore(const NLHolderRelease& release) {
    if (NLRowState* rows = release.getIf<NLRowState>()) {
        return &rows->values();
    }

    return release.getIf<NLValueStore>();
}

// What the stores a release names still hold: their values and, for each, one if its handles
// still hold a chunk
size_t heldAfterRelease(const NLFunctionData* data) {
    const NLReleaseData* releaseData = static_cast<const NLReleaseData*>(data);

    size_t held = 0;
    for (const NLHolderRelease& release : releaseData->getReleases()) {
        if (const NLValueStore* store = releasedStore(release)) {
            held += store->getValueCount();
            held += store->getHandles().holdsChunks() ? 1 : 0;
        }
    }

    return held;
}

size_t releasedStoreCount(const NLFunctionData* data) {
    const NLReleaseData* releaseData = static_cast<const NLReleaseData*>(data);

    return std::ranges::count_if(releaseData->getReleases(), [](const NLHolderRelease& release) {
        return releasedStore(release) != nullptr;
    });
}

size_t dependentValueCount(const NLFunctionData* data) {
    return static_cast<const NLDependentResetData*>(data)->getBuffer()->values().getValueCount();
}

}

// A loop the function body runs once frees what the steps inside it own when it exits, since
// it does not run again in this run; a loop inside another loop frees nothing
class ReleaseAtLoopExitTest : public KeptViewsTest {
protected:
    void runExecutor(NLExecutor& executor) override {
        const AllocationCounter counter;
        executor.run();
        _runAllocations = counter.getCount();
    }

    // The allocations the run of @param query at chunk size 2 makes
    size_t runAllocations(const std::string& query) {
        size_t stores = 0;
        storedValueCount(query, &NLExecutor::runRelease, &releasedStoreCount, stores);
        EXPECT_GT(stores, 0u) << query;

        return _runAllocations;
    }

    size_t _runAllocations {0};
};

TEST_F(ReleaseAtLoopExitTest, readsWhatTheRootCopiedOnceTheLoopExited) {
    expectTheRowsOfOneStep(GROUPS_AFTER_THE_LOOP);
}

TEST_F(ReleaseAtLoopExitTest, releasesTheLoopThatExitsThroughALimit) {
    expectTheRowsOfOneStep(LIMITED_LOOP);

    size_t held = 1;
    storedValueCount(LIMITED_LOOP, &NLExecutor::runRelease, &heldAfterRelease, held);

    EXPECT_EQ(held, 0u);
}

TEST_F(ReleaseAtLoopExitTest, readsTheRowsOfTwoLoopsOneAfterTheOther) {
    expectTheRowsOfOneStep(TWO_LOOPS);
}

TEST_F(ReleaseAtLoopExitTest, releasesTheRowBufferOfTheFirstLoopOnceItExits) {
    size_t stores = 0;
    storedValueCount(TWO_LOOPS, &NLExecutor::runRelease, &releasedStoreCount, stores);
    EXPECT_GT(stores, 0u);

    size_t held = 1;
    storedValueCount(TWO_LOOPS, &NLExecutor::runRelease, &heldAfterRelease, held);
    EXPECT_EQ(held, 0u);
}

TEST_F(ReleaseAtLoopExitTest, keepsWhatALazyConstantFilledInTheLoopOwns) {
    const bool joinsByDefault = IRListSettings::joinsEveryList();

    for (const bool joins : {false, true}) {
        IRListSettings::setJoinsEveryList(joins);
        expectTheRowsOfOneStep(LAZY_CONSTANTS_PAST_THE_LOOP);
    }

    IRListSettings::setJoinsEveryList(joinsByDefault);
}

TEST_F(ReleaseAtLoopExitTest, keepsTheChunksOfABufferRefilledInANestedLoop) {
    expectTheRowsOfOneStep(refilledOnEachRow(40, "toUpper(n.name)"));

    const size_t fewCopies = runAllocations(refilledOnEachRow(10, "toUpper(n.name)")) - runAllocations(refilledOnEachRow(10, "n.name"));
    const size_t manyCopies = runAllocations(refilledOnEachRow(40, "toUpper(n.name)")) - runAllocations(refilledOnEachRow(40, "n.name"));

    if constexpr (BUFFERS_KEEP_CHUNKS) {
        EXPECT_EQ(manyCopies, fewCopies);
    }
}

TEST_F(ReleaseAtLoopExitTest, keepsWhatASubroutineOfTwoLoopsWritesPastTheFirst) {
    std::string chain;
    twoHopsAroundASort("", FIRST_HOP, SECOND_HOP, chain);

    std::string joins;
    twoHopsAroundASort(DEPARTURES, FIRST_JOIN, SECOND_JOIN, joins);

    Rows expected;
    size_t held = 0;
    runDBProgram(chain, 65536, &NLExecutor::runRelease, &heldAfterRelease, expected, held);
    ASSERT_FALSE(expected.empty());

    for (const size_t chunkSize : {size_t {2}, size_t {7}, size_t {65536}}) {
        Rows rows;
        size_t copied = 0;
        runDBProgram(joins, chunkSize, &NLExecutor::runDependentReset, &dependentValueCount, rows, copied);

        EXPECT_EQ(rows, expected) << "at chunk size " << chunkSize;
        EXPECT_GT(copied, 0u) << "at chunk size " << chunkSize;
    }
}
