#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "MATCH (n:Person) RETURN n.isFrench AS french, min(n.name) AS lowest, max(n.name) AS highest";
constexpr std::string_view BUILT_NAMES = "MATCH (n:Person) "
                                         "RETURN n.isFrench AS french, min(toUpper(n.name)) AS lowest, max(toUpper(n.name)) AS highest";
constexpr std::string_view STORED_OR_BUILT_NAMES = "MATCH (n:Person) "
                                                   "WITH n.isFrench AS french, CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END AS name "
                                                   "RETURN french, min(name) AS lowest, max(name) AS highest";

constexpr std::string_view STORED_NAMES_OF_ALL = "MATCH (n:Person) RETURN min(n.name) AS lowest, max(n.name) AS highest";
constexpr std::string_view BUILT_NAMES_OF_ALL = "MATCH (n:Person) RETURN min(toUpper(n.name)) AS lowest, max(toUpper(n.name)) AS highest";
constexpr std::string_view STORED_OR_BUILT_NAMES_OF_ALL = "MATCH (n:Person) "
                                                          "WITH CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END AS name "
                                                          "RETURN min(name) AS lowest, max(name) AS highest";

constexpr std::string_view STORED_NAMES_BESIDE_A_COLLECT = "MATCH (n:Person) "
                                                           "RETURN n.isFrench AS french, collect(n.age) AS ages, min(n.name) AS lowest";
constexpr std::string_view BUILT_NAMES_BESIDE_A_COLLECT = "MATCH (n:Person) "
                                                          "RETURN n.isFrench AS french, collect(n.age) AS ages, min(toUpper(n.name)) AS lowest";

// The names each run of the CALL body builds are kept inside it, read after the body's scan has
// run its later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) RETURN min(toUpper(n.name)) AS lowest, max(toUpper(n.name)) AS highest } "
                                                "RETURN k, lowest, highest";

// The extremes after the CALL read a name of the first run once the body has run again
constexpr std::string_view NAMES_PAST_A_CALL = "UNWIND [1, 2] AS k "
                                               "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name } "
                                               "RETURN k, min(name) AS lowest, max(name) AS highest";
constexpr std::string_view NAMES_OF_ALL_PAST_A_CALL = "UNWIND [1, 2] AS k "
                                                      "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name } "
                                                      "RETURN min(name) AS lowest, max(name) AS highest";

constexpr std::string_view NAMES_PROGRAM = R"(func.func @main() {
  %n = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %french = db.get_node_properties(%n, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %name = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %upper = db.to_upper(%name) : (!db.column<!storage.nullable<!storage.string>>) -> !db.column<!storage.nullable<!storage.string>>
  %g:2 = db.group_aggregate(%french, %FIRST%) keys 1 aggregates [first] : (!db.column<!storage.nullable<i1>>, !db.column<!storage.nullable<!storage.string>>) -> (!db.column<!storage.nullable<i1>>, !db.column<!storage.nullable<!storage.string>>)
  db.output(%g#0, %g#1) names ["french", "first"] : !db.column<!storage.nullable<i1>>, !db.column<!storage.nullable<!storage.string>>
  return
}
)";

size_t groupValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLGroupAggregateResetData*>(resetData)->getState()->aggregates().getValues().getValueCount();
}

size_t aggregateValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLAggregateResetData*>(resetData)->getState()->getValues().getActive().getValueCount();
}

size_t collectAggregateValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLCollectResetData*>(resetData)->getState()->aggregates().getValues().getValueCount();
}

}

// A min, a max or a first keeps its value as it is where the bytes its views point at outlive
// the aggregate's block, and copies it into its store otherwise
class KeptValueViewsTest : public KeptViewsTest {
protected:
    // The rows of the first of @param firstOf in each group, and the values the groups copied
    void expectTheProgramRowsOfOneStep(std::string_view firstOf, size_t& count) {
        std::string program(NAMES_PROGRAM);
        program.replace(program.find("%FIRST%"), 7, firstOf);

        Rows expected;
        size_t expectedCount = 0;
        runDBProgram(program, 65536, &NLExecutor::runGroupAggregateReset, &groupValueCount, expected, expectedCount);
        ASSERT_FALSE(expected.empty()) << program;

        for (const size_t chunkSize : {size_t {2}, size_t {7}}) {
            Rows rows;
            runDBProgram(program, chunkSize, &NLExecutor::runGroupAggregateReset, &groupValueCount, rows, count);
            EXPECT_EQ(rows, expected) << program << "\nat chunk size " << chunkSize;
        }
    }
};

TEST_F(KeptValueViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
    expectTheRowsOfOneStep(STORED_NAMES_OF_ALL);
    expectTheRowsOfOneStep(STORED_NAMES_BESIDE_A_COLLECT);
}

TEST_F(KeptValueViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
    expectTheRowsOfOneStep(BUILT_NAMES_OF_ALL);
    expectTheRowsOfOneStep(BUILT_NAMES_BESIDE_A_COLLECT);
}

TEST_F(KeptValueViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES_OF_ALL);
}

TEST_F(KeptValueViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(KeptValueViewsTest, keepsTheRowsOfAProducerThatRanAgain) {
    expectTheRowsOfOneStep(NAMES_PAST_A_CALL);
    expectTheRowsOfOneStep(NAMES_OF_ALL_PAST_A_CALL);
}

TEST_F(KeptValueViewsTest, keepsTheFirstStoredNameAsItIs) {
    size_t count = 1;
    expectTheProgramRowsOfOneStep("%name", count);

    EXPECT_EQ(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesTheFirstBuiltName) {
    size_t count = 0;
    expectTheProgramRowsOfOneStep("%upper", count);

    EXPECT_GT(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesNoStoredNameOfAll) {
    size_t count = 1;
    storedValueCount(STORED_NAMES_OF_ALL, &NLExecutor::runAggregateReset, &aggregateValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesNoStoredNameBesideACollect) {
    size_t count = 1;
    storedValueCount(STORED_NAMES_BESIDE_A_COLLECT, &NLExecutor::runCollectReset, &collectAggregateValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);
    EXPECT_GT(count, 0u);

    count = 0;
    storedValueCount(BUILT_NAMES_OF_ALL, &NLExecutor::runAggregateReset, &aggregateValueCount, count);
    EXPECT_GT(count, 0u);

    count = 0;
    storedValueCount(BUILT_NAMES_BESIDE_A_COLLECT, &NLExecutor::runCollectReset, &collectAggregateValueCount, count);
    EXPECT_GT(count, 0u);
}

TEST_F(KeptValueViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);
    EXPECT_GT(count, 0u);

    count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES_OF_ALL, &NLExecutor::runAggregateReset, &aggregateValueCount, count);
    EXPECT_GT(count, 0u);
}
