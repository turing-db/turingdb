#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "MATCH (n:Person) RETURN n.isFrench AS french, collect(n.name) AS names";
constexpr std::string_view BUILT_NAMES = "MATCH (n:Person) RETURN n.isFrench AS french, collect(toUpper(n.name)) AS names";
constexpr std::string_view STORED_OR_BUILT_NAMES = "MATCH (n:Person) "
                                                   "RETURN n.isFrench AS french, "
                                                   "collect(CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END) AS names";

constexpr std::string_view UNGROUPED_BUILT_NAMES = "MATCH (n:Person) RETURN collect(toUpper(n.name)) AS names";

constexpr std::string_view UNWOUND_STORED_NAMES = "MATCH (n:Person) WITH n.isFrench AS french, collect(n.name) AS names "
                                                  "UNWIND names AS name RETURN french, name";
constexpr std::string_view UNWOUND_BUILT_NAMES = "MATCH (n:Person) WITH n.isFrench AS french, collect(toUpper(n.name)) AS names "
                                                 "UNWIND names AS name RETURN french, name";

// The names each run of the CALL body builds are collected inside it, read after the body's
// scan has run its later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) RETURN collect(toUpper(n.name)) AS names } "
                                                "RETURN k, names";

// The collect after the CALL reads the names of the first run once the body has run again. The
// CALL hands its rows on step by step, so the collect groups by k to see one order of names.
constexpr std::string_view NAMES_PAST_A_CALL = "UNWIND [1, 2] AS k "
                                               "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name } "
                                               "RETURN k, collect(name) AS names";
constexpr std::string_view STORED_NAMES_PAST_A_CALL = "UNWIND [1, 2] AS k "
                                                      "CALL (k) { MATCH (n:Person) RETURN n.name AS name } "
                                                      "RETURN k, collect(name) AS names";

// A path holds its IDs in its row of the hop's column, which the hop writes again at its next step
constexpr std::string_view PATHS = "MATCH p = (n:Person)-->(m) RETURN n.name AS name, collect(p) AS paths";
constexpr std::string_view WALKS = "MATCH p = (n:Person)-[*1..2]->(m) RETURN n.name AS name, collect(p) AS paths";
constexpr std::string_view SORTED_WALKS = "MATCH p = (n:Person)-[*1..2]->(m) WITH n, p ORDER BY n.name "
                                          "RETURN n.name AS name, collect(p) AS paths";

size_t collectValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLCollectResetData*>(resetData)->getState()->collectedValues().getValueCount();
}

}

// A collect keeps a value as it is where the bytes its views point at outlive the collect's
// block, and copies it into its store otherwise
class CollectValueKeptViewsTest : public KeptViewsTest {
};

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
    expectTheRowsOfOneStep(UNGROUPED_BUILT_NAMES);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfAnUnwoundCollect) {
    expectTheRowsOfOneStep(UNWOUND_STORED_NAMES);
    expectTheRowsOfOneStep(UNWOUND_BUILT_NAMES);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfAProducerThatRanAgain) {
    expectTheRowsOfOneStep(NAMES_PAST_A_CALL);
    expectTheRowsOfOneStep(STORED_NAMES_PAST_A_CALL);
}

TEST_F(CollectValueKeptViewsTest, keepsTheRowsOfAPathPastItsStep) {
    expectTheRowsOfOneStep(PATHS);
    expectTheRowsOfOneStep(WALKS);
    expectTheRowsOfOneStep(SORTED_WALKS);
}

TEST_F(CollectValueKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(CollectValueKeptViewsTest, copiesNoStoredNameItUnwinds) {
    size_t count = 1;
    storedValueCount(UNWOUND_STORED_NAMES, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(CollectValueKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(CollectValueKeptViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(CollectValueKeptViewsTest, copiesTheNamesOfAProducerThatRunsAgain) {
    size_t count = 0;
    storedValueCount(NAMES_PAST_A_CALL, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_GT(count, 0u);
}
