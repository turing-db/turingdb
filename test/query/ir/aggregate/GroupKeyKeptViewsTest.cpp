#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

// Two keys, so the groups gather their key values from the rows rather than from a table of one
// string key, which keeps its own copy of each
constexpr std::string_view STORED_NAMES = "MATCH (n:Person) RETURN n.name AS name, n.isFrench AS french, count(*) AS people";
constexpr std::string_view BUILT_NAMES = "MATCH (n:Person) RETURN toUpper(n.name) AS name, n.isFrench AS french, count(*) AS people";
constexpr std::string_view STORED_OR_BUILT_NAMES = "MATCH (n:Person) "
                                                   "RETURN CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END AS name, "
                                                   "n.isFrench AS french, count(*) AS people";

constexpr std::string_view COLLECTED_BY_STORED_NAME = "MATCH (n:Person) RETURN n.name AS name, n.isFrench AS french, collect(n.age) AS ages";
constexpr std::string_view COLLECTED_BY_BUILT_NAME = "MATCH (n:Person) RETURN toUpper(n.name) AS name, n.isFrench AS french, collect(n.age) AS ages";

// The groups of each CALL keep the names one run of its body built, read after the body's scan
// has run its later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name, n.isFrench AS french, count(*) AS people } "
                                                "RETURN k, name, french, people";

// A table of one string key hands out its own copy of each key, which the next run of the CALL
// body overwrites, so the sort after the body copies the keys it collects
constexpr std::string_view ONE_KEY_OF_EACH_CALL = "MATCH (p:Person) "
                                                  "CALL (p) { MATCH (p)-[:KNOWS_WELL]->(f) RETURN p.name AS k, count(f) AS c } "
                                                  "RETURN k, c ORDER BY k";

size_t groupValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLGroupAggregateResetData*>(resetData)->getState()->groupTable().keyValues().getValueCount();
}

size_t collectValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLCollectResetData*>(resetData)->getState()->groupTable().keyValues().getValueCount();
}

}

// The groups of an aggregation or a collect keep a key as it is where the bytes its views point
// at outlive the groups' block, and copy it into their store otherwise
class GroupKeyKeptViewsTest : public KeptViewsTest {
};

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
}

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfOneKeySortedPastItsBlock) {
    expectTheRowsOfOneStep(ONE_KEY_OF_EACH_CALL);
}

TEST_F(GroupKeyKeptViewsTest, keepsTheRowsOfACollectByName) {
    expectTheRowsOfOneStep(COLLECTED_BY_STORED_NAME);
    expectTheRowsOfOneStep(COLLECTED_BY_BUILT_NAME);
}

TEST_F(GroupKeyKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(GroupKeyKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(GroupKeyKeptViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runGroupAggregateReset, &groupValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(GroupKeyKeptViewsTest, copiesNoStoredNameACollectGroupsBy) {
    size_t count = 1;
    storedValueCount(COLLECTED_BY_STORED_NAME, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(GroupKeyKeptViewsTest, copiesEachBuiltNameACollectGroupsBy) {
    size_t count = 0;
    storedValueCount(COLLECTED_BY_BUILT_NAME, &NLExecutor::runCollectReset, &collectValueCount, count);

    EXPECT_GT(count, 0u);
}
