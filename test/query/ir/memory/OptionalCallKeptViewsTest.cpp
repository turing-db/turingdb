#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "OPTIONAL CALL { MATCH (n:Person) RETURN n.name AS name } RETURN name";
constexpr std::string_view BUILT_NAMES = "OPTIONAL CALL { MATCH (n:Person) RETURN toUpper(n.name) AS name } RETURN name";
constexpr std::string_view STORED_OR_BUILT_NAMES = "OPTIONAL CALL { MATCH (n:Person) "
                                                   "RETURN CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END AS name } "
                                                   "RETURN name";

// The buffer of each OPTIONAL CALL keeps the names one run of its body built, read after the
// body's scan has run its later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "OPTIONAL CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name } "
                                                "RETURN k, name";

// Every row the body misses comes back with the upper case name its step built
constexpr std::string_view MISSED_NAMES = "MATCH (n:Person) WITH toUpper(n.name) AS upper "
                                          "OPTIONAL CALL (upper) { MATCH (m:Person) WHERE m.name = upper RETURN m.name AS name } "
                                          "RETURN upper, name";

size_t optionalValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLOptionalResetData*>(resetData)->getState()->values().getValueCount();
}

}

// The buffer of an OPTIONAL CALL keeps a column as it is where the bytes its views point at
// outlive the buffer's block, and copies it into its store otherwise
class OptionalCallKeptViewsTest : public KeptViewsTest {
};

TEST_F(OptionalCallKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(OptionalCallKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
}

TEST_F(OptionalCallKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(OptionalCallKeptViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(OptionalCallKeptViewsTest, keepsTheRowsItsBodyMissed) {
    expectTheRowsOfOneStep(MISSED_NAMES);
}

TEST_F(OptionalCallKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runOptionalReset, &optionalValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(OptionalCallKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runOptionalReset, &optionalValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(OptionalCallKeptViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runOptionalReset, &optionalValueCount, count);

    EXPECT_GT(count, 0u);
}
