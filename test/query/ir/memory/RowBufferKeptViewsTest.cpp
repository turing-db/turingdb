#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "CALL { MATCH (n:Person) RETURN n.name AS name "
                                          "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                          "RETURN name";
constexpr std::string_view BUILT_NAMES = "CALL { MATCH (n:Person) RETURN toUpper(n.name) AS name "
                                         "UNION ALL MATCH (n:Person) RETURN toLower(n.name) AS name } "
                                         "RETURN name";
constexpr std::string_view STORED_OR_BUILT_NAMES = "CALL { MATCH (n:Person) RETURN n.name AS name "
                                                   "UNION ALL MATCH (n:Person) RETURN toUpper(n.name) AS name } "
                                                   "RETURN name";

// The buffer of each CALL keeps the names one run of its body built, read after the body's scans
// have run their later steps
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) RETURN toUpper(n.name) AS name "
                                                "UNION ALL MATCH (n:Person) RETURN n.name AS name } "
                                                "RETURN k, name";

size_t rowValueCount(const NLFunctionData* resetData) {
    return static_cast<const NLRowResetData*>(resetData)->getState()->values().getValueCount();
}

}

// A row buffer keeps a column as it is where the bytes its views point at outlive the buffer's
// block, and copies it into its store otherwise
class RowBufferKeptViewsTest : public KeptViewsTest {
};

TEST_F(RowBufferKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(RowBufferKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
}

TEST_F(RowBufferKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(RowBufferKeptViewsTest, keepsTheRowsOfEachRunOfItsBlock) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(RowBufferKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runRowReset, &rowValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(RowBufferKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runRowReset, &rowValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(RowBufferKeptViewsTest, copiesOnlyTheNamesOneBranchBuilds) {
    size_t builtCount = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runRowReset, &rowValueCount, builtCount);

    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runRowReset, &rowValueCount, count);

    EXPECT_GT(count, 0u);
    EXPECT_EQ(2 * count, builtCount);
}
