#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string_view>
#include <vector>

#include "IRRecordSettings.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "NLProgramRecords.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view STORED_NAMES = "MATCH (n:Person) WITH collect({name: n.name}) AS rows "
                                          "UNWIND rows AS r RETURN r.name AS name";
constexpr std::string_view BUILT_NAMES = "MATCH (n:Person) WITH collect({name: toUpper(n.name)}) AS rows "
                                         "UNWIND rows AS r RETURN r.name AS name";
constexpr std::string_view STORED_OR_BUILT_NAMES = "MATCH (n:Person) "
                                                   "WITH collect({name: CASE WHEN n.isFrench THEN n.name ELSE toUpper(n.name) END}) AS rows "
                                                   "UNWIND rows AS r RETURN r.name AS name";

// The records each CALL keeps outlive its run, read after the next run has built its own names
constexpr std::string_view NAMES_OF_EACH_CALL = "UNWIND [1, 2] AS k "
                                                "CALL (k) { MATCH (n:Person) WITH collect({name: toUpper(n.name)}) AS rows "
                                                "UNWIND rows AS r RETURN r.name AS name } "
                                                "RETURN k, name";

size_t recordValueCount(const NLFunctionData* resetData) {
    size_t count = 0;
    for (const std::unique_ptr<NLRecordTable>& table : static_cast<const NLRecordTablesResetData*>(resetData)->tables()) {
        count += table->values().getValueCount();
    }

    return count;
}

}

// A record table keeps a field as it is where the bytes its views point at live for the run, and
// copies it into its store otherwise
class RecordTableKeptViewsTest : public KeptViewsTest {
protected:
    RecordTableKeptViewsTest() {
        IRRecordSettings::setKeepsCollectedRecords(true);
    }

    ~RecordTableKeptViewsTest() override {
        IRRecordSettings::setKeepsCollectedRecords(_keptByDefault);
    }

    const bool _keptByDefault {IRRecordSettings::keepsCollectedRecords()};
};

TEST_F(RecordTableKeptViewsTest, keepsTheRowsOfAStoredName) {
    expectTheRowsOfOneStep(STORED_NAMES);
}

TEST_F(RecordTableKeptViewsTest, keepsTheRowsOfABuiltName) {
    expectTheRowsOfOneStep(BUILT_NAMES);
}

TEST_F(RecordTableKeptViewsTest, keepsTheRowsOfANameStoredOrBuilt) {
    expectTheRowsOfOneStep(STORED_OR_BUILT_NAMES);
}

TEST_F(RecordTableKeptViewsTest, keepsTheRowsOfEachRunOfACall) {
    expectTheRowsOfOneStep(NAMES_OF_EACH_CALL);
}

TEST_F(RecordTableKeptViewsTest, copiesNoStoredName) {
    size_t count = 1;
    storedValueCount(STORED_NAMES, &NLExecutor::runRecordTablesReset, &recordValueCount, count);

    EXPECT_EQ(count, 0u);
}

TEST_F(RecordTableKeptViewsTest, copiesEachBuiltName) {
    size_t count = 0;
    storedValueCount(BUILT_NAMES, &NLExecutor::runRecordTablesReset, &recordValueCount, count);

    EXPECT_GT(count, 0u);
}

TEST_F(RecordTableKeptViewsTest, copiesTheNamesACaseMayBuild) {
    size_t count = 0;
    storedValueCount(STORED_OR_BUILT_NAMES, &NLExecutor::runRecordTablesReset, &recordValueCount, count);

    EXPECT_GT(count, 0u);
}
