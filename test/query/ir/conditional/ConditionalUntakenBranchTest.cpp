#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A WHEN branch that carries its rows runs when a row takes it, and computes nothing
// otherwise: a source it opens is opened for no row
class ConditionalUntakenBranchTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }

    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }
};

static constexpr std::string_view LOADS_A_FILE_NO_PERSON_ASKS_FOR =
    "MATCH (p:Person) "
    "CALL (p) { "
    "WHEN p.name = 'nobody' THEN { LOAD CSV 'no_such_file.csv' AS row RETURN row[0] AS t } "
    "ELSE { RETURN 'none' AS t } "
    "} "
    "RETURN t, count(*)";

TEST_F(ConditionalUntakenBranchTest, opensNoSourceOfABranchNoRowTakes) {
    atEveryChunkSize([this] {
        expectRows(LOADS_A_FILE_NO_PERSON_ASKS_FOR, {{"none", "8"}});

        expectRows("MATCH (p:Person) RETURN p "
                   "NEXT "
                   "WHEN p.name = 'nobody' THEN { LOAD CSV 'no_such_file.csv' AS row RETURN row[0] AS t } "
                   "ELSE { RETURN 'none' AS t } "
                   "NEXT "
                   "RETURN t, count(*)",
                   {{"none", "8"}});

        expectRows("MATCH (p:Person) "
                   "CALL (p) { "
                   "WHEN p.name = 'nobody' THEN { VECTOR SEARCH IN no_such_index FOR 3 (1.0, 0.0) YIELD ids RETURN id(ids) AS t } "
                   "ELSE { RETURN -1 AS t } "
                   "} "
                   "RETURN t, count(*)",
                   {{"-1", "8"}});

        expectRows("MATCH (p:Person) "
                   "OPTIONAL CALL (p) { "
                   "WHEN p.name = 'nobody' THEN { LOAD CSV 'no_such_file.csv' AS row RETURN row[0] AS t } "
                   "} "
                   "RETURN t, count(*)",
                   {{"null", "8"}});
    });
}

TEST_F(ConditionalUntakenBranchTest, opensTheSourceOfABranchARowTakes) {
    atEveryChunkSize([this] {
        expectError("MATCH (p:Person) "
                    "CALL (p) { "
                    "WHEN p.name = 'Remy' THEN { LOAD CSV 'no_such_file.csv' AS row RETURN row[0] AS t } "
                    "ELSE { RETURN 'none' AS t } "
                    "} "
                    "RETURN t, count(*)",
                    "Cannot open CSV file");
    });
}

// The 4 French take the branch and are paired with each of the 3 elements
TEST_F(ConditionalUntakenBranchTest, pairsTheRowsABranchTakesWithItsSource) {
    atEveryChunkSize([this] {
        expectRows("MATCH (p:Person) "
                   "CALL (p) { "
                   "WHEN p.isFrench THEN { UNWIND [1, 2, 3] AS u RETURN u } "
                   "WHEN p.name = 'nobody' THEN { MATCH (i:Interest) RETURN 100 AS u } "
                   "ELSE { RETURN 0 AS u } "
                   "} "
                   "RETURN u, count(*)",
                   {{"1", "4"}, {"2", "4"}, {"3", "4"}, {"0", "4"}});
    });
}

TEST_F(ConditionalUntakenBranchTest, nestsABranchInALoopOverTheRowsThatTakeIt) {
    std::string program;
    explainNL(LOADS_A_FILE_NO_PERSON_ASKS_FOR, program);

    const size_t branchLoop = program.find("nl.all_rows");
    const size_t load = program.find("nl.load_csv");
    ASSERT_NE(branchLoop, std::string::npos) << program;
    ASSERT_NE(load, std::string::npos) << program;
    EXPECT_LT(branchLoop, load) << program;
}
