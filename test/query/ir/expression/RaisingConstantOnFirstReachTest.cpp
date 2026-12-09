#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <array>
#include <string>
#include <string_view>

#include "ParameterMap.h"
#include "ParameterValue.h"
#include "QueryInterpreterV3.h"
#include "QueryStatus.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A computation over constants that may raise runs in the first step a row reaches it, and
// raises there: never when no row reaches it, whatever the steps before held
class RaisingConstantOnFirstReachTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();
        _zero.insert("zero").setInt64(0);
    }

    QueryStatus runWithZero(std::string_view query, RowSink* sink) {
        QueryStatus status;
        _interpreter->execute(status, query, _graphName, CommitHash::head(), ChangeID::head(), sink, &_zero);

        return status;
    }

    void expectRowsWithZero(std::string_view query, const Rows& expected) {
        RowSink sink;
        const QueryStatus status = runWithZero(query, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        Rows actual;
        sink.sortedRows(actual);

        Rows sortedExpected = expected;
        std::sort(sortedExpected.begin(), sortedExpected.end());

        EXPECT_EQ(actual, sortedExpected) << "query: " << query;
    }

    void expectErrorWithZero(std::string_view query, std::string_view expectedError) {
        RowSink sink;
        const QueryStatus status = runWithZero(query, &sink);

        expectFailure(status, query, expectedError);
    }

    ParameterMap _zero;
};

TEST_F(RaisingConstantOnFirstReachTest, raisesForNoRowTakingAnotherBranch) {
    const Rows expected {{"1", "1"}, {"2", "2"}, {"3", "3"}, {"4", "4"}, {"5", "5"}};

    expectRows("UNWIND range(1, 5) AS i RETURN i, CASE WHEN i > 0 THEN i ELSE 10 / 0 END AS v", expected);
    expectRowsWithZero("UNWIND range(1, 5) AS i RETURN i, CASE WHEN i > 0 THEN i ELSE 10 / $zero END AS v", expected);
}

TEST_F(RaisingConstantOnFirstReachTest, raisesWhereARowReachesIt) {
    expectErrorWithZero("UNWIND range(1, 5) AS i RETURN i, CASE WHEN i > 3 THEN 10 / $zero ELSE i END AS v", "divide by zero");
    expectErrorWithZero("UNWIND range(1, 5) AS i RETURN i, 10 / $zero AS v", "divide by zero");
    expectError("WITH toInteger('200000') AS n UNWIND range(1, 10) AS i WITH i, n WHERE i IN range(1, n) RETURN count(*)",
                "range() size exceeds 100000 integers");
}

TEST_F(RaisingConstantOnFirstReachTest, raisesNotWhereNoRowReachesIt) {
    expectRowsWithZero("UNWIND range(1, 10) AS i WITH i WHERE i > 100 RETURN i, 10 / $zero AS v", {});
    expectRows("UNWIND range(1, 10) AS i WITH i WHERE i > 100 WITH i WHERE i IN range(1, toInteger('200000')) RETURN count(*)",
               {{"0"}});
}

TEST_F(RaisingConstantOnFirstReachTest, raisesAtTheFirstStepARowReaches) {
    _interpreter->setChunkSize(7);

    expectErrorWithZero("UNWIND range(1, 100) AS i WITH i WHERE i > 90 RETURN i, 10 / $zero AS v", "divide by zero");
    expectError("UNWIND range(1, 100) AS i WITH i WHERE i > 90 WITH i WHERE i IN range(1, toInteger('200000')) RETURN count(*)",
                "range() size exceeds 100000 integers");
}

TEST_F(RaisingConstantOnFirstReachTest, givesEachOuterRowItsOwnValue) {
    expectRows("UNWIND [1000, 2000] AS n "
               "CALL { WITH n UNWIND range(1, 3000) AS i WITH i WHERE i IN range(1, n) RETURN count(*) AS c } "
               "RETURN n, c",
               {{"1000", "1000"}, {"2000", "2000"}});
    expectRows("UNWIND [2, 5] AS n CALL { WITH n UNWIND range(1, 3) AS i RETURN sum(i * (10 / n)) AS s } RETURN n, s",
               {{"2", "30"}, {"5", "12"}});
}

TEST_F(RaisingConstantOnFirstReachTest, readsTheValueAsAColumnOfTheRowsReachingIt) {
    expectRows("UNWIND range(1, 3) AS i WITH 10 / toInteger('2') AS k RETURN k, COUNT { UNWIND range(1, k) AS x RETURN x } AS c",
               {{"5", "5"}, {"5", "5"}, {"5", "5"}});
    expectRows("UNWIND range(1, 3) AS i WITH i, 10 / toInteger('2') AS k WITH DISTINCT k RETURN k", {{"5"}});
    expectRows("UNWIND range(1, 3) AS i WITH i, range(1, toInteger('3')) AS l WHERE i > 1 RETURN i, size(l), 2 IN l",
               {{"2", "3", "true"}, {"3", "3", "true"}});
}

TEST_F(RaisingConstantOnFirstReachTest, returnsTheSameRowsAtEveryChunkSize) {
    constexpr std::array<size_t, 3> CHUNK_SIZES {1, 7, 65536};

    Rows tail;
    for (size_t value = 16; value <= 20; value++) {
        tail.push_back({std::to_string(value), "5"});
    }

    Rows branch;
    for (size_t value = 1; value <= 20; value++) {
        branch.push_back({std::to_string(value), value > 10 ? "25" : "0"});
    }

    for (const size_t chunkSize : CHUNK_SIZES) {
        _interpreter->setChunkSize(chunkSize);

        expectRows("WITH toInteger('1000') AS n UNWIND range(1, 3000) AS i WITH i, n WHERE i IN range(1, n) RETURN count(*)",
                   {{"1000"}});
        expectRows("UNWIND [1000, 2000] AS n "
                   "CALL { WITH n UNWIND range(1, 3000) AS i WITH i WHERE i IN range(1, n) RETURN count(*) AS c } "
                   "RETURN n, c",
                   {{"1000", "1000"}, {"2000", "2000"}});
        expectRows("UNWIND range(1, 20) AS i WITH i WHERE i > 15 RETURN i, size(range(1, toInteger('5'))) AS s", tail);
        expectRows("UNWIND range(1, 20) AS i RETURN i, CASE WHEN i > 10 THEN 100 / toInteger('4') ELSE 0 END AS v", branch);
    }
}
