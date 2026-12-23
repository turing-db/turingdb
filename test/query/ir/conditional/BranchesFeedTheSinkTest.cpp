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

namespace {

// Each step's rows of the WHEN reach the ops after it branch by branch: the rows of i = 3,
// 6, ... first, then those of i = 1, 4, ...
constexpr std::string_view TWO_BRANCHES = "UNWIND range(1, 70000) AS i RETURN i "
                                          "NEXT WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                                          "WHEN i % 3 = 1 THEN { RETURN i AS j } ";

constexpr std::string_view THREE_BRANCHES = "UNWIND range(1, 70000) AS i RETURN i "
                                            "NEXT WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                                            "WHEN i % 3 = 1 THEN { RETURN i AS j } ELSE { RETURN -i AS j } ";

constexpr std::string_view IN_A_CALL = "UNWIND range(1, 70000) AS i "
                                         "CALL (i) { WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                                         "WHEN i % 3 = 1 THEN { RETURN i AS j } } ";

}

// The branches of a WHEN feed the ops after it, up to the sinks taking their rows in any order
// or by row tag, and each sink sees the rows in the order the WHEN's row buffer drained them:
// the same rows in the same order at every chunk size. A sink depending on the order of its
// rows, and an op handing rows on at once, still read them from the buffer.
class BranchesFeedTheSinkTest : public WriteQueryTest {
protected:
    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }

    size_t rowBufferCount(std::string_view query) {
        std::string program;
        explainNL(query, program);

        size_t count = 0;
        for (size_t position = program.find("nl.row_buffer"); position != std::string::npos; position = program.find("nl.row_buffer", position + 1)) {
            count++;
        }

        return count;
    }

    void expectRowsInOrderAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 2, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }

    void expectFedByTheBranches(std::string_view query, const Rows& expected, size_t rowBuffers) {
        expectRowsInOrderAtEveryChunkSize(query, expected);
        EXPECT_EQ(rowBufferCount(query), rowBuffers) << query;
    }
};

TEST_F(BranchesFeedTheSinkTest, collectsInTheOrderOfTheInputRows) {
    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN j % 3 AS g, collect(j)[..3] AS first ORDER BY g",
                           {{"1", "[1, 31, 4]"}, {"2", "[32, 62, 92]"}},
                           0);
}

TEST_F(BranchesFeedTheSinkTest, makesTheGroupsInTheOrderOfTheInputRows) {
    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN j % 7 AS g, count(*) AS n",
                           {{"1", "10000"}, {"3", "10000"}, {"4", "10001"}, {"5", "10000"}, {"6", "10000"}, {"0", "10000"}, {"2", "9999"}},
                           0);
}

TEST_F(BranchesFeedTheSinkTest, makesOneGroupOfAKeyEachBranchTypesItsOwnWay) {
    expectFedByTheBranches("UNWIND range(1, 10) AS i RETURN i "
                           "NEXT WHEN i % 2 = 0 THEN { UNWIND [1, 2] AS u RETURN 1 AS k } ELSE { RETURN toInteger('1') AS k } "
                           "NEXT RETURN k, count(*) AS n",
                           {{"1", "15"}},
                           0);
}

TEST_F(BranchesFeedTheSinkTest, collectsFromThreeBranches) {
    expectFedByTheBranches(std::string(THREE_BRANCHES) + "NEXT RETURN j % 3 AS g, collect(j)[..3] AS first ORDER BY g",
                           {{"-2", "[-2, -5, -8]"}, {"1", "[1, 31, 4]"}, {"2", "[32, 62, 92]"}},
                           0);
}

// The rows of a WHEN in the body of a CALL leave it through the body's yield, past which no
// tail runs, so they reach the collect after the CALL from the WHEN's row buffer
TEST_F(BranchesFeedTheSinkTest, collectsFromAWhenInACallThroughItsRowBuffer) {
    expectFedByTheBranches(std::string(IN_A_CALL) + "RETURN j % 3 AS g, collect(j)[..3] AS first ORDER BY g",
                           {{"1", "[1, 31, 4]"}, {"2", "[32, 62, 92]"}},
                           1);
}

TEST_F(BranchesFeedTheSinkTest, countsAndSumsIntegersInAnyOrder) {
    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN count(j) AS n, sum(j) AS total, min(j) AS lowest, max(j) AS highest",
                           {{"70000", "17150338326", "1", "699992"}},
                           0);
}

// A field of a record collected earlier is a column the db program gives no type, and its
// chunk holds integers: the min over it takes the rows by tag
TEST_F(BranchesFeedTheSinkTest, foldsAColumnTypedByItsChunk) {
    expectFedByTheBranches("UNWIND range(1, 10) AS i WITH collect({v: i}) AS rows UNWIND [x IN rows WHERE x.v > 0] AS x RETURN x.v AS v "
                           "NEXT WHEN v % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN v * 10 + u AS j } WHEN v % 3 = 1 THEN { RETURN v AS j } "
                           "NEXT RETURN j % 3 AS g, min(j) AS best, collect(j) AS rows",
                           {{"1", "1", "[1, 31, 4, 61, 7, 91, 10]"}, {"2", "32", "[32, 62, 92]"}},
                           0);
}

// Here the field's chunk holds integers and strings, so the tail counts the rows and
// coalesces them, then hands them to the min through a row buffer
TEST_F(BranchesFeedTheSinkTest, cutsTheTailAtASinkItsChunkRefuses) {
    expectFedByTheBranches("UNWIND range(1, 10) AS i WITH collect({v: CASE WHEN i % 2 = 0 THEN i ELSE toString(i) END}) AS rows "
                           "UNWIND [x IN rows WHERE x.v IS NOT NULL] AS x RETURN x.v AS v "
                           "NEXT WHEN v IN [3, '5', 6, '9'] THEN { UNWIND [1, 2] AS u RETURN v AS j } WHEN v IN [2, '1', 4, '7'] THEN { RETURN v AS j } "
                           "NEXT RETURN count(*) AS n, min(coalesce(j, 0)) AS lowest, max(coalesce(j, 0)) AS highest",
                           {{"10", "1", "6"}},
                           1);
}

TEST_F(BranchesFeedTheSinkTest, unwindsTheCollectInTheOrderOfTheInputRows) {
    expectRowsInOrderAtEveryChunkSize(std::string(TWO_BRANCHES) + "NEXT WITH collect(j) AS xs UNWIND xs AS x RETURN x SKIP 65534 LIMIT 4",
                                      {{"655352"}, {"65536"}, {"655381"}, {"655382"}});
}

TEST_F(BranchesFeedTheSinkTest, readsTheRowsOfABufferWhereTheOrderReachesTheAnswer) {
    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN j SKIP 65534 LIMIT 4",
                           {{"655352"}, {"65536"}, {"655381"}, {"655382"}},
                           1);

    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN DISTINCT j % 7 AS g",
                           {{"1"}, {"3"}, {"4"}, {"5"}, {"6"}, {"0"}, {"2"}},
                           1);

    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN collect(DISTINCT j % 7) AS gs",
                           {{"[1, 3, 4, 5, 6, 0, 2]"}},
                           1);

    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN toInteger(sum(toFloat(j))) AS total",
                           {{"17150338326"}},
                           1);

    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN min(CASE WHEN j % 2 = 0 THEN j ELSE toString(j) END) AS lowest",
                           {{"1"}},
                           1);

    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT RETURN j ORDER BY j DESC LIMIT 3",
                           {{"699992"}, {"699991"}, {"699962"}},
                           1);

    expectFedByTheBranches("UNWIND range(1, 10) AS i RETURN i "
                           "NEXT WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } WHEN i % 3 = 1 THEN { RETURN i AS j } "
                           "NEXT RETURN j",
                           {{"1"}, {"31"}, {"32"}, {"4"}, {"61"}, {"62"}, {"7"}, {"91"}, {"92"}, {"10"}},
                           1);
}

TEST_F(BranchesFeedTheSinkTest, feedsTheSinkAfterAWhenInTheBranchesOfAnother) {
    expectFedByTheBranches(std::string(TWO_BRANCHES) + "NEXT WHEN j % 2 = 0 THEN { UNWIND [1, 2] AS v RETURN j * 10 + v AS k } ELSE { RETURN j AS k } "
                                                       "NEXT RETURN k % 7 AS g, count(*) AS n",
                           {{"1", "15000"}, {"3", "14999"}, {"6", "15001"}, {"0", "15001"}, {"5", "15001"}, {"4", "15000"}, {"2", "14998"}},
                           1);
}
