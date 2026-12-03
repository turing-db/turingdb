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

// A WHEN with an ELSE whose branches keep the rows they take hands on one row per input row,
// so its results are merged where the rows stand: no tag, no buffer and no drain loop. Any
// other WHEN still collects its rows and drains them in the order of its input rows.
class ConditionalKeepsInputRowsTest : public WriteQueryTest {
protected:
    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }

    static size_t countOf(std::string_view program, std::string_view op) {
        size_t count = 0;
        for (size_t position = program.find(op); position != std::string_view::npos; position = program.find(op, position + 1)) {
            count++;
        }

        return count;
    }

    void expectRowsInOrderAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }
};

TEST_F(ConditionalKeepsInputRowsTest, mergesTheBranchesWhereTheRowsStand) {
    for (const std::string_view query : {
             "UNWIND range(1, 10) AS x CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } } RETURN x, y",
             "UNWIND range(1, 10) AS x RETURN x NEXT WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y }",
         }) {
        SCOPED_TRACE(query);

        std::string program;
        explainNL(query, program);

        EXPECT_EQ(countOf(program, "nl.row_buffer"), 0u) << program;
        EXPECT_EQ(countOf(program, "nl.row_tags"), 0u) << program;
        EXPECT_EQ(countOf(program, "nl.row_drain"), 0u) << program;
        EXPECT_EQ(countOf(program, "= nl.case_merge"), 1u) << program;
    }
}

TEST_F(ConditionalKeepsInputRowsTest, returnsOneRowPerInputRowInOrder) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 6) AS x CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } } RETURN x, y",
                                      {{"1", "-1"}, {"2", "2"}, {"3", "-3"}, {"4", "4"}, {"5", "-5"}, {"6", "6"}});

    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 6) AS x RETURN x NEXT WHEN x > 4 THEN { RETURN x AS a, 'big' AS b } "
                                      "WHEN x > 2 THEN { RETURN x * 10 AS a, 'mid' AS b } ELSE { RETURN -x AS a, 'small' AS b }",
                                      {{"-1", "small"}, {"-2", "small"}, {"30", "mid"}, {"40", "mid"}, {"5", "big"}, {"6", "big"}});
}

TEST_F(ConditionalKeepsInputRowsTest, mergesValuesOfSeveralKindsAndNulls) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 6) AS x CALL (x) { WHEN x % 3 = 0 THEN { RETURN 'three' AS y } "
                                      "WHEN x % 2 = 0 THEN { RETURN x * 1.5 AS y } ELSE { RETURN null AS y } } RETURN x, y",
                                      {{"1", "null"}, {"2", "3.000000"}, {"3", "three"}, {"4", "6.000000"}, {"5", "null"}, {"6", "three"}});
}

TEST_F(ConditionalKeepsInputRowsTest, computesABranchOverTheRowsItTakesAlone) {
    expectRowsInOrderAtEveryChunkSize("UNWIND [1, 0, 2, 0, 5] AS k CALL (k) { WHEN k = 0 THEN { RETURN 0 AS r } ELSE { RETURN 10 / k AS r } } RETURN k, r",
                                      {{"1", "10"}, {"0", "0"}, {"2", "5"}, {"0", "0"}, {"5", "2"}});
}

TEST_F(ConditionalKeepsInputRowsTest, writesInABranchForTheRowsItTakes) {
    for (const size_t chunkSize : {1, 7, 65'536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        const std::string label = "T" + std::to_string(chunkSize);
        applyWrite("UNWIND range(1, 5) AS x CALL (x) { WHEN x > 3 THEN { CREATE (:" + label + " {v: x}) RETURN 1 AS made } "
                   "ELSE { RETURN 0 AS made } } RETURN sum(made) AS made");

        expectRows("MATCH (n:" + label + ") RETURN n.v", {{"4"}, {"5"}});
    }
}

TEST_F(ConditionalKeepsInputRowsTest, keepsItsRowsAcrossAStepBoundary) {
    _interpreter->setChunkSize(65'536);

    expectRows("UNWIND range(1, 70000) AS x CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } } "
               "RETURN count(*) AS c, sum(y) AS s, min(y) AS lo, max(y) AS hi",
               {{"70000", "35000", "-69999", "70000"}});
}

// No ELSE drops the rows no branch takes, and a branch that unwinds multiplies its rows:
// both still go through the buffer, and come out in the order of the input rows
TEST_F(ConditionalKeepsInputRowsTest, drainsAWhenThatDropsOrMultipliesRows) {
    const std::string_view withoutElse = "UNWIND range(1, 5) AS x CALL (x) { WHEN x > 2 THEN { RETURN x AS y } } RETURN x, y";
    const std::string_view multiplying = "UNWIND range(1, 4) AS x CALL (x) { WHEN x > 2 THEN { UNWIND range(1, x) AS u RETURN u AS y } "
                                         "ELSE { RETURN 0 AS y } } RETURN x, y";

    for (const std::string_view query : {withoutElse, multiplying}) {
        std::string program;
        explainNL(query, program);
        EXPECT_EQ(countOf(program, "nl.row_drain"), 1u) << program;
    }

    expectRowsInOrderAtEveryChunkSize(withoutElse, {{"3", "3"}, {"4", "4"}, {"5", "5"}});
    expectRowsInOrderAtEveryChunkSize(multiplying,
                                      {{"1", "0"}, {"2", "0"}, {"3", "1"}, {"3", "2"}, {"3", "3"}, {"4", "1"}, {"4", "2"}, {"4", "3"}, {"4", "4"}});
}
