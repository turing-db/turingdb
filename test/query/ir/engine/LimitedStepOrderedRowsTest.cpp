#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "QueryStatus.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A cross product and a distinct exploration hand rows on in an order that moves with the
// steps they are fed. The loops feeding one under a LIMIT keep whole steps, so the rows the
// LIMIT keeps are the first rows of the query without it.
class LimitedStepOrderedRowsTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("UNWIND range(1, 8) AS i CREATE (:P {id: i})");
        applyWrite("CREATE (a:N {v: 1})-[:E]->(b:N {v: 2})-[:E]->(c:N {v: 3})-[:E]->(d:N {v: 4}), (a)-[:E]->(e:N {v: 5})-[:E]->(d)");
    }

    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }
};

TEST_F(LimitedStepOrderedRowsTest, keepsTheFirstPairsOfAFilteredCrossProduct) {
    expectRowsInOrder("MATCH (a:P), (b:P) WHERE a.id <> b.id RETURN a.id, b.id LIMIT 3", {{"1", "2"}, {"1", "3"}, {"1", "4"}});
}

TEST_F(LimitedStepOrderedRowsTest, keepsTheFirstPairsPastASkip) {
    expectRowsInOrder("MATCH (a:P), (b:P) RETURN a.id, b.id SKIP 1 LIMIT 3", {{"1", "2"}, {"1", "3"}, {"1", "4"}});
}

TEST_F(LimitedStepOrderedRowsTest, keepsTheFirstPairsBehindAnEarlierCut) {
    expectRowsInOrder("MATCH (a:P) WHERE a.id > 2 WITH a LIMIT 2 MATCH (b:P) WHERE a.id <> b.id RETURN a.id, b.id LIMIT 3",
                      {{"3", "1"}, {"3", "2"}, {"3", "4"}});
}

// Without the LIMIT the rows are (1, 5), (3, 4), (5, 4), (1, 4), (2, 4)
TEST_F(LimitedStepOrderedRowsTest, keepsTheFirstRowsOfADistinctExploration) {
    expectRowsInOrder("MATCH (s:N)-[:E*1..3]->(t:N) WHERE t.v > 3 RETURN DISTINCT s.v, t.v LIMIT 2", {{"1", "5"}, {"3", "4"}});
}

TEST_F(LimitedStepOrderedRowsTest, marksTheCounterOfLoopsFeedingACrossProduct) {
    std::string pairs;
    explainNL("MATCH (a:P), (b:P) WHERE a.id <> b.id RETURN a.id, b.id LIMIT 3", pairs);
    EXPECT_NE(pairs.find("nl.limit(3) whole_steps"), std::string::npos) << pairs;

    std::string earlierCut;
    explainNL("MATCH (a:P) WHERE a.id > 2 WITH a LIMIT 2 MATCH (b:P) RETURN a.id, b.id", earlierCut);
    EXPECT_NE(earlierCut.find("nl.limit(2) whole_steps"), std::string::npos) << earlierCut;

    std::string exploration;
    explainNL("MATCH (s:N)-[:E*1..3]->(t:N) WHERE t.v > 3 RETURN DISTINCT s.v, t.v LIMIT 2", exploration);
    EXPECT_NE(exploration.find("nl.limit(2) whole_steps"), std::string::npos) << exploration;
}

TEST_F(LimitedStepOrderedRowsTest, leavesTheCounterOfOtherLoopsSizingTheirSteps) {
    std::string scan;
    explainNL("MATCH (a:P) WHERE a.id > 2 RETURN a.id LIMIT 2", scan);
    EXPECT_NE(scan.find("nl.limit(2)"), std::string::npos) << scan;
    EXPECT_EQ(scan.find("whole_steps"), std::string::npos) << scan;

    std::string hop;
    explainNL("MATCH (s:N)-[:E]->(t:N) WHERE t.v > 3 RETURN s.v, t.v LIMIT 2", hop);
    EXPECT_EQ(hop.find("whole_steps"), std::string::npos) << hop;

    std::string trail;
    explainNL("MATCH (s:N)-[:E*1..3]->(t:N) WHERE t.v > 3 RETURN s.v, t.v LIMIT 2", trail);
    EXPECT_EQ(trail.find("whole_steps"), std::string::npos) << trail;
}
