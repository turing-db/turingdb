#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// TUR-543. The filter staging costed a list predicate's body once per row, as if the list
// held one element, so a predicate over 100,000 elements ran on every person before a
// property test kept 2 of them.
class ElementBodyStagingTest : public CallV3Test {
};

TEST_F(ElementBodyStagingTest, testsTheAgeBeforeAPredicateOverALongRange) {
    const std::string query = "MATCH (n:Person) WHERE NOT any(y IN range(1, 100000) WHERE y < id(n)) "
                              "AND n.age > 30 RETURN n.name";

    StringRowSink explained;
    runQuery("EXPLAIN (db) " + query, explained);

    const Rows& explainedRows = explained.getRows();
    ASSERT_EQ(explainedRows.size(), 1u);

    const std::string& program = explainedRows.front().back();
    const size_t firstFilter = program.find("db.filter(");
    const size_t predicate = program.find("db.list_predicate(");
    ASSERT_NE(firstFilter, std::string::npos) << program;
    ASSERT_NE(predicate, std::string::npos) << program;
    EXPECT_LT(firstFilter, predicate) << program;

    StringRowSink sink;
    runQuery(query, sink);

    Rows rows;
    sink.sortedRows(rows);

    const Rows expected {{"Adam"}, {"Remy"}};
    EXPECT_EQ(rows, expected);
}

// merge_filters joins the two filters, and the staging splits them again with the predicate last
TEST_F(ElementBodyStagingTest, testsTheAgeBeforeAPredicateWrittenAfterAWith) {
    const std::string query = "MATCH (n:Person) WHERE n.age > 30 WITH n "
                              "WHERE NOT any(y IN range(1, 100000) WHERE y < id(n)) RETURN n.name";

    StringRowSink explained;
    runQuery("EXPLAIN (db) " + query, explained);

    const Rows& explainedRows = explained.getRows();
    ASSERT_EQ(explainedRows.size(), 1u);

    const std::string& program = explainedRows.front().back();
    const size_t firstFilter = program.find("db.filter(");
    const size_t predicate = program.find("db.list_predicate(");
    ASSERT_NE(firstFilter, std::string::npos) << program;
    ASSERT_NE(predicate, std::string::npos) << program;
    EXPECT_LT(firstFilter, predicate) << program;

    StringRowSink sink;
    runQuery(query, sink);

    Rows rows;
    sink.sortedRows(rows);

    const Rows expected {{"Adam"}, {"Remy"}};
    EXPECT_EQ(rows, expected);
}
