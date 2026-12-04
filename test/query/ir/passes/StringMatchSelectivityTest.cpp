#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// TUR-543. The filter staging took STARTS WITH, ENDS WITH and CONTAINS to keep every row, so
// it ranked them with an any() over 100,000 elements and kept both in one filter: the any()
// ran on all 8 people, where the string test keeps 1 of them.
class StringMatchSelectivityTest : public CallV3Test {
protected:
    void expectTestedBeforeThePredicate(std::string_view stringTest, const Rows& expected) {
        const std::string query = "MATCH (n:Person) WHERE any(y IN range(1, 100000) WHERE y > id(n)) AND n.name "
                                  + std::string(stringTest) + " RETURN n.name";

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
        EXPECT_EQ(rows, expected) << query;
    }
};

TEST_F(StringMatchSelectivityTest, testsAPrefixBeforeAPredicateOverALongRange) {
    expectTestedBeforeThePredicate("STARTS WITH 'R'", {{"Remy"}});
}

TEST_F(StringMatchSelectivityTest, testsASuffixBeforeAPredicateOverALongRange) {
    expectTestedBeforeThePredicate("ENDS WITH 'ina'", {{"Martina"}});
}

TEST_F(StringMatchSelectivityTest, testsASubstringBeforeAPredicateOverALongRange) {
    expectTestedBeforeThePredicate("CONTAINS 'ax'", {{"Maxime"}});
}
