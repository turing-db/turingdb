#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

// simpledb: of the 17 edges leaving a person, 3 end at a node with an edge of its own
// (Remy, Adam and Ghosts). Remy has 4 edges out, Adam 3.
class QuantifiedHopPatternComprehensionTest : public CallV3Test {
protected:
    void expectRows(const std::string& query, const std::vector<StringRowSink::Row>& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        std::vector<StringRowSink::Row> rows;
        sink.sortedRows(rows);

        std::vector<StringRowSink::Row> sortedExpected = expected;
        std::sort(sortedExpected.begin(), sortedExpected.end());
        EXPECT_EQ(rows, sortedExpected) << query;
    }
};

TEST_F(QuantifiedHopPatternComprehensionTest, aPatternReadsTheHopEnd) {
    expectRows("MATCH (n:Person)(()-[e]->(b) WHERE size([(b)-->(m) | m]) = 0){1,1}(x) RETURN count(*)",
               {{"14"}});
}

TEST_F(QuantifiedHopPatternComprehensionTest, aPatternReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->(b) WHERE size([(n)-->(m) | m]) = 3){1,1}(x) RETURN x.name",
               {{"Remy"}, {"Bio"}, {"Cooking"}});
}

TEST_F(QuantifiedHopPatternComprehensionTest, aPatternReadsTheHopEndOfEveryStep) {
    // Only a walk whose first hop ends at a node with no edge out stops there, so no two-hop walk is kept
    expectRows("MATCH (n:Person)(()-[e]->(b) WHERE size([(b)-->(m) | m]) = 0){1,2}(x) RETURN n.name, x.name",
               {{"Adam", "Bio"},
                {"Adam", "Cooking"},
                {"Cyrus", "Gym"},
                {"Cyrus", "Travel"},
                {"Doruk", "Gym"},
                {"Luc", "Animals"},
                {"Luc", "Computers"},
                {"Martina", "Cooking"},
                {"Maxime", "Bio"},
                {"Maxime", "Padel"},
                {"Remy", "Computers"},
                {"Remy", "Eighties"},
                {"Suhas", "Gym"},
                {"Suhas", "JiuJitsu"}});
}

TEST_F(QuantifiedHopPatternComprehensionTest, aPatternInsideAListPredicateReadsTheHopEnd) {
    // The 14 walks ending with no edge out, and Remy->Ghosts: Ghosts has 1
    expectRows("MATCH (n:Person)(()-[e]->(b) WHERE any(y IN [1, 2] WHERE size([(b)-->(m) | m]) = y - 1)){1,1}(x) RETURN count(*)",
               {{"15"}});
}
