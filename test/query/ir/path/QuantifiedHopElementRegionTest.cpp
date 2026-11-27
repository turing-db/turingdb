#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

// simpledb: only Remy and Adam have an age, 32. Edges lasting 20 are Remy->Adam, Adam->Remy,
// Remy->Ghosts, Remy->Eighties and Luc->Animals. From the 8 people, `(()-[e]->()){1,2}` walks
// 17 one-hop and 8 two-hop paths.
class QuantifiedHopElementRegionTest : public CallV3Test {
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

    // Every hop lasts under 100, from a seed bound by an earlier MATCH
    const std::vector<StringRowSink::Row> _shortWalks {
        {"Remy", "Adam"},
        {"Remy", "Ghosts"},
        {"Remy", "Eighties"},
        {"Adam", "Remy"},
        {"Luc", "Animals"},
        {"Luc", "Computers"},
        {"Martina", "Cooking"},
        {"Remy", "Remy"},
        {"Adam", "Adam"},
        {"Adam", "Ghosts"},
        {"Adam", "Eighties"},
    };

    // Every hop lasts exactly 20
    const std::vector<StringRowSink::Row> _walksOfTwenty {
        {"Remy", "Adam"},
        {"Remy", "Ghosts"},
        {"Remy", "Eighties"},
        {"Adam", "Remy"},
        {"Luc", "Animals"},
        {"Remy", "Remy"},
        {"Adam", "Adam"},
        {"Adam", "Ghosts"},
        {"Adam", "Eighties"},
    };
};

TEST_F(QuantifiedHopElementRegionTest, aComprehensionReadsAnImportFromAnEarlierMatch) {
    expectRows("MATCH (n:Person) MATCH (n)(()-[e]->() WHERE size([y IN [1, 2] | n.age]) = 2 AND e.duration < 100){1,2}(x) RETURN n.name, x.name",
               _shortWalks);
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionMixesAnImportWithItsElement) {
    expectRows("MATCH (n:Person) MATCH (n)(()-[e]->() WHERE size([y IN [1, 2] | n.age + y]) = 2 AND e.duration < 100){1,2}(x) RETURN n.name, x.name",
               _shortWalks);
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionReadsTheHopEdge) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE size([y IN [1, 2] | e.duration]) = 2){1,2}(x) RETURN count(*)",
               {{"25"}});
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionFiltersOnTheHopEdge) {
    // Only y = 1 gives 20; a null duration keeps no element
    expectRows("MATCH (n:Person)(()-[e]->() WHERE size([y IN [1, 2] WHERE y * 20 = e.duration | e.duration * y]) = 1){1,2}(x) RETURN n.name, x.name",
               _walksOfTwenty);
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionFiltersOnAnImport) {
    // y < null keeps no element, so only Remy's and Adam's 15 walks keep both
    expectRows("MATCH (n:Person)(()-[e]->() WHERE size([y IN [1, 2] WHERE y < n.age | y]) = 2){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, aNestedComprehensionReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE size([y IN [1, 2] | [z IN [1] | n.age + y + z]]) = 2){1,2}(x) RETURN count(*)",
               {{"25"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsAnImport) {
    // A null age makes every comparison null, and any() of nulls is null
    expectRows("MATCH (n:Person)(()-[e]->() WHERE any(y IN [1, 2] WHERE y < n.age)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, allReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE all(y IN [1, 2] WHERE y < n.age)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, noneReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE none(y IN [1, 2] WHERE y > n.age)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, singleReadsAnImport) {
    // 32 - 31 = 1, and only y = 2 is above it
    expectRows("MATCH (n:Person)(()-[e]->() WHERE single(y IN [1, 2] WHERE y > n.age - 31)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsTheHopEdge) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE any(y IN [1, 2] WHERE y * 20 = e.duration)){1,2}(x) RETURN n.name, x.name",
               _walksOfTwenty);
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsTheHopEnd) {
    // Every hop must end at Remy or Adam
    expectRows("MATCH (n:Person)((a)-[e]->(b) WHERE any(y IN [31, 32] WHERE y = b.age)){1,2}(x) RETURN n.name, x.name",
               {{"Remy", "Adam"}, {"Adam", "Remy"}, {"Remy", "Remy"}, {"Adam", "Adam"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsTheHopSource) {
    // Every hop must leave Remy or Adam: their 7 one-hop walks, and 7 of their 8 two-hop
    // walks, since Remy->Ghosts->Remy leaves Ghosts
    expectRows("MATCH (n:Person)((a)-[e]->(b) WHERE any(y IN [31, 32] WHERE y = a.age)){1,2}(x) RETURN count(*)",
               {{"14"}});
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionReadsTheHopEnd) {
    expectRows("MATCH (n:Person)((a)-[e]->(b) WHERE size([y IN [1, 2] WHERE y * 16 = b.age | b.age]) = 1){1,2}(x) RETURN n.name, x.name",
               {{"Remy", "Adam"}, {"Adam", "Remy"}, {"Remy", "Remy"}, {"Adam", "Adam"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsAConstantFromWith) {
    expectRows("WITH 31 AS k MATCH (n:Person)(()-[e]->() WHERE any(y IN [1, 2] WHERE y > n.age - k)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsAColumnFromWith) {
    expectRows("MATCH (p:Person {name: 'Remy'}) WITH p.age AS k MATCH (n:Person)(()-[e]->() WHERE any(y IN [1, 2] WHERE y + k > n.age)){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsAnImportOverAnUnboundedQuantifier) {
    // Every trail from Remy or Adam, which go round their cycles past two hops
    expectRows("MATCH (n:Person)(()-[e]->() WHERE any(y IN [1, 2] WHERE y < n.age)){1,}(x) RETURN count(*)",
               {{"37"}});
}

TEST_F(QuantifiedHopElementRegionTest, anyReadsAnImportOverABackwardHop) {
    // Adam and Ghosts lead into Remy, and Remy into Adam
    expectRows("MATCH (n:Person)(()<-[e]-() WHERE any(y IN [1, 2] WHERE y < n.age)){1,2}(x) RETURN n.name, x.name",
               {{"Remy", "Adam"}, {"Remy", "Ghosts"}, {"Adam", "Remy"}, {"Remy", "Remy"}, {"Remy", "Remy"}, {"Adam", "Adam"}, {"Adam", "Ghosts"}});
}

TEST_F(QuantifiedHopElementRegionTest, anInlineNodePredicateReadsAnImport) {
    expectRows("MATCH (n:Person)((a WHERE any(y IN [1, 2] WHERE y < n.age))-[e]->()){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, caseHoldsAListPredicateOnAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE CASE WHEN n.age IS NULL THEN false ELSE any(y IN [1, 2] WHERE y < n.age) END){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, coalesceHoldsAListPredicateOnTheHopEdge) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE coalesce(any(y IN [1, 2] WHERE y * 20 = e.duration), false)){1,2}(x) RETURN n.name, x.name",
               _walksOfTwenty);
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionOverItsElementOnly) {
    expectRows("MATCH (n:Person) MATCH (n)(()-[e]->() WHERE size([y IN [1, 2] | y]) = 2 AND e.duration < 100){1,2}(x) RETURN n.name, x.name",
               _shortWalks);
}

TEST_F(QuantifiedHopElementRegionTest, reduceReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE reduce(s = 0, y IN [1, 2] | s + n.age) > 0){1,2}(x) RETURN count(*)",
               {{"15"}});
}

TEST_F(QuantifiedHopElementRegionTest, allReduceReadsTheHopEdge) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE allReduce(s = 0, y IN [1, 2] | s + e.duration, s = 20 * y)){1,2}(x) RETURN n.name, x.name",
               _walksOfTwenty);
}

TEST_F(QuantifiedHopElementRegionTest, reduceReadsTheHopEdge) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE reduce(s = 0, y IN [1, 2] | s + e.duration) = 40){1,2}(x) RETURN n.name, x.name",
               _walksOfTwenty);
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionReadsAnImport) {
    expectRows("MATCH (n:Person)(()-[e]->() WHERE size([y IN [1, 2] | n]) = 2){1,2}(x) RETURN count(*)",
               {{"25"}});
}

TEST_F(QuantifiedHopElementRegionTest, aComprehensionReadsAnEdgeFromAnEarlierMatch) {
    // Adam, Remy and Ghosts start 7, 8 and 5 walks
    expectRows("MATCH (a:Person)-[r]->(b) MATCH (b)(()-[e]->() WHERE size([y IN [1, 2] | r]) = 2){1,2}(x) RETURN count(*)",
               {{"20"}});
}

TEST_F(QuantifiedHopElementRegionTest, aListReadsAnEdgeFromAnEarlierMatch) {
    expectRows("MATCH (a:Person)-[r]->(b) MATCH (b)(()-[e]->() WHERE size([r]) = 1){1,2}(x) RETURN count(*)",
               {{"20"}});
}
