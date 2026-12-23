#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "KeptViewsTest.h"

using namespace turing::test;

namespace {

// Each walk's path is laid out in its row of the walk's column, which the walk writes again at
// its next step. The sort's drain writes its own rows of paths, one chunk at a time.
constexpr std::string_view WALKS = "MATCH p = (n:Person)-[*1..2]->(m) ";
constexpr std::string_view SORTED_WALKS = "MATCH p = (n:Person)-[*1..2]->(m) WITH n, p ORDER BY n.name ";

}

// Every kernel that makes a view of a path's row - a list or a map holding it, a cell of a value
// of any type, a reduce or a comprehension over a list holding it - keeps the rows of a step at
// every chunk size, after the walk and after a sort's drain
class PathRowViewsTest : public KeptViewsTest {
protected:
    void expectBothWays(std::string_view tail) {
        expectTheRowsOfOneStep(std::string(WALKS) + std::string(tail));
        expectTheRowsOfOneStep(std::string(SORTED_WALKS) + std::string(tail));
    }
};

TEST_F(PathRowViewsTest, keepsTheRowsOfACollectedPath) {
    expectBothWays("RETURN n.name AS name, collect(p) AS paths");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAListHoldingAPath) {
    expectBothWays("RETURN n.name AS name, collect([p]) AS paths");
    expectBothWays("WITH n, [p] AS ps ORDER BY n.name RETURN n.name AS name, ps");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAMapHoldingAPath) {
    expectBothWays("RETURN n.name AS name, collect({path: p}) AS paths");
    expectBothWays("WITH n, {path: p} AS record ORDER BY n.name RETURN n.name AS name, record");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfACellHoldingAPath) {
    expectBothWays("UNWIND [p, n.name] AS value RETURN n.name AS name, collect(value) AS values");
    expectBothWays("UNWIND [p, n.name] AS value WITH n, value ORDER BY n.name RETURN n.name AS name, collect(value) AS values");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAPathGroupKey) {
    expectBothWays("WITH p, count(*) AS walks RETURN [x IN nodes(p) | x.name] AS names, walks");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAReduceOverAPath) {
    expectBothWays("RETURN n.name AS name, collect(reduce(kept = null, x IN [p] | x)) AS paths");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAComprehensionOverAPath) {
    expectBothWays("RETURN n.name AS name, collect([x IN [p] | x]) AS paths");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAnExtremeHoldingAPath) {
    expectBothWays("UNWIND [p, n.name] AS value RETURN n.name AS name, min(value) AS lowest, max(value) AS highest");
    expectBothWays("UNWIND [p, n.name] AS value RETURN min(value) AS lowest, max(value) AS highest");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfADistinctCollectedPath) {
    expectBothWays("RETURN n.name AS name, collect(DISTINCT p) AS paths");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfARecordFieldHoldingAPath) {
    expectBothWays("WITH n, collect({path: p}) AS rows UNWIND rows AS r RETURN n.name AS name, [x IN nodes(r.path) | x.name] AS names");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfACaseOverListsHoldingAPath) {
    expectBothWays("RETURN n.name AS name, collect(CASE WHEN n.isFrench THEN [p] ELSE [n.name] END) AS values");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfAGroupKeyHoldingAPath) {
    expectBothWays("WITH [p] AS ps, count(*) AS walks RETURN [x IN nodes(ps[0]) | x.name] AS names, walks");
}

TEST_F(PathRowViewsTest, keepsTheRowsOfADistinctPath) {
    expectBothWays("WITH DISTINCT n, p RETURN n.name AS name, [x IN nodes(p) | x.name] AS names");
}
