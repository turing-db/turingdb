#include <gtest/gtest.h>

#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

// A CALL reading no row returns its constants as the single row it is, which a WHERE keeps
// or drops and a MATCH, an OPTIONAL MATCH or a CALL after it joins onto
class CallConstantRowTest : public CallV3Test {
protected:
    void expectRows(std::string_view query, const std::vector<StringRowSink::Row>& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        std::vector<StringRowSink::Row> rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }
};

TEST_F(CallConstantRowTest, keepsTheRow) {
    expectRows("CALL { RETURN 1 AS x } WITH x WHERE x > 0 RETURN x", {{"1"}});
}

TEST_F(CallConstantRowTest, dropsTheRow) {
    expectRows("CALL { RETURN 1 AS x } WITH x WHERE x > 5 RETURN x", {});
}

TEST_F(CallConstantRowTest, keepsEveryColumnOfTheRow) {
    expectRows("CALL { RETURN 1 AS x, 'a' AS y } WITH x, y WHERE x > 0 RETURN x, y", {{"1", "a"}});
}

TEST_F(CallConstantRowTest, keepsTheRowBesideAProjectedConstant) {
    expectRows("CALL { RETURN 1 AS x } WITH x, 2 AS y WHERE x > 0 RETURN x, y", {{"1", "2"}});
}

TEST_F(CallConstantRowTest, countsTheKeptRow) {
    expectRows("CALL { RETURN 1 AS x } WITH x WHERE x > 0 RETURN count(*)", {{"1"}});
}

TEST_F(CallConstantRowTest, collectsTheKeptRow) {
    expectRows("CALL { RETURN 1 AS x } WITH x WHERE x > 0 RETURN collect(x)", {{"1"}});
}

TEST_F(CallConstantRowTest, keepsTheRowThroughTwoFilters) {
    expectRows("CALL { RETURN 1 AS x } WITH x WHERE x > 0 WITH x WHERE x < 5 RETURN x", {{"1"}});
}

TEST_F(CallConstantRowTest, dropsANullRow) {
    expectRows("CALL { RETURN null AS x } WITH x WHERE x IS NOT NULL RETURN count(*)", {{"0"}});
}

TEST_F(CallConstantRowTest, keepsTheRowOfAString) {
    expectRows("CALL { RETURN 'a' AS x } WITH x WHERE x = 'a' RETURN x", {{"a"}});
}

TEST_F(CallConstantRowTest, matchesNothingFromANullNode) {
    expectRows("CALL { RETURN null AS p } WITH p MATCH (p) RETURN count(*)", {{"0"}});
}

TEST_F(CallConstantRowTest, keepsTheRowUnderAnOptionalMatch) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL MATCH (n:Person {name: 'Remy'}) WHERE x > 0 RETURN x, n.name",
               {{"1", "Remy"}});
}

TEST_F(CallConstantRowTest, padsTheRowAnOptionalMatchFiltersOut) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL MATCH (n:Person {name: 'Remy'}) WHERE x > 5 RETURN x, n.name",
               {{"1", "null"}});
}

TEST_F(CallConstantRowTest, joinsAnOptionalMatchOntoTheRow) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL MATCH (n:Person {name: 'Remy'}) RETURN x, n.name", {{"1", "Remy"}});
}

TEST_F(CallConstantRowTest, padsTheRowAnOptionalMatchMisses) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL MATCH (n:Person {name: 'Nobody'}) RETURN x, n.name", {{"1", "null"}});
}

TEST_F(CallConstantRowTest, keepsTheRowUnderAnOptionalCall) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL CALL (x) { WITH x WHERE x > 0 RETURN x + 1 AS y } RETURN x, y",
               {{"1", "2"}});
}

TEST_F(CallConstantRowTest, padsTheRowAnOptionalCallFiltersOut) {
    expectRows("CALL { RETURN 1 AS x } OPTIONAL CALL (x) { WITH x WHERE x > 5 RETURN x + 1 AS y } RETURN x, y",
               {{"1", "null"}});
}

TEST_F(CallConstantRowTest, filtersAMatchOnTheRow) {
    expectRows("CALL { RETURN 'Remy' AS x } MATCH (n:Person) WHERE n.name = x RETURN x, n.name", {{"Remy", "Remy"}});
}

TEST_F(CallConstantRowTest, readsTheRowInAPatternComprehension) {
    expectRows("CALL { RETURN 'Remy' AS x } MATCH (r:Person {name: 'Remy'}) RETURN x, size([(r)-->(m) WHERE x = 'Remy' | m])",
               {{"Remy", "4"}});
}

TEST_F(CallConstantRowTest, filtersAMatchInACallImportingTheRow) {
    expectRows("CALL { RETURN 'Remy' AS x } CALL { WITH x MATCH (n:Person) WHERE n.name = x RETURN n.name AS name } RETURN x, name",
               {{"Remy", "Remy"}});
}

TEST_F(CallConstantRowTest, filtersTheUnionAPerRowCallReturns) {
    expectRows("CALL { RETURN 1 AS x } CALL (x) { RETURN x AS y UNION RETURN x + 1 AS y } WITH x, y WHERE y > 1 RETURN x, y",
               {{"1", "2"}});
}

TEST_F(CallConstantRowTest, countsNoEdgeFromANullNodeInAPerRowCall) {
    expectRows("CALL { RETURN null AS p } CALL (p) { MATCH (p)-->(m) RETURN m } RETURN count(*)", {{"0"}});
}
