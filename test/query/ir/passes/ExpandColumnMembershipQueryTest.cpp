#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/OwningOpRef.h"

#include "DBOps.h"
#include "HashJoinQueryTest.h"
#include "IRTestOps.h"

using namespace turing::test;

// A membership test in a list each row builds out of its columns runs as the equalities of
// its elements, and answers what IN answers over every type it is rewritten for, nulls
// included
class ExpandColumnMembershipQueryTest : public HashJoinQueryTest {
protected:
    void expectExpandedRows(std::string_view query, const Rows& expected) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        dbModule(query, module);

        std::string program;
        render(module.get(), program);
        EXPECT_EQ(countOps<mlir::db::InOp>(module.get()), 0u) << query << "\n" << program;

        expectRows(query, expected);
    }
};

TEST_F(ExpandColumnMembershipQueryTest, testsANodeAgainstTheNodeAnOptionalMatchMissed) {
    expectExpandedRows("MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS_WELL]->(f) "
                       "RETURN p.name, p IN [f], NOT p IN [f], p IN [f, p], NOT p IN [f, p] ORDER BY p.name",
                       {{"Adam", "false", "true", "true", "false"},
                        {"Cyrus", "null", "null", "true", "false"},
                        {"Doruk", "null", "null", "true", "false"},
                        {"Luc", "null", "null", "true", "false"},
                        {"Martina", "null", "null", "true", "false"},
                        {"Maxime", "null", "null", "true", "false"},
                        {"Remy", "false", "true", "true", "false"},
                        {"Suhas", "null", "null", "true", "false"}});
}

TEST_F(ExpandColumnMembershipQueryTest, filtersTheNodesOfAWalkOnTheNodesBeforeThem) {
    expectExpandedRows("MATCH (a)-[:KNOWS_WELL]->(b)-[:KNOWS_WELL]->(c) WHERE NOT c IN [a, b] "
                       "RETURN a.name, b.name, c.name",
                       {{"Ghosts", "Remy", "Adam"}});

    expectExpandedRows("MATCH (a)-[:KNOWS_WELL]->(b)-[:KNOWS_WELL]->(c) WHERE c IN [a, b] "
                       "RETURN a.name, b.name, c.name ORDER BY a.name",
                       {{"Adam", "Remy", "Adam"}, {"Remy", "Adam", "Remy"}});

    expectExpandedRows("MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS_WELL]->(f) WITH p, f WHERE NOT f IN [p] "
                       "RETURN p.name ORDER BY p.name",
                       {{"Adam"}, {"Remy"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsAnEdgeAgainstTheEdgeAnOptionalMatchMissed) {
    expectExpandedRows("MATCH (a)-[r:KNOWS_WELL]->(b) OPTIONAL MATCH (b)-[s:KNOWS_WELL]->(a) "
                       "RETURN r.name, r IN [s], NOT r IN [s], r IN [s, r] ORDER BY r.name",
                       {{"Adam -> Remy", "false", "true", "true"},
                        {"Ghosts -> Remy", "null", "null", "true"},
                        {"Remy -> Adam", "false", "true", "true"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsIntegersAmongNulls) {
    expectExpandedRows("UNWIND [1, 2, 3, null] AS x UNWIND [1, 3, null] AS y "
                       "RETURN x, y, x IN [y, 2], NOT x IN [y, 2]",
                       {{"1", "1", "true", "false"},
                        {"1", "3", "false", "true"},
                        {"1", "null", "null", "null"},
                        {"2", "1", "true", "false"},
                        {"2", "3", "true", "false"},
                        {"2", "null", "true", "false"},
                        {"3", "1", "false", "true"},
                        {"3", "3", "true", "false"},
                        {"3", "null", "null", "null"},
                        {"null", "1", "null", "null"},
                        {"null", "3", "null", "null"},
                        {"null", "null", "null", "null"}});

    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Remy'}) "
                       "RETURN p.name, p.age IN [q.age, 40], NOT p.age IN [q.age, 40] ORDER BY p.name",
                       {{"Adam", "true", "false"},
                        {"Cyrus", "null", "null"},
                        {"Doruk", "null", "null"},
                        {"Luc", "null", "null"},
                        {"Martina", "null", "null"},
                        {"Maxime", "null", "null"},
                        {"Remy", "true", "false"},
                        {"Suhas", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsACountAmongIntegers) {
    expectExpandedRows("MATCH (p:Person) RETURN p.name, COUNT { (p)-->() } IN [COUNT { (p)<--() }, 2] ORDER BY p.name",
                       {{"Adam", "false"},
                        {"Cyrus", "true"},
                        {"Doruk", "false"},
                        {"Luc", "true"},
                        {"Martina", "false"},
                        {"Maxime", "true"},
                        {"Remy", "false"},
                        {"Suhas", "true"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsDoublesAmongNullsAndNegativeZero) {
    expectExpandedRows("UNWIND [1.0, 2.5, 0.0, null] AS x UNWIND [1.0, -0.0, null] AS y "
                       "RETURN x, y, x IN [y, 2.5], NOT x IN [y, 2.5]",
                       {{"1", "1", "true", "false"},
                        {"1", "-0", "false", "true"},
                        {"1", "null", "null", "null"},
                        {"2.5", "1", "true", "false"},
                        {"2.5", "-0", "true", "false"},
                        {"2.5", "null", "true", "false"},
                        {"0", "1", "false", "true"},
                        {"0", "-0", "true", "false"},
                        {"0", "null", "null", "null"},
                        {"null", "1", "null", "null"},
                        {"null", "-0", "null", "null"},
                        {"null", "null", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, comparesIntegersWithDoublesByValue) {
    expectExpandedRows("UNWIND [1, 2, 3] AS x UNWIND [1.0, 2.5] AS y "
                       "RETURN x, y, x IN [y, 3.0], NOT x IN [y, 3.0], x IN [y, 2], NOT x IN [y, 2]",
                       {{"1", "1", "true", "false", "true", "false"},
                        {"1", "2.5", "false", "true", "false", "true"},
                        {"2", "1", "false", "true", "true", "false"},
                        {"2", "2.5", "false", "true", "true", "false"},
                        {"3", "1", "true", "false", "false", "true"},
                        {"3", "2.5", "true", "false", "false", "true"}});

    expectExpandedRows("UNWIND [1.0, 2.0, 3.5] AS x UNWIND [1, 3] AS y RETURN x, y, x IN [y, 2], NOT x IN [y, 2]",
                       {{"1", "1", "true", "false"},
                        {"1", "3", "false", "true"},
                        {"2", "1", "true", "false"},
                        {"2", "3", "true", "false"},
                        {"3.5", "1", "false", "true"},
                        {"3.5", "3", "false", "true"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsStringsAmongNulls) {
    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Remy'}) "
                       "RETURN p.name, p.dob IN [q.dob, '24/07'], NOT p.dob IN [q.dob, '24/07'] ORDER BY p.name",
                       {{"Adam", "false", "true"},
                        {"Cyrus", "null", "null"},
                        {"Doruk", "null", "null"},
                        {"Luc", "false", "true"},
                        {"Martina", "null", "null"},
                        {"Maxime", "true", "false"},
                        {"Remy", "true", "false"},
                        {"Suhas", "null", "null"}});

    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Suhas'}) "
                       "RETURN p.name, p.dob IN [q.dob, '24/07'], NOT p.dob IN [q.dob, '24/07'] ORDER BY p.name",
                       {{"Adam", "null", "null"},
                        {"Cyrus", "null", "null"},
                        {"Doruk", "null", "null"},
                        {"Luc", "null", "null"},
                        {"Martina", "null", "null"},
                        {"Maxime", "true", "false"},
                        {"Remy", "null", "null"},
                        {"Suhas", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsBooleansAmongNulls) {
    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Maxime'}) "
                       "RETURN p.name, p.hasPhD IN [q.hasPhD, q.isReal], NOT p.hasPhD IN [q.hasPhD, q.isReal] ORDER BY p.name",
                       {{"Adam", "null", "null"},
                        {"Cyrus", "true", "false"},
                        {"Doruk", "true", "false"},
                        {"Luc", "null", "null"},
                        {"Martina", "null", "null"},
                        {"Maxime", "true", "false"},
                        {"Remy", "null", "null"},
                        {"Suhas", "true", "false"}});

    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Remy'}) "
                       "RETURN p.name, (p.age > 30) IN [p.name = q.name, q.age < 30], "
                       "NOT (p.age > 30) IN [p.name = q.name, q.age < 30] ORDER BY p.name",
                       {{"Adam", "false", "true"},
                        {"Cyrus", "null", "null"},
                        {"Doruk", "null", "null"},
                        {"Luc", "null", "null"},
                        {"Martina", "null", "null"},
                        {"Maxime", "null", "null"},
                        {"Remy", "true", "false"},
                        {"Suhas", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, comparesListsElementWise) {
    expectExpandedRows("MATCH (p:Person), (q:Person {name: 'Remy'}) "
                       "RETURN p.name, [p.dob] IN [[q.dob], ['24/07']], NOT [p.dob] IN [[q.dob], ['24/07']] ORDER BY p.name",
                       {{"Adam", "false", "true"},
                        {"Cyrus", "null", "null"},
                        {"Doruk", "null", "null"},
                        {"Luc", "false", "true"},
                        {"Martina", "null", "null"},
                        {"Maxime", "true", "false"},
                        {"Remy", "true", "false"},
                        {"Suhas", "null", "null"}});

    expectExpandedRows("UNWIND [[1, 2], [1, null], [3], null] AS x UNWIND [[1, 2], [1, null]] AS y "
                       "RETURN x, y, x IN [y, [3]], NOT x IN [y, [3]]",
                       {{"1, 2", "1, 2", "true", "false"},
                        {"1, 2", "1, null", "null", "null"},
                        {"1, null", "1, 2", "null", "null"},
                        {"1, null", "1, null", "null", "null"},
                        {"3", "1, 2", "true", "false"},
                        {"3", "1, null", "true", "false"},
                        {"null", "1, 2", "null", "null"},
                        {"null", "1, null", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, comparesMapsEntryWise) {
    expectExpandedRows("UNWIND [{a: 1}, {a: null}, {b: 2}, null] AS x UNWIND [{a: 1}, {a: null}] AS y "
                       "RETURN x, y, x IN [y, {b: 2}], NOT x IN [y, {b: 2}]",
                       {{"{a: 1}", "{a: 1}", "true", "false"},
                        {"{a: 1}", "{a: null}", "null", "null"},
                        {"{a: null}", "{a: 1}", "null", "null"},
                        {"{a: null}", "{a: null}", "null", "null"},
                        {"{b: 2}", "{a: 1}", "true", "false"},
                        {"{b: 2}", "{a: null}", "true", "false"},
                        {"null", "{a: 1}", "null", "null"},
                        {"null", "{a: null}", "null", "null"}});
}

TEST_F(ExpandColumnMembershipQueryTest, comparesCellsOfMixedValues) {
    expectExpandedRows("UNWIND [1, 'a', null, [1]] AS x UNWIND [1.0, 'a'] AS y UNWIND [[1], 'b'] AS z "
                       "RETURN x, y, z, x IN [y, z], NOT x IN [y, z]",
                       {{"1", "1", "[1]", "true", "false"},
                        {"1", "1", "b", "true", "false"},
                        {"1", "a", "[1]", "false", "true"},
                        {"1", "a", "b", "false", "true"},
                        {"a", "1", "[1]", "false", "true"},
                        {"a", "1", "b", "false", "true"},
                        {"a", "a", "[1]", "true", "false"},
                        {"a", "a", "b", "true", "false"},
                        {"null", "1", "[1]", "null", "null"},
                        {"null", "1", "b", "null", "null"},
                        {"null", "a", "[1]", "null", "null"},
                        {"null", "a", "b", "null", "null"},
                        {"[1]", "1", "[1]", "true", "false"},
                        {"[1]", "1", "b", "false", "true"},
                        {"[1]", "a", "[1]", "true", "false"},
                        {"[1]", "a", "b", "false", "true"}});
}

TEST_F(ExpandColumnMembershipQueryTest, testsTemporalValuesAndPointsAmongNulls) {
    expectExpandedRows("UNWIND ['2020-01-01T00:00:00Z', '2021-01-01T00:00:00Z'] AS s UNWIND ['2020-01-01T00:00:00Z', null] AS t "
                       "WITH datetime(s) AS x, datetime(t) AS y "
                       "RETURN x IN [y, datetime('2022-01-01T00:00:00Z')], NOT x IN [y, datetime('2022-01-01T00:00:00Z')]",
                       {{"true", "false"}, {"null", "null"}, {"false", "true"}, {"null", "null"}});

    expectExpandedRows("UNWIND [1, 2] AS s UNWIND [1, null] AS t WITH duration(s) AS x, duration(t) AS y "
                       "RETURN x IN [y, duration(3)], NOT x IN [y, duration(3)]",
                       {{"true", "false"}, {"null", "null"}, {"false", "true"}, {"null", "null"}});

    expectExpandedRows("UNWIND [1.0, 0.0] AS s UNWIND [1.0, null] AS t WITH point({x: s, y: 2.0}) AS x, point({x: t, y: 2.0}) AS y "
                       "RETURN x IN [y, point({x: 5.0, y: 5.0})], NOT x IN [y, point({x: 5.0, y: 5.0})]",
                       {{"true", "false"}, {"null", "null"}, {"false", "true"}, {"null", "null"}});
}
