#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "ParameterMap.h"
#include "ParameterValue.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

using Rows = std::vector<StringRowSink::Row>;

// Adam is the one Person Remy knows well, aged 32. A walk of up to 2 hops from him reaches
// Adam, Remy, Bio and Cooking, then Adam again, Ghosts, Computers and Eighties through Remy.
void walkFromAdam(std::string_view k, Rows& rows) {
    for (const std::string_view reached : {"Adam", "Adam", "Bio", "Computers", "Cooking", "Eighties", "Ghosts", "Remy"}) {
        rows.push_back({std::string(k), std::string(reached)});
    }
}

}

// TUR-540. A WHERE on the node a hop binds ran after the walk that follows it when it read a
// variable carried from an earlier clause, or held a CASE or a coalesce(): the walk followed
// every path from every node the hop reached, and the filter dropped most of them afterwards
class FiltersBeforeTheWalkTest : public CallV3Test {
protected:
    void expectFilteredBeforeTheWalk(std::string_view query, const Rows& expected) {
        expectFilteredBeforeTheWalk(query, ParameterMap(), expected);
    }

    void expectFilteredBeforeTheWalk(std::string_view query, const ParameterMap& parameters, const Rows& expected) {
        StringRowSink explained;
        runQuery(std::string("EXPLAIN (db) ") + std::string(query), parameters, explained);

        const Rows& explainedRows = explained.getRows();
        ASSERT_EQ(explainedRows.size(), 1u) << query;

        const std::string& program = explainedRows.front().back();
        const size_t walk = program.find("db.explore_paths(");
        ASSERT_NE(walk, std::string::npos) << query << "\n" << program;

        EXPECT_LT(program.find("= db.filter("), walk) << query << "\n" << program;
        EXPECT_EQ(program.find("= db.filter(", walk), std::string::npos) << query << "\n" << program;

        expectRows(query, parameters, expected);
    }

    void expectRows(std::string_view query, const ParameterMap& parameters, const Rows& expected) {
        StringRowSink sink;
        runQuery(query, parameters, sink);

        Rows rows;
        sink.sortedRows(rows);

        Rows sortedExpected = expected;
        std::sort(sortedExpected.begin(), sortedExpected.end());

        EXPECT_EQ(rows, sortedExpected) << query;
    }
};

TEST_F(FiltersBeforeTheWalkTest, filtersOnAVariableCarriedThroughTheHop) {
    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'}) UNWIND [30, 40] AS k WITH s, k "
                                "MATCH (s)-[:KNOWS_WELL]->(f:Person)-[*0..2]->(l) WHERE f.age < k "
                                "RETURN k, l.name",
                                expected);
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnAColumnCarriedThroughNext) {
    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("UNWIND [30, 40] AS k MATCH (s:Person {name: 'Remy'}) RETURN s, k "
                                "NEXT MATCH (s)-[:KNOWS_WELL]->(f:Person)-[*0..2]->(l) WHERE f.age < k "
                                "RETURN k, l.name",
                                expected);
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnAChainedComparisonToCarriedVariables) {
    Rows expected;
    walkFromAdam("28", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'}) UNWIND [28, 40] AS k WITH s, k "
                                "MATCH (s)-[:KNOWS_WELL]->(f:Person)-[*0..2]->(l) WHERE k <= f.age <= k + 5 "
                                "RETURN k, l.name",
                                expected);
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnACaseOverACarriedVariable) {
    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'}) UNWIND [30, 40] AS k WITH s, k "
                                "MATCH (s)-[:KNOWS_WELL]->(f)-[*0..2]->(l) "
                                "WHERE CASE WHEN f:Founder THEN f.age < k ELSE false END "
                                "RETURN k, l.name",
                                expected);
}

// The interests that are real are Ghosts and Computers for Remy, Animals and Computers for
// Luc, Gym and Travel for Cyrus, Gym for Doruk, and Gym and JiuJitsu for Suhas. Of all the
// interests only Ghosts leads on, to Remy.
TEST_F(FiltersBeforeTheWalkTest, filtersOnACoalesce) {
    expectFilteredBeforeTheWalk("MATCH (p:Person)-[:INTERESTED_IN]->(f)-[*0..1]->(l) "
                                "WHERE coalesce(f.isReal, false) RETURN p.name, l.name",
                                {
                                    {"Cyrus", "Gym"},
                                    {"Cyrus", "Travel"},
                                    {"Doruk", "Gym"},
                                    {"Luc", "Animals"},
                                    {"Luc", "Computers"},
                                    {"Remy", "Computers"},
                                    {"Remy", "Ghosts"},
                                    {"Remy", "Remy"},
                                    {"Suhas", "Gym"},
                                    {"Suhas", "JiuJitsu"},
                                });
}

// Ghosts and Eighties are the exotic interests, both Remy's, and only Ghosts is real
TEST_F(FiltersBeforeTheWalkTest, filtersOnACaseOverALabel) {
    expectFilteredBeforeTheWalk("MATCH (p:Person)-[:INTERESTED_IN]->(f)-[*0..1]->(l) "
                                "WHERE CASE WHEN f:Exotic THEN f.isReal ELSE false END RETURN p.name, l.name",
                                {
                                    {"Remy", "Ghosts"},
                                    {"Remy", "Remy"},
                                });
}

// Bio has no isReal and a 3-letter name, so the coalesce divides by zero there. Bio leads
// nowhere, so the walk drops its rows and the division never runs on them.
TEST_F(FiltersBeforeTheWalkTest, keepsADivisionTheWalkSparesAfterTheWalk) {
    expectRows("MATCH (p:Person)-[:INTERESTED_IN]->(f)-[*1..1]->(l) "
               "WHERE coalesce(f.isReal, 1 / (size(f.name) - 3) = 0) RETURN p.name, l.name",
               ParameterMap(),
               {{"Remy", "Remy"}});
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnAParameter) {
    ParameterMap parameters;
    parameters.insert("limit").setInt64(40);

    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'})-[:KNOWS_WELL]->(f:Person)-[*0..2]->(l) "
                                "WHERE f.age < $limit RETURN $limit AS k, l.name",
                                parameters,
                                expected);
}

// A body run once per row reads the variables of its row as constants, laid out over its own rows
TEST_F(FiltersBeforeTheWalkTest, filtersOnAVariableOfABodyRunPerRow) {
    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'}) UNWIND [30, 40] AS k WITH s, k "
                                "CALL (s, k) { MATCH (s)-[:KNOWS_WELL]->(f)-[*0..2]->(l) "
                                "WHERE CASE WHEN f:Founder THEN f.age < k ELSE false END RETURN l } "
                                "RETURN k, l.name",
                                expected);
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnAVariableOfAConditionalBranch) {
    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("UNWIND [30, 40] AS k MATCH (s:Person {name: 'Remy'}) RETURN s, k "
                                "NEXT WHEN k > 0 THEN { MATCH (s)-[:KNOWS_WELL]->(f)-[*0..2]->(l) "
                                "WHERE CASE WHEN f:Founder THEN f.age < k ELSE false END RETURN k, l.name AS name } "
                                "ELSE { RETURN k, s.name AS name }",
                                expected);
}

TEST_F(FiltersBeforeTheWalkTest, filtersOnAParameterWrittenFirst) {
    ParameterMap parameters;
    parameters.insert("limit").setInt64(40);

    Rows expected;
    walkFromAdam("40", expected);

    expectFilteredBeforeTheWalk("MATCH (s:Person {name: 'Remy'})-[:KNOWS_WELL]->(f:Person)-[*0..2]->(l) "
                                "WHERE $limit > f.age RETURN $limit AS k, l.name",
                                parameters,
                                expected);
}
