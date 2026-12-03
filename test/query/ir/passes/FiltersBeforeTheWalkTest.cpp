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
// variable carried from an earlier clause: the walk followed every path from every node the hop
// reached, and the filter dropped most of them afterwards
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
