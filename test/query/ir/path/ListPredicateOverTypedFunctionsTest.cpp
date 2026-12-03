#include <gtest/gtest.h>

#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// fuse_explore_list_predicate clones the body of all() or none() into the walk's hop test, over
// the hop's edge or node in place of the list element, which codegen types none. A function
// typed from its operand, as type() and labels() are, kept the none it had in the body and
// failed verification over the edge or node: the queries raised instead of answering.
class ListPredicateOverTypedFunctionsTest : public CallV3Test {
protected:
    void expectRows(std::string_view query, const Rows& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }
};

// KNOWS_WELL leaves Remy for Adam and Adam for Remy
TEST_F(ListPredicateOverTypedFunctionsTest, testsTheTypeOfEveryHop) {
    expectRows("MATCH p = (a:Person {name: 'Remy'})-[*1..2]->(b) "
               "WHERE all(r IN relationships(p) WHERE type(r) = 'KNOWS_WELL') RETURN b.name",
               {{"Adam"}, {"Remy"}});
}

// nodes() holds the seed as well, which the walk tests row by row
TEST_F(ListPredicateOverTypedFunctionsTest, testsTheLabelsOfEveryNode) {
    expectRows("MATCH p = (a:Person {name: 'Remy'})-[:KNOWS_WELL*1..2]->(b) "
               "WHERE all(n IN nodes(p) WHERE 'Person' IN labels(n)) RETURN b.name",
               {{"Adam"}, {"Remy"}});
}
