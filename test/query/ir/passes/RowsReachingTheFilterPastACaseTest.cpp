#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// A CASE beside a walk's filter reads the walk's rows on their way to the filter. It computes
// one value per row from that row alone, so the walk can still apply the filter's end set or
// list predicate itself, as it does with no CASE there.
class RowsReachingTheFilterPastACaseTest : public CallV3Test {
protected:
    void explain(std::string_view query, std::string& program) {
        StringRowSink explained;
        runQuery("EXPLAIN (db) " + std::string(query), explained);

        const Rows& explainedRows = explained.getRows();
        ASSERT_EQ(explainedRows.size(), 1u) << query;
        program = explainedRows.front().back();
    }

    void expectRows(std::string_view query, const Rows& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }
};

// fuse_explore_end_set, through keepsTheSourceRows
TEST_F(RowsReachingTheFilterPastACaseTest, endsTheWalkOnTheSetBesideACase) {
    const std::string query = "MATCH (i:Interest)-[:KNOWS_WELL*2]->(a) "
                              "WHERE a.name = 'Adam' AND CASE WHEN a:Person THEN a.hasPhD ELSE false END "
                              "RETURN i.name";

    std::string program;
    explain(query, program);
    EXPECT_NE(program.find("end_nodes"), std::string::npos) << program;

    expectRows(query, {{"Ghosts"}});
}

// fuse_explore_list_predicate, through keepsTheWalkedRows
TEST_F(RowsReachingTheFilterPastACaseTest, testsEachHopBesideACase) {
    const std::string query = "MATCH p = (a:Person {name: 'Remy'})-[*1..2]->(b) "
                              "WHERE all(r IN relationships(p) WHERE type(r) = 'KNOWS_WELL') "
                              "AND CASE WHEN b:Person THEN b.hasPhD ELSE false END "
                              "RETURN b.name";

    std::string program;
    explain(query, program);
    EXPECT_EQ(program.find("db.list_predicate("), std::string::npos) << program;
    EXPECT_EQ(program.find("db.expand_path("), std::string::npos) << program;

    expectRows(query, {{"Adam"}, {"Remy"}});
}
