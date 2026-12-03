#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// TUR-540 placed a CASE filter in the cross product factor of the pattern it reads. The seed
// re-root then took the pattern for one it could not rebuild and re-rooted the seed's own
// pattern instead: it scanned every INTERESTED_IN edge and kept those leaving Remy.
class RerootPastACaseTest : public CallV3Test {
};

TEST_F(RerootPastACaseTest, walksOutFromTheSeedPastACaseFilter) {
    const std::string query = "MATCH (s:Person {name: 'Remy'}) WITH s MATCH (x)-[:INTERESTED_IN]->(i) "
                              "WHERE x = s AND CASE WHEN i:Exotic THEN i.isReal ELSE true END RETURN i.name";

    StringRowSink explained;
    runQuery("EXPLAIN (db) " + query, explained);

    const Rows& explainedRows = explained.getRows();
    ASSERT_EQ(explainedRows.size(), 1u);

    const std::string& program = explainedRows.front().back();
    EXPECT_NE(program.find("db.scan_nodes_by_property_value("), std::string::npos) << program;
    EXPECT_EQ(program.find("db.scan_edges_by_type("), std::string::npos) << program;

    StringRowSink sink;
    runQuery(query, sink);

    Rows rows;
    sink.sortedRows(rows);

    const Rows expected {{"Computers"}, {"Ghosts"}};
    EXPECT_EQ(rows, expected);
}

// No interest's name starts with zzz, so the query as written computes the seed for no row.
// Re-rooted at the seed, the walk would compute it for every person first, and raise on the
// division by zero the ones with an age hold: a seed that may raise is not one to walk out from.
TEST_F(RerootPastACaseTest, leavesARaisingSeedWhereItIsWritten) {
    const std::string query = "MATCH (s:Person) WITH s MATCH (x)-[:INTERESTED_IN]->(i) "
                              "WHERE i.name STARTS WITH 'zzz' AND x = CASE WHEN 10 / (s.age - s.age) > 1 THEN s END "
                              "RETURN i";

    StringRowSink sink;
    runQuery(query, sink);

    EXPECT_TRUE(sink.getRows().empty());
}
