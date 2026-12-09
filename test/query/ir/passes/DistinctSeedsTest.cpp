#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A walk replays the rows of a seed an earlier row of its chunk walked, which pays off only
// when two rows hold the same seed: a walk whose seeds no two rows share is marked, and walks
// every seed without the memo
class DistinctSeedsTest : public WriteQueryTest {
protected:
    void explain(std::string_view dialect, std::string_view query, std::string& dump) {
        StringRowSink sink;
        const QueryStatus status = runQuery("EXPLAIN (" + std::string(dialect) + ") " + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == dialect) {
                dump = row.back();
            }
        }
    }

    void expectDistinctSeeds(std::string_view query, bool distinct) {
        for (const std::string_view dialect : {"db", "nl"}) {
            SCOPED_TRACE(dialect);

            std::string dump;
            explain(dialect, query, dump);
            ASSERT_NE(dump.find("explore_paths"), std::string::npos) << dump;
            EXPECT_EQ(dump.find("distinct_seeds") != std::string::npos, distinct) << dump;
        }
    }

    void expectRows(const std::string& query, const Rows& expectedRows) {
        for (const size_t chunkSize : {1, 2, 3, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            RowSink sink;
            const QueryStatus status = runQuery(query, &sink);
            ASSERT_TRUE(status.isOk()) << status.getError();

            Rows rows;
            sink.sortedRows(rows);
            EXPECT_EQ(rows, expectedRows);
        }
    }
};

TEST_F(DistinctSeedsTest, marksAWalkSeededByALabelScan) {
    expectDistinctSeeds("MATCH (a:Person)-[:KNOWS_WELL*1..3]->(b) RETURN a.name, b.name", true);
}

TEST_F(DistinctSeedsTest, marksAWalkBackToItsSeed) {
    expectDistinctSeeds("MATCH (a:Person)-[:KNOWS_WELL*1..3]->(a) RETURN count(a)", true);
}

TEST_F(DistinctSeedsTest, marksAWalkSeededByEveryNode) {
    expectDistinctSeeds("MATCH (a)-[:KNOWS_WELL*1..2]->(b) RETURN a.name, b.name", true);
}

TEST_F(DistinctSeedsTest, marksAWalkSeededByTheNodesOfAPropertyValue) {
    expectDistinctSeeds("MATCH (a:Person {name: 'Remy'})-[:KNOWS_WELL*1..2]->(b) RETURN b.name", true);
}

TEST_F(DistinctSeedsTest, marksAWalkSeededPastAFilter) {
    expectDistinctSeeds("MATCH (a:Person) WHERE a.age > 20 WITH a ORDER BY a.age LIMIT 5 "
                        "MATCH (a)-[:KNOWS_WELL*1..2]->(b) RETURN a.name, b.name",
                        true);
}

TEST_F(DistinctSeedsTest, marksAWalkSeededByDistinctNodes) {
    const std::string query = "MATCH (:Interest)<-[:INTERESTED_IN]-(p:Person) WITH DISTINCT p "
                              "MATCH (p)-[:KNOWS_WELL*1..2]->(b) RETURN p.name, b.name";

    expectDistinctSeeds(query, true);
    expectRows(query, {{"Adam", "Adam"},
                       {"Adam", "Remy"},
                       {"Remy", "Adam"},
                       {"Remy", "Remy"}});
}

TEST_F(DistinctSeedsTest, marksAWalkSeededByCreatedNodes) {
    expectDistinctSeeds("UNWIND [1, 2] AS i CREATE (n:Rocket) WITH n MATCH (n)-[:KNOWS_WELL*1..2]->(m) RETURN count(m)", true);
}

TEST_F(DistinctSeedsTest, marksAWalkSeededThroughACallBody) {
    expectDistinctSeeds("MATCH (a:Person) CALL (a) { MATCH (a)-[:KNOWS_WELL*1..2]->(b) RETURN b } RETURN a.name, b.name", true);
}

// Two interests share a person, so the hop hands the walk a seed twice
TEST_F(DistinctSeedsTest, keepsTheReplayOfAWalkSeededByAHop) {
    expectDistinctSeeds("MATCH (:Interest)<-[:INTERESTED_IN]-(p:Person) MATCH (p)-[:KNOWS_WELL*1..2]->(b) RETURN p.name, b.name", false);
}

// Two rows of the unwound list name the same person
TEST_F(DistinctSeedsTest, keepsTheReplayOfAWalkSeededByAList) {
    expectDistinctSeeds("UNWIND ['Remy', 'Remy'] AS name MATCH (a:Person {name: name}) "
                        "MATCH (a)-[:KNOWS_WELL*1..2]->(b) RETURN a.name, b.name",
                        false);
}

// DISTINCT over two columns leaves each pair once, and a node in several pairs
TEST_F(DistinctSeedsTest, keepsTheReplayOfAWalkSeededByDistinctPairs) {
    expectDistinctSeeds("MATCH (i:Interest)<-[:INTERESTED_IN]-(p:Person) WITH DISTINCT p, i "
                        "MATCH (p)-[:KNOWS_WELL*1..2]->(b) RETURN p.name, i.name, b.name",
                        false);
}
