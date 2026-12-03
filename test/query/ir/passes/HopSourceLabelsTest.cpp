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

// A hop's source node is the end of the hop before it, which carried that hop's labels, or the
// seed: a label check on the source those labels already answer goes, and the walk finds the
// paths it finds with the source unlabelled
class HopSourceLabelsTest : public WriteQueryTest {
protected:
    void explainDB(std::string_view query, std::string& dump) {
        StringRowSink sink;
        const QueryStatus status = runQuery("EXPLAIN (db) " + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "db") {
                dump = row.back();
            }
        }
    }

    void expectSameRows(const std::string& labelled, const std::string& unlabelled) {
        for (const size_t chunkSize : {1, 3, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            RowSink expected;
            const QueryStatus expectedStatus = runQuery(unlabelled, &expected);
            ASSERT_TRUE(expectedStatus.isOk()) << expectedStatus.getError();

            RowSink actual;
            const QueryStatus actualStatus = runQuery(labelled, &actual);
            ASSERT_TRUE(actualStatus.isOk()) << actualStatus.getError();

            Rows expectedRows;
            expected.sortedRows(expectedRows);

            Rows actualRows;
            actual.sortedRows(actualRows);

            EXPECT_FALSE(expectedRows.empty());
            EXPECT_EQ(actualRows, expectedRows);
        }
    }
};

TEST_F(HopSourceLabelsTest, dropsTheCheckASeedOfTheLabelAnswers) {
    const std::string labelled = "MATCH (a:Person)((x:Person)-[r:KNOWS_WELL]->(y:Person)){1,3}(b) RETURN a.name, b.name, size(r) AS hops";

    std::string dump;
    explainDB(labelled, dump);
    EXPECT_EQ(dump.find("db.get_node_label_set"), std::string::npos) << dump;

    expectSameRows(labelled, "MATCH (a:Person)((x)-[r:KNOWS_WELL]->(y:Person)){1,3}(b) RETURN a.name, b.name, size(r) AS hops");
}

TEST_F(HopSourceLabelsTest, dropsTheChecksOfABodyOfSeveralSteps) {
    const std::string labelled = "MATCH (a:Person)((x:Person)-[:INTERESTED_IN]->(i:Interest)<-[:INTERESTED_IN]-(y:Person)){1,2}(b) "
                                 "RETURN a.name, b.name";

    std::string dump;
    explainDB(labelled, dump);
    EXPECT_EQ(dump.find("db.get_node_label_set"), std::string::npos) << dump;

    expectSameRows(labelled,
                   "MATCH (a:Person)((x)-[:INTERESTED_IN]->(i:Interest)<-[:INTERESTED_IN]-(y:Person)){1,2}(b) "
                   "RETURN a.name, b.name");
}

// The walk leaves nodes whose labels nothing upstream knows, so the first hop still asks
TEST_F(HopSourceLabelsTest, keepsTheCheckOnASeedOfUnknownLabels) {
    std::string dump;
    explainDB("MATCH (i:Interest)<--(p) MATCH (p)((x:Person)-[r:KNOWS_WELL]->(y:Person)){1,2}(b) RETURN p.name, b.name", dump);

    EXPECT_NE(dump.find("db.get_node_label_set"), std::string::npos) << dump;
}
