#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A walk whose every hop lands on a node carrying the end labels ends on every node it
// reaches: it finds the paths the same walk finds without the hop labels and with every
// node of the path tested instead
class ExploreEveryHopEndsTest : public WriteQueryTest {
protected:
    void expectSameRows(const std::string& withHopLabels, const std::string& withoutHopLabels) {
        for (const size_t chunkSize : {1, 2, 3, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            RowSink expected;
            const QueryStatus expectedStatus = runQuery(withoutHopLabels, &expected);
            ASSERT_TRUE(expectedStatus.isOk()) << expectedStatus.getError();

            RowSink actual;
            const QueryStatus actualStatus = runQuery(withHopLabels, &actual);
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

TEST_F(ExploreEveryHopEndsTest, endsOnEveryNodeAWalkOfPeopleReaches) {
    expectSameRows("MATCH (a:Person)((x:Person)-[:KNOWS_WELL]->(y:Person)){1,3}(b:Person) RETURN a.name, b.name",
                   "MATCH p = (a:Person)-[:KNOWS_WELL*1..3]->(b:Person) "
                   "WHERE all(n IN nodes(p) WHERE n:Person) RETURN a.name, b.name");
}

TEST_F(ExploreEveryHopEndsTest, endsOnEveryNodeAWalkOfAnyEdgeReaches) {
    expectSameRows("MATCH (a:Person)((x)-->(y:Interest)){1}(b:Interest) RETURN a.name, b.name",
                   "MATCH p = (a:Person)-->(b:Interest) RETURN a.name, b.name");
}
