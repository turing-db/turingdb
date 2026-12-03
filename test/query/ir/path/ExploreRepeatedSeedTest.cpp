#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A seed that comes again in the chunk a walk fills takes the rows its first walk emitted. A
// chunk of one row holds one seed, which nothing repeats, so every chunk size answers as it does.
class ExploreRepeatedSeedTest : public WriteQueryTest {
protected:
    void expectRowsOfOneRowChunks(const std::string& query) {
        _interpreter->setChunkSize(1);

        RowSink single;
        const QueryStatus singleStatus = runQuery(query, &single);
        ASSERT_TRUE(singleStatus.isOk()) << singleStatus.getError();

        Rows singleRows;
        single.sortedRows(singleRows);
        ASSERT_FALSE(singleRows.empty());

        for (const size_t chunkSize : {2, 3, 5, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            RowSink chunked;
            const QueryStatus chunkedStatus = runQuery(query, &chunked);
            ASSERT_TRUE(chunkedStatus.isOk()) << chunkedStatus.getError();

            Rows chunkedRows;
            chunked.sortedRows(chunkedRows);

            EXPECT_EQ(chunkedRows, singleRows);
        }
    }
};

TEST_F(ExploreRepeatedSeedTest, repeatsTheEndsAndPathsOfAWalk) {
    expectRowsOfOneRowChunks("MATCH (a:Person)-->(i) WITH a, i ORDER BY a.name, i.name MATCH p = (i)-[*0..3]->(b) "
                             "RETURN a.name, i.name, b.name, [n IN nodes(p) | n.name] AS names");
}

TEST_F(ExploreRepeatedSeedTest, repeatsAWalkOfSeveralStepsUnderHopLabels) {
    expectRowsOfOneRowChunks("MATCH (a:Person)-->(i) WITH a, i ORDER BY i.name, a.name "
                             "MATCH (a)((x:Person)-[r:KNOWS_WELL]->(y:Person)){0,3}(b:Person) "
                             "RETURN i.name, a.name, b.name, size(r) AS hops");
}

TEST_F(ExploreRepeatedSeedTest, repeatsAWalkToTheEndItsRowAsksFor) {
    expectRowsOfOneRowChunks("MATCH (a:Person)-->(i), (b) WITH a, i, b ORDER BY i.name, b.name "
                             "MATCH p = (a)-[*1..3]->(b) RETURN i.name, a.name, b.name, length(p) AS hops");
}

TEST_F(ExploreRepeatedSeedTest, repeatsAnExistsOverAWalk) {
    expectRowsOfOneRowChunks("MATCH (a)-->(b)<--(c) WHERE NOT EXISTS { (b)-[*2..4]->(:Interest) } RETURN a.name, b.name, c.name");
}

// The hop predicate reads k, so the walk from one seed differs from row to row
TEST_F(ExploreRepeatedSeedTest, walksAgainWhereAHopReadsTheRow) {
    for (const size_t chunkSize : {1, 3, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND [1, 2] AS k MATCH (a:Person {name: 'Remy'})((x)-[r]->(y) WHERE k = 1){1,1}(b) RETURN k, b.name",
                   {{"1", "Adam"}, {"1", "Computers"}, {"1", "Eighties"}, {"1", "Ghosts"}});
    }
}
