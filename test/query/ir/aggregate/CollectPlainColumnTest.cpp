#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "iterators/ChunkConfig.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A column holding a value in every row is collected as it is, not read as a nullable column first
class CollectPlainColumnTest : public WriteQueryTest {
protected:
    void expectCollectedAsTheyAre(std::string_view query, const Rows& expected) {
        RowSink explainSink;
        const std::string explained = "EXPLAIN (nl) " + std::string(query);
        const QueryStatus explainStatus = runQuery(explained, &explainSink);
        ASSERT_TRUE(explainStatus.isOk()) << explainStatus.getError();
        ASSERT_EQ(explainSink.rows().size(), 1u);

        const std::string& program = explainSink.rows().front().back();
        EXPECT_NE(program.find("nl.collect_update"), std::string::npos) << query << "\n" << program;
        EXPECT_EQ(program.find("nl.to_nullable"), std::string::npos) << query << "\n" << program;

        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(CollectPlainColumnTest, collectsTheTruthOfANullTest) {
    expectCollectedAsTheyAre("MATCH (n:Person) WITH n ORDER BY n.name "
                             "RETURN collect(n.age IS NULL) AS unknown, collect(DISTINCT n.age IS NOT NULL) AS known",
                             {{"[false, true, true, true, true, true, false, true]", "[true, false]"}});
}

TEST_F(CollectPlainColumnTest, collectsTheCountsOfAnAggregation) {
    expectCollectedAsTheyAre("MATCH (n:Person)-->(m) WITH n.name AS name, count(*) AS c ORDER BY name "
                             "RETURN collect(c) AS counts, collect(DISTINCT c) AS distinctCounts",
                             {{"[3, 2, 1, 2, 1, 2, 4, 2]", "[3, 2, 1, 4]"}});
}

TEST_F(CollectPlainColumnTest, collectsTheAnswersOfSubqueries) {
    expectCollectedAsTheyAre("MATCH (n:Person) WITH n ORDER BY n.name "
                             "RETURN n.age IS NULL AS unknown, collect(EXISTS { (n)-[:INTERESTED_IN]->() }) AS interested, "
                             "collect(COUNT { (n)-->() }) AS degrees ORDER BY unknown",
                             {{"false", "[true, true]", "[3, 4]"},
                              {"true", "[true, true, true, true, true, true]", "[2, 1, 2, 1, 2, 2]"}});
}
