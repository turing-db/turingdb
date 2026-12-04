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

// The rows an op drains out of a buffer it filled, or gathers out of the step's chunks, are
// the same rows in the same order whether a step holds one row, a few or a whole chunk
class DrainedRowsTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(std::string_view query, std::string_view drain, const Rows& expected) {
        RowSink explainSink;
        const std::string explained = "EXPLAIN (nl) " + std::string(query);
        const QueryStatus explainStatus = runQuery(explained, &explainSink);
        ASSERT_TRUE(explainStatus.isOk()) << explainStatus.getError();
        ASSERT_EQ(explainSink.rows().size(), 1u);

        const std::string& program = explainSink.rows().front().back();
        EXPECT_NE(program.find(drain), std::string::npos) << query << "\n" << program;

        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(DrainedRowsTest, drainsASort) {
    expectRowsAtEveryChunkSize("MATCH (n) RETURN n.name, n.age ORDER BY n.name DESC",
                               "nl.sort_collect",
                               {{"Travel", "null"},
                                {"Suhas", "null"},
                                {"Remy", "32"},
                                {"Padel", "null"},
                                {"Maxime", "null"},
                                {"Martina", "null"},
                                {"Luc", "null"},
                                {"JiuJitsu", "null"},
                                {"Gym", "null"},
                                {"Ghosts", "null"},
                                {"Eighties", "null"},
                                {"Doruk", "null"},
                                {"Cyrus", "null"},
                                {"Cooking", "null"},
                                {"Computers", "null"},
                                {"Bio", "null"},
                                {"Animals", "null"},
                                {"Adam", "32"}});
}

TEST_F(DrainedRowsTest, keepsTheTopRowsOfASort) {
    expectRowsAtEveryChunkSize("MATCH (n) RETURN n.name, n.age ORDER BY n.name LIMIT 4",
                               "nl.sort_collect",
                               {{"Adam", "32"},
                                {"Animals", "null"},
                                {"Bio", "null"},
                                {"Computers", "null"}});
}

TEST_F(DrainedRowsTest, keepsTheFirstRowOfEachDistinctValue) {
    expectRowsAtEveryChunkSize("MATCH (n)-->(m) RETURN DISTINCT m.name, m.age",
                               "nl.distinct_filter",
                               {{"Adam", "32"},
                                {"Ghosts", "null"},
                                {"Computers", "null"},
                                {"Eighties", "null"},
                                {"Remy", "32"},
                                {"Bio", "null"},
                                {"Cooking", "null"},
                                {"Padel", "null"},
                                {"Animals", "null"},
                                {"Gym", "null"},
                                {"Travel", "null"},
                                {"JiuJitsu", "null"}});
}

TEST_F(DrainedRowsTest, padsTheRowsAnOptionalMatchMissed) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) OPTIONAL MATCH (n)-[:KNOWS_WELL]->(m) RETURN n.name, m.name, m.age",
                               "nl.optional_drain",
                               {{"Remy", "Adam", "32"},
                                {"Adam", "Remy", "32"},
                                {"Maxime", "null", "null"},
                                {"Luc", "null", "null"},
                                {"Martina", "null", "null"},
                                {"Suhas", "null", "null"},
                                {"Cyrus", "null", "null"},
                                {"Doruk", "null", "null"}});
}

TEST_F(DrainedRowsTest, drainsTheRowsOfAUnion) {
    expectRowsAtEveryChunkSize("CALL { MATCH (n:Person) RETURN n.name AS name, n.age AS age "
                               "UNION ALL MATCH (n:Interest) RETURN n.name AS name, n.isReal AS age } "
                               "RETURN name, age",
                               "nl.row_collect",
                               {{"Remy", "32"},
                                {"Adam", "32"},
                                {"Maxime", "null"},
                                {"Luc", "null"},
                                {"Martina", "null"},
                                {"Suhas", "null"},
                                {"Cyrus", "null"},
                                {"Doruk", "null"},
                                {"Computers", "true"},
                                {"Eighties", "false"},
                                {"Bio", "null"},
                                {"Cooking", "null"},
                                {"Ghosts", "true"},
                                {"Padel", "null"},
                                {"Animals", "true"},
                                {"Gym", "true"},
                                {"Travel", "true"},
                                {"JiuJitsu", "true"}});
}

TEST_F(DrainedRowsTest, truncatesToALimitBeforeAnotherMatch) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) WITH n.name AS name, n.age AS age LIMIT 3 "
                               "MATCH (i:Interest) WHERE i.name STARTS WITH 'C' RETURN name, age, i.name ORDER BY name, i.name",
                               "nl.limit_truncate",
                               {{"Adam", "32", "Computers"},
                                {"Adam", "32", "Cooking"},
                                {"Maxime", "null", "Computers"},
                                {"Maxime", "null", "Cooking"},
                                {"Remy", "32", "Computers"},
                                {"Remy", "32", "Cooking"}});
}

TEST_F(DrainedRowsTest, clearsTheNullsOfAnEarlierStep) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) RETURN n.age, n.name ORDER BY n.age DESC, n.name",
                               "nl.sort_collect",
                               {{"null", "Cyrus"},
                                {"null", "Doruk"},
                                {"null", "Luc"},
                                {"null", "Martina"},
                                {"null", "Maxime"},
                                {"null", "Suhas"},
                                {"32", "Adam"},
                                {"32", "Remy"}});
}

TEST_F(DrainedRowsTest, emitsTheAggregatesOfEachGroup) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) RETURN n.name AS name, max(n.age) AS age",
                               "nl.group_aggregate",
                               {{"Remy", "32"},
                                {"Adam", "32"},
                                {"Maxime", "null"},
                                {"Luc", "null"},
                                {"Martina", "null"},
                                {"Suhas", "null"},
                                {"Cyrus", "null"},
                                {"Doruk", "null"}});
}

TEST_F(DrainedRowsTest, repeatsANullableColumnAcrossAProduct) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) WITH n.name AS name, n.age AS age "
                               "MATCH (i:Interest) WHERE i.name STARTS WITH 'C' RETURN name, age, i.name ORDER BY i.name, name",
                               "nl.cross_product",
                               {{"Adam", "32", "Computers"},
                                {"Cyrus", "null", "Computers"},
                                {"Doruk", "null", "Computers"},
                                {"Luc", "null", "Computers"},
                                {"Martina", "null", "Computers"},
                                {"Maxime", "null", "Computers"},
                                {"Remy", "32", "Computers"},
                                {"Suhas", "null", "Computers"},
                                {"Adam", "32", "Cooking"},
                                {"Cyrus", "null", "Cooking"},
                                {"Doruk", "null", "Cooking"},
                                {"Luc", "null", "Cooking"},
                                {"Martina", "null", "Cooking"},
                                {"Maxime", "null", "Cooking"},
                                {"Remy", "32", "Cooking"},
                                {"Suhas", "null", "Cooking"}});
}

TEST_F(DrainedRowsTest, truncatesAConstantAndAListToALimit) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) WITH n.name AS name, labels(n) AS labels, 1 AS one LIMIT 3 "
                               "MATCH (i:Interest) WHERE i.name STARTS WITH 'C' RETURN name, labels, one, i.name ORDER BY name, i.name",
                               "nl.limit_truncate",
                               {{"Adam", "[Person, Founder, Bioinformatics]", "1", "Computers"},
                                {"Adam", "[Person, Founder, Bioinformatics]", "1", "Cooking"},
                                {"Maxime", "[Person, Bioinformatics]", "1", "Computers"},
                                {"Maxime", "[Person, Bioinformatics]", "1", "Cooking"},
                                {"Remy", "[Person, SoftwareEngineering, Founder]", "1", "Computers"},
                                {"Remy", "[Person, SoftwareEngineering, Founder]", "1", "Cooking"}});
}

TEST_F(DrainedRowsTest, keepsTheTopRowsOfNullableColumns) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 20) AS x "
                               "RETURN x, CASE WHEN x % 3 = 0 THEN null ELSE [x] END AS l, "
                               "CASE WHEN x % 4 = 0 THEN null ELSE x * 10 END AS n ORDER BY x DESC LIMIT 4",
                               "nl.sort_collect",
                               {{"20", "[20]", "null"},
                                {"19", "[19]", "190"},
                                {"18", "null", "180"},
                                {"17", "[17]", "170"}});
}
