#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class OptionalCallRowOrderTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("CREATE (:L {v: 2}), (:L {v: 4}), (:L {v: 6})-[:E]->(:M {v: 60}), (:L {v: 8}), (:L {v: 10})");
    }

    void expectRowsInOrderAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }
};

TEST_F(OptionalCallRowOrderTest, padsARowItsBodyMatchedNothingForWhereItStands) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 7) AS i OPTIONAL CALL (i) { MATCH (n:L {v: i}) RETURN n } RETURN i, n.v",
                                      {{"1", "null"}, {"2", "2"}, {"3", "null"}, {"4", "4"}, {"5", "null"}, {"6", "6"}, {"7", "null"}});

    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 10) AS i OPTIONAL CALL (i) { MATCH (n:L {v: i}) RETURN n } RETURN collect(i) AS rowOrder",
                                      {{"[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]"}});
}

TEST_F(OptionalCallRowOrderTest, padsARowItsBodyFilteredOutWhereItStands) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 6) AS i OPTIONAL CALL (i) { WITH i WHERE i % 2 = 0 RETURN i * 10 AS j } RETURN i, j",
                                      {{"1", "null"}, {"2", "20"}, {"3", "null"}, {"4", "40"}, {"5", "null"}, {"6", "60"}});
}

TEST_F(OptionalCallRowOrderTest, padsARowOfAnOptionalHopWhereItStands) {
    expectRowsInOrderAtEveryChunkSize("MATCH (n:L) WITH n ORDER BY n.v OPTIONAL MATCH (n)-[:E]->(m) RETURN n.v, m.v",
                                      {{"2", "null"}, {"4", "null"}, {"6", "60"}, {"8", "null"}, {"10", "null"}});
}
