#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// An OPTIONAL MATCH hands its rows on in the order of its input rows: the rows a row matched
// where that row stands, and a row nothing matched padded where it stands, at any chunk size
class OptionalMatchRowOrderTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("CREATE (:L {v: 2}), (:L {v: 4}), (:L {v: 4}), (:L {v: 6}), (:L {v: 8}), (:L {v: 10}), (:L {v: 70000})");
    }

    void expectRowsInOrderAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }
};

TEST_F(OptionalMatchRowOrderTest, padsAMissedRowWhereItStands) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN collect(i) AS rowOrder",
                                      {{"[1, 2, 3, 4, 4, 5, 6, 7, 8, 9, 10]"}});

    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 6) AS i OPTIONAL MATCH (n:L {v: i}) RETURN i, n.v",
                                      {{"1", "null"}, {"2", "2"}, {"3", "null"}, {"4", "4"}, {"4", "4"}, {"5", "null"}, {"6", "6"}});
}

TEST_F(OptionalMatchRowOrderTest, keepsTheOrderAcrossAStepBoundary) {
    _interpreter->setChunkSize(65'536);

    expectRowsInOrder("UNWIND range(1, 70000) AS i OPTIONAL MATCH (n:L {v: i}) RETURN collect(i)[..9] AS head",
                      {{"[1, 2, 3, 4, 4, 5, 6, 7, 8]"}});

    expectRowsInOrder("UNWIND range(1, 70000) AS i OPTIONAL MATCH (n:L {v: i}) WITH i, n SKIP 69998 RETURN i, n.v",
                      {{"69998", "null"}, {"69999", "null"}, {"70000", "70000"}});
}

TEST_F(OptionalMatchRowOrderTest, keepsTheOrderWhenEveryRowOrNoRowMatches) {
    expectRowsInOrderAtEveryChunkSize("UNWIND [2, 4, 6] AS i OPTIONAL MATCH (n:L {v: i}) RETURN i, n.v",
                                      {{"2", "2"}, {"4", "4"}, {"4", "4"}, {"6", "6"}});

    expectRowsInOrderAtEveryChunkSize("UNWIND [1, 3, 5] AS i OPTIONAL MATCH (n:L {v: i}) RETURN i, n.v",
                                      {{"1", "null"}, {"3", "null"}, {"5", "null"}});
}

TEST_F(OptionalMatchRowOrderTest, stopsAtALimitInInputOrder) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN i, n.v LIMIT 4",
                                      {{"1", "null"}, {"2", "2"}, {"3", "null"}, {"4", "4"}});
}

TEST_F(OptionalMatchRowOrderTest, carriesListsAndStringsOfTheInputRows) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS i WITH i, 'row' + toString(i) AS name, [i, i * 2] AS pair "
                                      "OPTIONAL MATCH (n:L {v: i}) RETURN name, pair, n.v",
                                      {{"row1", "[1, 2]", "null"}, {"row2", "[2, 4]", "2"}, {"row3", "[3, 6]", "null"},
                                       {"row4", "[4, 8]", "4"}, {"row4", "[4, 8]", "4"}});
}
