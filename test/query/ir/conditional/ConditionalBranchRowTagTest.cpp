#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A subquery in a branch of a WHEN that keeps its input rows, when it reads no column of the
// branch, takes its rows from the branch's row tag, the first column in flight
class ConditionalBranchRowTagTest : public WriteQueryTest {
protected:
    void expectRowsInOrderAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }
};

TEST_F(ConditionalBranchRowTagTest, countsInABranchOfACall) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS x CALL (x) { WHEN x > 2 THEN { RETURN COUNT { MATCH (:Interest) } AS c } "
                                      "ELSE { RETURN 0 AS c } } RETURN x, c",
                                      {{"1", "0"}, {"2", "0"}, {"3", "10"}, {"4", "10"}});
}

TEST_F(ConditionalBranchRowTagTest, existsInABranchOfACall) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS x CALL (x) { WHEN x > 2 THEN { RETURN EXISTS { MATCH (:Interest) } AS e } "
                                      "ELSE { RETURN false AS e } } RETURN x, e",
                                      {{"1", "false"}, {"2", "false"}, {"3", "true"}, {"4", "true"}});
}

TEST_F(ConditionalBranchRowTagTest, collectsInABranchOfACall) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS x CALL (x) { WHEN x > 2 THEN { RETURN size(COLLECT { MATCH (i:Interest) RETURN i }) AS s } "
                                      "ELSE { RETURN 0 AS s } } RETURN x, s",
                                      {{"1", "0"}, {"2", "0"}, {"3", "10"}, {"4", "10"}});
}

TEST_F(ConditionalBranchRowTagTest, countsAnUnwindInABranch) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS x CALL (x) { WHEN x > 2 THEN { RETURN COUNT { UNWIND [1, 2, 3] AS z RETURN z } AS c } "
                                      "ELSE { RETURN 0 AS c } } RETURN x, c",
                                      {{"1", "0"}, {"2", "0"}, {"3", "3"}, {"4", "3"}});
}

TEST_F(ConditionalBranchRowTagTest, countsInABranchOfANextSegment) {
    expectRowsInOrderAtEveryChunkSize("UNWIND range(1, 4) AS x RETURN x NEXT WHEN x > 2 THEN { RETURN x, COUNT { MATCH (:Interest) } AS c } "
                                      "ELSE { RETURN x, 0 AS c }",
                                      {{"1", "0"}, {"2", "0"}, {"3", "10"}, {"4", "10"}});
}
