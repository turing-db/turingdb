#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A LIMIT, SKIP or DISTINCT with no relation in flight cuts the single row its projection is
class CutOverConstantsTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }
};

TEST_F(CutOverConstantsTest, readsTheRowALimitKept) {
    atEveryChunkSize([this] {
        expectRows("WITH 3 AS v LIMIT 1 RETURN [v, 1] AS x", {{"[3, 1]"}});
        expectRows("WITH 5 AS x LIMIT 5 RETURN x ORDER BY x", {{"5"}});
        expectRows("WITH 1 AS a, 'x' AS s LIMIT 1 RETURN a, s + 'y' AS t", {{"1", "xy"}});
        expectRows("WITH 1 AS a LIMIT 1 RETURN CASE WHEN a = 1 THEN 'one' ELSE 'other' END AS c", {{"one"}});
        expectRows("WITH 1 AS a LIMIT 1 RETURN a IN [1, 2] AS c, [x IN [1, 2] | x + a] AS l", {{"true", "[2, 3]"}});
        expectRows("WITH 1 AS a LIMIT 1 WITH a + 1 AS b LIMIT 1 RETURN b * 2 AS c", {{"4"}});
        expectRows("WITH 1 AS a ORDER BY a LIMIT 1 RETURN a + 1 AS b", {{"2"}});
        expectRows("WITH 1 AS a SKIP 0 LIMIT 1 RETURN a + 1 AS b", {{"2"}});
    });
}

TEST_F(CutOverConstantsTest, unwindsAListACutKept) {
    atEveryChunkSize([this] {
        expectRowsInOrder("WITH [1, 2, 3] AS v LIMIT 1 UNWIND v AS u RETURN u", {{"1"}, {"2"}, {"3"}});
        expectRowsInOrder("WITH DISTINCT [1, 2] AS l UNWIND l AS y RETURN y", {{"1"}, {"2"}});
        expectRowsInOrder("WITH 1 AS a LIMIT 1 UNWIND [1, 2] AS u RETURN u, a", {{"1", "1"}, {"2", "1"}});
    });
}

TEST_F(CutOverConstantsTest, yieldsNoRowWhereTheCutLeavesNone) {
    atEveryChunkSize([this] {
        expectRows("WITH 1 AS a SKIP 1 RETURN a + 1 AS b", {});
        expectRows("WITH 1 AS a SKIP 1 RETURN 5 AS b", {});
        expectRows("WITH 1 AS a LIMIT 0 RETURN a", {});
        expectRows("WITH 1 AS a LIMIT 0 RETURN [a, 2] AS l", {});
        expectRows("WITH [1, 2] AS l SKIP 1 UNWIND l AS u RETURN u", {});
        expectRows("WITH 1 AS a LIMIT 1 WITH a + 1 AS b SKIP 1 RETURN b", {});
        expectRows("WITH 1 AS a SKIP 1 MATCH (n:Person) RETURN n.name, a", {});
    });
}

TEST_F(CutOverConstantsTest, aggregatesTheRowsACutKept) {
    atEveryChunkSize([this] {
        expectRows("WITH 1 AS a SKIP 1 RETURN count(*) AS c", {{"0"}});
        expectRows("WITH 1 AS a LIMIT 1 RETURN count(a) AS c", {{"1"}});
        expectRows("WITH 1 AS a SKIP 1 RETURN collect(a) AS c", {{"[]"}});
        expectRows("WITH 2 AS a LIMIT 1 RETURN sum(a) AS s, collect(a + 1) AS c", {{"2", "[3]"}});
    });
}

TEST_F(CutOverConstantsTest, cutsInABodyRunOncePerRow) {
    atEveryChunkSize([this] {
        expectRows("UNWIND [1, 2] AS i CALL (i) { WITH 1 AS a SKIP 1 RETURN a + 1 AS b } RETURN i, b", {});
        expectRows("UNWIND [1, 2] AS i CALL (i) { WITH 1 AS a LIMIT 1 RETURN [a, i] AS b } RETURN i, b",
                   {{"1", "[1, 1]"}, {"2", "[1, 2]"}});
        expectRows("UNWIND [1, 2] AS i CALL (i) { WITH 3 AS a LIMIT 1 RETURN [a, 1] AS b } RETURN i, b",
                   {{"1", "[3, 1]"}, {"2", "[3, 1]"}});
    });
}

// The match multiplies the one row the cut kept, and a later cut counts the matched rows
TEST_F(CutOverConstantsTest, matchesBehindACutOverConstants) {
    atEveryChunkSize([this] {
        expectRows("WITH 1 AS a LIMIT 1 "
                   "MATCH (n:Person) WHERE n.name IN ['Remy', 'Adam', 'Luc'] "
                   "WITH n, COUNT { MATCH (m:Person) } + a AS c ORDER BY n.name LIMIT 3 "
                   "RETURN n.name, c + 1 AS d",
                   {{"Adam", "10"}, {"Luc", "10"}, {"Remy", "10"}});

        expectRows("WITH 1 AS a LIMIT 1 "
                   "MATCH (n:Person) WHERE n.name IN ['Remy', 'Adam'] "
                   "RETURN n.name, n.age IN (COLLECT { MATCH (m:Person) RETURN m.age } + [77]) AS r",
                   {{"Adam", "true"}, {"Remy", "true"}});
    });
}
