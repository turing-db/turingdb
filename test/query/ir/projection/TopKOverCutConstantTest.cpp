#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class TopKOverCutConstantTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }
};

TEST_F(TopKOverCutConstantTest, sortsTheRowACutKeptUnderALimit) {
    atEveryChunkSize([this] {
        expectRows("WITH 'a' AS s LIMIT 1 RETURN s ORDER BY s LIMIT 1", {{"a"}});
        expectRows("WITH 5 AS x LIMIT 5 RETURN x ORDER BY x DESC LIMIT 3", {{"5"}});
        expectRows("WITH [1, 2] AS l LIMIT 1 RETURN l ORDER BY size(l) LIMIT 1", {{"[1, 2]"}});
        expectRows("WITH 'a' AS s, 2 AS n LIMIT 1 RETURN s, n ORDER BY n, s LIMIT 2", {{"a", "2"}});
        expectRows("WITH DISTINCT 'a' AS s RETURN s ORDER BY s LIMIT 1", {{"a"}});
    });
}

TEST_F(TopKOverCutConstantTest, sortsNoRowWhereTheCutLeftNone) {
    atEveryChunkSize([this] {
        expectRows("WITH 'a' AS s SKIP 1 RETURN s ORDER BY s LIMIT 1", {});
        expectRows("WITH 'a' AS s LIMIT 1 RETURN s ORDER BY s SKIP 1 LIMIT 1", {});
    });
}

TEST_F(TopKOverCutConstantTest, aggregatesTheOneRowOfALimitAskingForMore) {
    atEveryChunkSize([this] {
        expectRows("WITH 5 AS x LIMIT 5 RETURN count(x) AS c, sum(x) AS s", {{"1", "5"}});
        expectRowsInOrder("WITH [1, 2] AS l LIMIT 5 UNWIND l AS y RETURN y", {{"1"}, {"2"}});
    });
}
