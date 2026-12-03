#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// Groups whose list or map key holds one value share the copy the first of them made: each
// group still reads its own value, whichever chunk created it
class GroupKeySharedCopyTest : public WriteQueryTest {
};

// x mod 4 and x mod 3 take each of their 12 pairs twice over 1..24
TEST_F(GroupKeySharedCopyTest, readsTheListEachGroupKeys) {
    for (const size_t chunkSize : {1, 2, 3, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND range(1, 24) AS x WITH x % 4 AS k, CASE WHEN x % 3 = 0 THEN null ELSE ['p', x % 3] END AS l "
                   "RETURN k, l, count(*) AS n",
                   {{"0", "[p, 1]", "2"}, {"0", "[p, 2]", "2"}, {"0", "null", "2"},
                    {"1", "[p, 1]", "2"}, {"1", "[p, 2]", "2"}, {"1", "null", "2"},
                    {"2", "[p, 1]", "2"}, {"2", "[p, 2]", "2"}, {"2", "null", "2"},
                    {"3", "[p, 1]", "2"}, {"3", "[p, 2]", "2"}, {"3", "null", "2"}});
    }
}

TEST_F(GroupKeySharedCopyTest, readsTheMapEachGroupKeys) {
    for (const size_t chunkSize : {1, 2, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND range(1, 6) AS x WITH x, {parity: x % 2} AS m RETURN x, m, count(*) AS n",
                   {{"1", "{parity: 1}", "1"}, {"2", "{parity: 0}", "1"}, {"3", "{parity: 1}", "1"},
                    {"4", "{parity: 0}", "1"}, {"5", "{parity: 1}", "1"}, {"6", "{parity: 0}", "1"}});
    }
}
