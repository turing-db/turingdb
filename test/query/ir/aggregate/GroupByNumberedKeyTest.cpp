#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A list or map key is grouped by its number among the values the key has taken: rows holding
// one view, rows holding equal lists built apart and rows of other chunks all take one group
class GroupByNumberedKeyTest : public WriteQueryTest {
};

TEST_F(GroupByNumberedKeyTest, groupsRepeatedListsAndNulls) {
    for (const size_t chunkSize : {1, 2, 3, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND [[1, 2], [1, 2], [3], [1, 2], null, null, [3]] AS l RETURN l, count(*) AS n",
                   {{"[1, 2]", "3"}, {"[3]", "2"}, {"null", "2"}});
    }
}

// x mod 6 decides both keys: residues 1 and 2 hold 4 of 1..20, the four others 3
TEST_F(GroupByNumberedKeyTest, groupsEqualListsBuiltForEachRow) {
    for (const size_t chunkSize : {1, 2, 3, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND range(1, 20) AS x WITH x % 3 AS k, [x % 2, 'a'] AS l RETURN k, l, count(*) AS n",
                   {{"1", "[1, a]", "4"}, {"2", "[0, a]", "4"}, {"0", "[1, a]", "3"},
                    {"1", "[0, a]", "3"}, {"2", "[1, a]", "3"}, {"0", "[0, a]", "3"}});
    }
}

TEST_F(GroupByNumberedKeyTest, groupsMaps) {
    for (const size_t chunkSize : {1, 2, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows("UNWIND [{a: 1}, {a: 1}, {a: 2}, {a: 1}] AS m RETURN m.a AS a, m, count(*) AS n",
                   {{"1", "{a: 1}", "3"}, {"2", "{a: 2}", "1"}});
    }
}

TEST_F(GroupByNumberedKeyTest, collectsEachGroupOfAListKey) {
    expectRows("UNWIND range(1, 10) AS x WITH [x % 2] AS parity, x RETURN parity, collect(x) AS xs",
               {{"[1]", "[1, 3, 5, 7, 9]"}, {"[0]", "[2, 4, 6, 8, 10]"}});
}
