#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// Two groups whose keys hold equal values that are not one value, as 1 and 1.0, each return
// their own: a group takes the copy another group holds only of the very value it keys
class GroupKeyEqualValuesTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRows(query, expected);
        }
    }
};

TEST_F(GroupKeyEqualValuesTest, keepsAnIntegerAndADoubleApart) {
    expectRowsAtEveryChunkSize("UNWIND [[1, 'a'], [1.0, 'b']] AS p WITH p[0] AS c, p[1] AS k, count(*) AS n "
                               "RETURN k, c / 2 AS half, toString(c) AS text",
                               {{"a", "0", "1"}, {"b", "0.500000", "1.0"}});

    expectRowsAtEveryChunkSize("UNWIND [[1.0, 'a'], [1, 'b']] AS p WITH p[0] AS c, p[1] AS k, count(*) AS n "
                               "RETURN k, c / 2 AS half, toString(c) AS text",
                               {{"a", "0.500000", "1.0"}, {"b", "0", "1"}});
}

TEST_F(GroupKeyEqualValuesTest, keepsAnIntegerAndADoubleApartInAList) {
    expectRowsAtEveryChunkSize("UNWIND [[[1, 2], 'a'], [[1.0, 2.0], 'b']] AS p WITH p[0] AS l, p[1] AS k, count(*) AS n "
                               "RETURN k, l[0] / 2 AS half, toString(l[0]) AS text",
                               {{"a", "0", "1"}, {"b", "0.500000", "1.0"}});

    expectRowsAtEveryChunkSize("UNWIND [[[1, [2.0]], 'a'], [[1, [2]], 'b'], [[1, [2.0]], 'c']] AS p "
                               "WITH p[0] AS l, p[1] AS k, count(*) AS n "
                               "RETURN k, toString(l[1][0]) AS text",
                               {{"a", "2.0"}, {"b", "2"}, {"c", "2.0"}});
}

TEST_F(GroupKeyEqualValuesTest, keepsAnIntegerAndADoubleApartInAMap) {
    expectRowsAtEveryChunkSize("UNWIND [[{v: 3}, 'a'], [{v: 3.0}, 'b']] AS p WITH p[0] AS m, p[1] AS k, collect(p[1]) AS ks "
                               "RETURN k, m.v / 2 AS half",
                               {{"a", "1"}, {"b", "1.500000"}});

    expectRowsAtEveryChunkSize("UNWIND [[{v: [3.0]}, 'a'], [{v: [3]}, 'b']] AS p WITH p[0] AS m, p[1] AS k, count(*) AS n "
                               "RETURN k, toString(m.v[0]) AS text",
                               {{"a", "3.0"}, {"b", "3"}});
}

TEST_F(GroupKeyEqualValuesTest, keepsTheSignOfAZero) {
    expectRowsAtEveryChunkSize("UNWIND [[0.0, 'a'], [-0.0, 'b'], [0, 'c']] AS p WITH p[0] AS c, p[1] AS k, count(*) AS n "
                               "RETURN k, toString(c) AS text",
                               {{"a", "0.0"}, {"b", "-0.0"}, {"c", "0"}});
}

// 24 rows over 2 keys of 3 lists: the groups of one list read it whichever group came first
TEST_F(GroupKeyEqualValuesTest, readsOneValueFromEveryGroupThatKeysIt) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 24) AS x "
                               "WITH x % 2 AS k, CASE WHEN x % 3 = 0 THEN null ELSE 's' + toString(x % 3) END AS s "
                               "RETURN k, s, count(*) AS n",
                               {{"0", "null", "4"}, {"0", "s1", "4"}, {"0", "s2", "4"},
                                {"1", "null", "4"}, {"1", "s1", "4"}, {"1", "s2", "4"}});

    expectRowsAtEveryChunkSize("UNWIND range(1, 24) AS x WITH x % 2 AS k, ['p', x % 3, 1.0 * (x % 3)] AS l "
                               "RETURN k, l, count(*) AS n",
                               {{"0", "[p, 0, 0.000000]", "4"}, {"0", "[p, 1, 1.000000]", "4"}, {"0", "[p, 2, 2.000000]", "4"},
                                {"1", "[p, 0, 0.000000]", "4"}, {"1", "[p, 1, 1.000000]", "4"}, {"1", "[p, 2, 2.000000]", "4"}});
}

// One list carried along the rows keys every group, each beside its own second key
TEST_F(GroupKeyEqualValuesTest, readsOneListCarriedAlongTheRows) {
    expectRowsAtEveryChunkSize("UNWIND [1, 2.0, 3] AS v WITH collect(v) AS l UNWIND l AS x WITH x AS k, l, count(*) AS n "
                               "RETURN k, l, n",
                               {{"1", "[1, 2.000000, 3]", "1"}, {"2.000000", "[1, 2.000000, 3]", "1"},
                                {"3", "[1, 2.000000, 3]", "1"}});
}
